/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using static CamusDB.Core.Util.ObjectIds.ObjectIdGenerator;

namespace CamusDB.Tests.Storage;

/// <summary>
/// The lock requests of a write phase that reads its rows and writes them. A Serializable transaction that locks
/// its reads takes the exclusive lock of each row before the read, so the write upgrades nothing and each row
/// costs one request. The requests are counted at the Kahuna boundary.
/// </summary>
[TestFixture]
// Serial: each test starts and stops its own embedded Kahuna node.
[NonParallelizable]
public sealed class TestRowLocksBeforeWriteRead
{
    private sealed class RangeLockRecorder(IKahuna inner) : DelegatingKahuna(inner)
    {
        public readonly ConcurrentQueue<(string? Start, string? End, RangeLockMode Mode)> Requests = new();

        public override Task<(KeyValueResponseType, HLCTimestamp HolderTransactionId)> LocateAndTryAcquireRangeLock(
            HLCTimestamp transactionId, string prefix, string? startKey, bool startInclusive, string? endKey, bool endInclusive,
            int expiresMs, KeyValueDurability durability, RangeLockMode mode, CancellationToken cancellationToken,
            string coordinatorKey = "", TransactionOperationId operationId = default, KeyValueIntentWait intentWait = default)
        {
            Requests.Enqueue((startKey, endKey, mode));
            return inner.LocateAndTryAcquireRangeLock(transactionId, prefix, startKey, startInclusive, endKey, endInclusive,
                expiresMs, durability, mode, cancellationToken, coordinatorKey, operationId, intentWait);
        }
    }

    private const int EscalationThreshold = 8;

    private EmbeddedKahuna node = null!;
    private RangeLockRecorder kahuna = null!;
    private KvTableStore store = null!;

    [SetUp]
    public async Task StartNode()
    {
        node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("rowlocks/warmup", CancellationToken.None);
        kahuna = new(node.Kahuna);
        store = new(kahuna, CamusDBOptions.Default with { LockEscalationThreshold = EscalationThreshold }, "rowlocks", "t1");
    }

    [TearDown]
    public async Task StopNode() => await node.DisposeAsync();

    private async Task<KvTransaction> BeginAsync(KeyValueTransactionLocking locking = KeyValueTransactionLocking.Pessimistic, CamusIsolationLevel level = CamusIsolationLevel.Serializable)
    {
        string uniqueId = System.Guid.NewGuid().ToString("N");
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = uniqueId, Locking = locking, ReadValidation = ReadValidation.None },
            CancellationToken.None);
        Assert.That(type, Is.EqualTo(KeyValueResponseType.Set));
        return new KvTransaction(handle.TransactionId, uniqueId, isReadOnly: false, level, CamusTransactionMode.ReadWrite, locking: locking);
    }

    private async Task CommitAsync(KvTransaction tx)
    {
        (KeyValueResponseType type, _) = await kahuna.LocateAndCommitTransaction(tx.Handle, CancellationToken.None);
        Assert.That(type, Is.EqualTo(KeyValueResponseType.Committed));
    }

    private async Task<List<ObjectIdValue>> InsertRowsAsync(int count)
    {
        List<ObjectIdValue> rowIds = [.. Enumerable.Range(0, count).Select(_ => Generate())];
        KvTransaction seed = await BeginAsync(level: CamusIsolationLevel.ReadCommitted);
        foreach (ObjectIdValue rowId in rowIds)
            await store.InsertRow(seed, rowId, [1, 2, 3]);
        await CommitAsync(seed);
        kahuna.Requests.Clear();
        return rowIds;
    }

    private Task WriteAsync(KvTransaction tx, IEnumerable<ObjectIdValue> rowIds)
        => store.UpdateRowsBatch(tx, [.. rowIds.Select(rowId => new KvTableStore.RowUpdate { RowId = rowId, NewRowData = [4, 5, 6] })]);

    [TestCase(1)]
    [TestCase(5)]
    public async Task EachRowCostsOneExclusiveRequest(int count)
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(count);
        KvTransaction tx = await BeginAsync();

        ReadOnlyMemory<byte>?[] rows = await store.LockAndReadRowsForMutationAsync(tx, [.. rowIds, rowIds[0]]);
        await WriteAsync(tx, rowIds);

        Assert.That(rows, Has.All.Not.Null);
        Assert.That(kahuna.Requests.Select(request => request.Mode), Is.EqualTo(Enumerable.Repeat(RangeLockMode.Exclusive, count)));
        Assert.That(kahuna.Requests.Select(request => request.Start).Distinct().Count(), Is.EqualTo(count));
        await CommitAsync(tx);
    }

    [Test]
    public async Task ARowReadBefore_IsUpgradedBeforeTheWriteReadsItAgain()
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(1);
        KvTransaction tx = await BeginAsync();

        await store.GetRow(tx, rowIds[0]);
        await store.LockAndReadRowsForMutationAsync(tx, rowIds);
        await WriteAsync(tx, rowIds);

        Assert.That(kahuna.Requests.Select(request => request.Mode), Is.EqualTo(new[] { RangeLockMode.Shared, RangeLockMode.Exclusive }));
        await CommitAsync(tx);
    }

    [Test]
    public async Task ABatchPastTheThreshold_TakesOneLockOnTheTable()
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(EscalationThreshold + 1);
        KvTransaction tx = await BeginAsync();

        await store.LockAndReadRowsForMutationAsync(tx, rowIds);
        await WriteAsync(tx, rowIds);

        Assert.That(kahuna.Requests, Is.EqualTo(new (string?, string?, RangeLockMode)[] { (null, null, RangeLockMode.Shared) }));
        await CommitAsync(tx);
    }

    [Test]
    public async Task SingleRowsPastTheThreshold_TakeOneLockOnTheTable()
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(EscalationThreshold + 2);
        KvTransaction tx = await BeginAsync();

        foreach (ObjectIdValue rowId in rowIds)
            await store.LockAndReadRowsForMutationAsync(tx, [rowId]);

        Assert.That(kahuna.Requests.Count(request => request.Mode == RangeLockMode.Exclusive), Is.EqualTo(EscalationThreshold));
        Assert.That(kahuna.Requests.Where(request => request.Mode == RangeLockMode.Shared), Is.EqualTo(new (string?, string?, RangeLockMode)[] { (null, null, RangeLockMode.Shared) }));
        await CommitAsync(tx);
    }

    [Test]
    public async Task UnderALockOnTheTable_NoRowIsLocked()
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(3);
        KvTransaction tx = await BeginAsync();
        await store.AcquireRowRangeLockAsync(tx, exclusive: true);
        kahuna.Requests.Clear();

        await store.LockAndReadRowsForMutationAsync(tx, rowIds);
        await store.LockAndReadRowsForMutationAsync(tx, [rowIds[0]]);
        await WriteAsync(tx, rowIds);

        Assert.That(kahuna.Requests, Is.Empty);
        await CommitAsync(tx);
    }

    [TestCase(KeyValueTransactionLocking.Pessimistic, CamusIsolationLevel.ReadCommitted)]
    [TestCase(KeyValueTransactionLocking.Optimistic, CamusIsolationLevel.ReadCommitted)]
    public async Task BelowSerializable_NoRangeLockIsAsked(KeyValueTransactionLocking locking, CamusIsolationLevel level)
    {
        List<ObjectIdValue> rowIds = await InsertRowsAsync(3);
        KvTransaction tx = await BeginAsync(locking, level);

        await store.LockAndReadRowsForMutationAsync(tx, rowIds);
        await WriteAsync(tx, rowIds);

        Assert.That(kahuna.Requests, Is.Empty);
        await CommitAsync(tx);
    }
}
