/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.Communication.Rest;
using Kahuna.Shared.KeyValue;

using CamusDB.Core;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using static CamusDB.Core.Util.ObjectIds.ObjectIdGenerator;

namespace CamusDB.Tests.Storage;

/// <summary>
/// A batched set or delete of a row that another transaction wrote and did not commit. The writer waits in
/// Kahuna, which wakes it when the row is free, so the batch goes to Kahuna once. The number of calls is the
/// evidence: a writer that sleeps between two attempts sends the batch again after every sleep.
///
/// <para>The holder and the writers are real transactions on a real node. The transactions use optimistic
/// locking, because a pessimistic one meets the holder earlier, at its key locks.</para>
/// </summary>
[TestFixture]
// Serial: starts and stops its own embedded Kahuna node.
[NonParallelizable]
public sealed class TestBatchedWriteKeyWait
{
    /// <summary>The wait fields of each batched call, copied when the call starts, because the items are reused.</summary>
    private sealed class RecordingKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        private readonly List<(int WaitMs, bool HoldsLocks)> calls = [];

        public List<(int WaitMs, bool HoldsLocks)> TakeCalls()
        {
            lock (calls)
            {
                List<(int, bool)> taken = [.. calls];
                calls.Clear();
                return taken;
            }
        }

        public override Task<List<KahunaSetKeyValueResponseItem>> LocateAndTrySetManyKeyValue(
            List<KahunaSetKeyValueRequestItem> items, CancellationToken ct,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            lock (calls)
                calls.Add((items.Max(i => i.IntentWaitMs), items.All(i => i.IntentWaitHoldsLocks)));

            return inner.LocateAndTrySetManyKeyValue(items, ct, coordinatorKey, operationId);
        }

        public override Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(
            List<KahunaDeleteKeyValueRequestItem> items, CancellationToken ct,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            lock (calls)
                calls.Add((items.Max(i => i.IntentWaitMs), items.All(i => i.IntentWaitHoldsLocks)));

            return inner.LocateAndTryDeleteManyKeyValue(items, ct, coordinatorKey, operationId);
        }
    }

    /// <summary>A limit far above the time that the tests hold a row.</summary>
    private const int DeadlineMs = 10_000;

    /// <summary>How long a holder keeps the row while a writer waits. Several polls fit into it.</summary>
    private const int HoldMs = 250;

    private static async Task<(EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store)> CreateStoreAsync(
        string tableId, int deadlineMs = DeadlineMs, bool waitEnabled = true)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tableId}/warmup", CancellationToken.None);
        RecordingKahuna kahuna = new(node.Kahuna);
        CamusDBOptions options = CamusDBOptions.Default with { LockWaitDeadlineMs = deadlineMs, WriteKeyWaitEnabled = waitEnabled };
        return (node, kahuna, new KvTableStore(kahuna, options, "writekeywait", tableId));
    }

    private static async Task<KvTransaction> BeginAsync(IKahuna kahuna)
    {
        string uniqueId = Guid.NewGuid().ToString("N");
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = uniqueId, Locking = KeyValueTransactionLocking.Optimistic, ReadValidation = ReadValidation.None },
            CancellationToken.None);
        Assert.AreEqual(KeyValueResponseType.Set, type);
        return new KvTransaction(handle.TransactionId, uniqueId, isReadOnly: false, CamusIsolationLevel.ReadCommitted,
            CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Optimistic);
    }

    private static async Task CommitAsync(IKahuna kahuna, KvTransaction tx)
    {
        (KeyValueResponseType result, _) = await kahuna.LocateAndCommitTransaction(tx.Handle, CancellationToken.None);
        Assert.AreEqual(KeyValueResponseType.Committed, result);
    }

    private static Task RollbackAsync(IKahuna kahuna, KvTransaction tx)
        => kahuna.LocateAndRollbackTransaction(tx.Handle, CancellationToken.None);

    private static async Task<ObjectIdValue> SeedAsync(IKahuna kahuna, KvTableStore store)
    {
        ObjectIdValue rowId = Generate();
        KvTransaction seed = await BeginAsync(kahuna);
        await store.InsertRow(seed, rowId, [1]);
        await CommitAsync(kahuna, seed);
        return rowId;
    }

    private static Task SetAsync(KvTableStore store, KvTransaction tx, ObjectIdValue rowId, byte value, CancellationToken ct = default)
        => store.UpdateRowsBatch(tx, [new KvTableStore.RowUpdate { RowId = rowId, NewRowData = BranchKvCodec.EncodeValue([value]) }], ct);

    private static Task DeleteAsync(KvTableStore store, KvTransaction tx, ObjectIdValue rowId)
        => store.DeleteRowsBatch(tx, [new KvTableStore.RowDelete { RowId = rowId }]);

    private static async Task<byte[]?> CommittedAsync(IKahuna kahuna, KvTableStore store, ObjectIdValue rowId)
    {
        KvTransaction read = await BeginAsync(kahuna);
        ReadOnlyMemory<byte>? row = await store.GetRow(read, rowId);
        await RollbackAsync(kahuna, read);
        return row?.ToArray();
    }

    [Test]
    public async Task AWriteBehindAnotherTransaction_IsSentOnce_AndGoesOnWhenThatTransactionEnds(
        [Values] bool holderCommits, [Values] bool deletes)
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w1");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(kahuna, store);

        KvTransaction holder = await BeginAsync(kahuna);
        await SetAsync(store, holder, rowId, 2);
        KvTransaction writer = await BeginAsync(kahuna);
        kahuna.TakeCalls();

        Task write = deletes ? DeleteAsync(store, writer, rowId) : SetAsync(store, writer, rowId, 3);
        await Task.Delay(HoldMs);
        Assert.IsFalse(write.IsCompleted, "the write must wait for the holder");

        if (holderCommits)
            await CommitAsync(kahuna, holder);
        else
            await RollbackAsync(kahuna, holder);

        await write;

        List<(int WaitMs, bool HoldsLocks)> calls = kahuna.TakeCalls();
        Assert.AreEqual(1, calls.Count, "the write waits in Kahuna and is not sent again");
        Assert.That(calls[0].WaitMs, Is.GreaterThan(DeadlineMs / 2).And.LessThanOrEqualTo(DeadlineMs));
        Assert.IsFalse(calls[0].HoldsLocks, "a transaction with no lock and no write may wait for any holder");

        await CommitAsync(kahuna, writer);
        CollectionAssert.AreEqual(deletes ? null : new byte[] { 3 }, await CommittedAsync(kahuna, store, rowId));
    }

    [Test]
    public async Task WithTheWaitOff_TheWriteIsSentAgain_AndStillSucceeds()
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w2", waitEnabled: false);
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(kahuna, store);

        KvTransaction holder = await BeginAsync(kahuna);
        await SetAsync(store, holder, rowId, 2);
        KvTransaction writer = await BeginAsync(kahuna);
        kahuna.TakeCalls();

        Task write = SetAsync(store, writer, rowId, 3);
        await Task.Delay(HoldMs);
        await CommitAsync(kahuna, holder);
        await write;

        List<(int WaitMs, bool HoldsLocks)> calls = kahuna.TakeCalls();
        Assert.Greater(calls.Count, 1, "the write asks again after each sleep");
        Assert.That(calls.Select(c => c.WaitMs), Is.All.Zero);
        await CommitAsync(kahuna, writer);
        CollectionAssert.AreEqual(new byte[] { 3 }, await CommittedAsync(kahuna, store, rowId));
    }

    [Test]
    public async Task WritersOfOneRow_GoInArrivalOrder()
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w3");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(kahuna, store);

        const int writers = 5;
        KvTransaction holder = await BeginAsync(kahuna);
        await SetAsync(store, holder, rowId, 2);

        // The transactions begin in the opposite order of their writes, so an order by age would show.
        KvTransaction[] transactions = new KvTransaction[writers];
        for (int i = writers - 1; i >= 0; i--)
            transactions[i] = await BeginAsync(kahuna);
        kahuna.TakeCalls();

        List<int> order = [];
        Task[] writes = new Task[writers];
        for (int i = 0; i < writers; i++)
        {
            int writer = i;
            writes[i] = Task.Run(async () =>
            {
                await SetAsync(store, transactions[writer], rowId, (byte)(10 + writer));
                lock (order)
                    order.Add(writer);
                await CommitAsync(kahuna, transactions[writer]);
            });
            await Task.Delay(60);
        }

        await CommitAsync(kahuna, holder);
        await Task.WhenAll(writes);

        CollectionAssert.AreEqual(Enumerable.Range(0, writers), order);
        Assert.AreEqual(writers, kahuna.TakeCalls().Count, "each write is sent once");
        CollectionAssert.AreEqual(new byte[] { 10 + writers - 1 }, await CommittedAsync(kahuna, store, rowId));
    }

    [Test]
    public async Task AHolderThatStays_FailsTheWriterAtTheDeadline()
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w4", deadlineMs: 300);
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(kahuna, store);

        KvTransaction holder = await BeginAsync(kahuna);
        await SetAsync(store, holder, rowId, 2);
        KvTransaction writer = await BeginAsync(kahuna);

        Stopwatch sw = Stopwatch.StartNew();
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(() => SetAsync(store, writer, rowId, 3))!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, ex.Code, ex.Message);
        Assert.That(sw.ElapsedMilliseconds, Is.InRange(250, 2_500));

        await RollbackAsync(kahuna, writer);
        await CommitAsync(kahuna, holder);
        CollectionAssert.AreEqual(new byte[] { 2 }, await CommittedAsync(kahuna, store, rowId));
    }

    /// <summary>
    /// Two transactions each wrote a row and then write the row of the other. The younger one must fail at
    /// once, also when the older one already waits for it.
    /// </summary>
    [Test]
    public async Task OfTwoTransactionsThatNeedEachOther_TheYoungerFailsAtOnce_AndTheOlderGoesOn([Values] bool deletes)
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w5");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue first = await SeedAsync(kahuna, store);
        ObjectIdValue second = await SeedAsync(kahuna, store);

        KvTransaction older = await BeginAsync(kahuna);
        KvTransaction younger = await BeginAsync(kahuna);
        await SetAsync(store, older, first, 2);
        await SetAsync(store, younger, second, 3);

        Task olderWrite = deletes ? DeleteAsync(store, older, second) : SetAsync(store, older, second, 4);
        await Task.Delay(100);
        Assert.IsFalse(olderWrite.IsCompleted, "the older transaction waits");
        kahuna.TakeCalls();

        Stopwatch sw = Stopwatch.StartNew();
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(
            () => deletes ? DeleteAsync(store, younger, first) : SetAsync(store, younger, first, 5))!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex.Code, ex.Message);
        Assert.Less(sw.ElapsedMilliseconds, DeadlineMs / 4);

        List<(int WaitMs, bool HoldsLocks)> calls = kahuna.TakeCalls();
        Assert.AreEqual(1, calls.Count);
        Assert.IsTrue(calls[0].HoldsLocks, "the transaction wrote a row before");

        await RollbackAsync(kahuna, younger);
        await olderWrite;
        await CommitAsync(kahuna, older);
        CollectionAssert.AreEqual(new byte[] { 2 }, await CommittedAsync(kahuna, store, first));
        CollectionAssert.AreEqual(deletes ? null : new byte[] { 4 }, await CommittedAsync(kahuna, store, second));
    }

    /// <summary>A cancelled writer must stop at once, and must not write the row or keep its place later.</summary>
    [Test]
    public async Task ACancelledWriter_StopsAtOnce_AndNeverWritesTheRow()
    {
        (EmbeddedKahuna node, RecordingKahuna kahuna, KvTableStore store) = await CreateStoreAsync("w6");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(kahuna, store);

        KvTransaction holder = await BeginAsync(kahuna);
        await SetAsync(store, holder, rowId, 2);
        KvTransaction cancelled = await BeginAsync(kahuna);
        KvTransaction next = await BeginAsync(kahuna);

        using CancellationTokenSource cts = new();
        Task write = SetAsync(store, cancelled, rowId, 3, cts.Token);
        await Task.Delay(100);
        Task nextWrite = SetAsync(store, next, rowId, 4);
        await Task.Delay(100);

        Stopwatch sw = Stopwatch.StartNew();
        await cts.CancelAsync();
        Assert.CatchAsync<OperationCanceledException>(() => write);
        Assert.Less(sw.ElapsedMilliseconds, DeadlineMs / 4);
        await RollbackAsync(kahuna, cancelled);

        await CommitAsync(kahuna, holder);
        await nextWrite;
        Assert.Less(sw.ElapsedMilliseconds, DeadlineMs / 2, "the cancelled write must not hold the queue of the row up");
        await CommitAsync(kahuna, next);
        CollectionAssert.AreEqual(new byte[] { 4 }, await CommittedAsync(kahuna, store, rowId));
    }
}
