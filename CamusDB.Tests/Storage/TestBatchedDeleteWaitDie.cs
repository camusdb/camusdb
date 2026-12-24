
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
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using static CamusDB.Core.Util.ObjectIds.ObjectIdGenerator;

namespace CamusDB.Tests.Storage;

/// <summary>
/// The wait-die rule of a batched delete that Kahuna holds back and whose answer names the holder. A
/// transaction that is older than the holder, or that holds nothing, waits and sends the delete again.
/// Any other transaction fails at once.
///
/// <para>The answers are made here, so that the age of the holder and the keys refused in one round are
/// exact. The transactions use optimistic locking, because a pessimistic one meets the holder earlier, at
/// its key locks. What a transaction holds then comes only from its writes, and the tests cover the writes
/// that the statement has not recorded yet: a key deleted in the same answer, and a row written by an
/// earlier batch of the same UPDATE.</para>
/// </summary>
[TestFixture]
// Serial: starts and stops its own embedded Kahuna node.
[NonParallelizable]
public sealed class TestBatchedDeleteWaitDie
{
    /// <summary>
    /// Refuses the delete of each key in <see cref="HeldKeys"/> with <c>MustRetry</c> and <see cref="Holder"/>,
    /// for the next <see cref="Refusals"/> calls that carry one. The other keys of the batch go to the real node.
    /// </summary>
    private sealed class HoldingKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        public Func<string, bool> HeldKeys = static _ => false;
        public HLCTimestamp Holder;
        public int Refusals;
        public int DeleteCalls;

        public override async Task<List<KahunaDeleteKeyValueResponseItem>> LocateAndTryDeleteManyKeyValue(
            List<KahunaDeleteKeyValueRequestItem> items, CancellationToken ct,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            DeleteCalls++;

            List<KahunaDeleteKeyValueRequestItem> held = items.Where(i => HeldKeys(i.Key!)).ToList();
            if (Refusals <= 0 || held.Count == 0)
                return await inner.LocateAndTryDeleteManyKeyValue(items, ct, coordinatorKey, operationId);

            Refusals--;
            List<KahunaDeleteKeyValueRequestItem> free = items.Where(i => !HeldKeys(i.Key!)).ToList();
            List<KahunaDeleteKeyValueResponseItem> answers = free.Count > 0
                ? await inner.LocateAndTryDeleteManyKeyValue(free, ct, coordinatorKey, operationId)
                : [];

            // The refused keys come first, so the loop reads the refusal before the delete that was staged.
            return [.. held.Select(i => new KahunaDeleteKeyValueResponseItem
            {
                Key = i.Key,
                Type = KeyValueResponseType.MustRetry,
                HolderTransactionId = Holder,
            }), .. answers];
        }
    }

    /// <summary>A lock-wait deadline far above the time that a transaction which must not wait takes to fail.</summary>
    private const int DeadlineMs = 5_000;

    private const int Forever = int.MaxValue;

    private static async Task<(EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store)> CreateStoreAsync(string tableId, int deadlineMs = DeadlineMs)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tableId}/warmup", CancellationToken.None);
        HoldingKahuna stub = new(node.Kahuna);
        return (node, stub, new KvTableStore(stub, CamusDBOptions.Default with { LockWaitDeadlineMs = deadlineMs }, "deletewaitdie", tableId));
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

    private static HLCTimestamp OlderThan(KvTransaction tx)
        => new(tx.TransactionId.N, tx.TransactionId.L - 1_000, 0);

    private static HLCTimestamp YoungerThan(KvTransaction tx)
        => new(tx.TransactionId.N, tx.TransactionId.L + 1_000, 0);

    private static async Task<List<ObjectIdValue>> SeedAsync(IKahuna kahuna, KvTableStore store, int count)
    {
        List<ObjectIdValue> rowIds = Enumerable.Range(0, count).Select(_ => Generate()).ToList();
        KvTransaction seed = await BeginAsync(kahuna);
        foreach (ObjectIdValue rowId in rowIds)
            await store.InsertRow(seed, rowId, [1]);
        await CommitAsync(kahuna, seed);
        return rowIds;
    }

    private static List<KvTableStore.RowDelete> Deletes(IEnumerable<ObjectIdValue> rowIds)
        => rowIds.Select(id => new KvTableStore.RowDelete { RowId = id }).ToList();

    private static void AssertDiesAtOnce(HoldingKahuna stub, AsyncTestDelegate statement)
    {
        int before = stub.DeleteCalls;
        Stopwatch sw = Stopwatch.StartNew();
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(statement)!;

        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, ex.Code, ex.Message);
        Assert.That(ex.Message, Does.Contain("gives way instead of waiting"));
        Assert.AreEqual(1, stub.DeleteCalls - before, "the delete must not be sent again");
        Assert.Less(sw.ElapsedMilliseconds, DeadlineMs / 2);
    }

    [Test]
    public async Task AnOlderTransaction_WaitsForTheHolder_AndDeletes()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d1");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 2);

        KvTransaction tx = await BeginAsync(stub);
        await store.DeleteRowsBatch(tx, Deletes([rowIds[1]]));
        Assert.IsFalse(tx.HoldsNoLocksOrWrites, "the transaction holds a write before it meets the holder");

        stub.HeldKeys = key => key.EndsWith(rowIds[0].ToString(), StringComparison.Ordinal);
        stub.Holder = YoungerThan(tx);
        stub.Refusals = 3;
        await store.DeleteRowsBatch(tx, Deletes([rowIds[0]]));
        Assert.AreEqual(0, stub.Refusals, "every refusal was waited out");
        await CommitAsync(stub, tx);

        KvTransaction read = await BeginAsync(stub);
        Assert.IsNull(await store.GetRow(read, rowIds[0]));
        await RollbackAsync(stub, read);
    }

    [Test]
    public async Task AYoungerTransactionThatHoldsNothing_WaitsForTheHolder_AndDeletes()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d2");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        Assert.IsTrue(tx.HoldsNoLocksOrWrites);

        stub.HeldKeys = static _ => true;
        stub.Holder = OlderThan(tx);
        stub.Refusals = 3;
        await store.DeleteRowsBatch(tx, Deletes(rowIds));
        Assert.AreEqual(0, stub.Refusals, "every refusal was waited out");
        await CommitAsync(stub, tx);
    }

    [Test]
    public async Task AYoungerTransactionThatHoldsAWrite_DiesAtOnce()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d3");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 2);

        KvTransaction tx = await BeginAsync(stub);
        await store.DeleteRowsBatch(tx, Deletes([rowIds[1]]));

        stub.HeldKeys = static _ => true;
        stub.Holder = OlderThan(tx);
        stub.Refusals = Forever;
        AssertDiesAtOnce(stub, () => store.DeleteRowsBatch(tx, Deletes([rowIds[0]])));
        await RollbackAsync(stub, tx);
    }

    [Test]
    public async Task AKeyDeletedInTheSameAnswer_MakesAYoungerTransactionAHolder()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d4");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 2);

        KvTransaction tx = await BeginAsync(stub);
        stub.HeldKeys = key => key.EndsWith(rowIds[0].ToString(), StringComparison.Ordinal);
        stub.Holder = OlderThan(tx);
        stub.Refusals = Forever;
        AssertDiesAtOnce(stub, () => store.DeleteRowsBatch(tx, Deletes(rowIds)));
        Assert.IsFalse(tx.HoldsNoLocksOrWrites);
        await RollbackAsync(stub, tx);
    }

    [Test]
    public async Task AKeyThatDidNotExist_IsNoHolding()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d5");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        stub.HeldKeys = key => key.EndsWith(rowIds[0].ToString(), StringComparison.Ordinal);
        stub.Holder = OlderThan(tx);
        stub.Refusals = 3;
        await store.DeleteRowsBatch(tx, Deletes([rowIds[0], Generate()]));
        Assert.AreEqual(0, stub.Refusals, "the delete of a missing key stages nothing, so the transaction may wait");
        await CommitAsync(stub, tx);
    }

    /// <summary>
    /// An UPDATE writes the row in one batch and deletes the old index entry in the next one, and records
    /// both only at the end. The row it wrote must already count when the delete meets an older holder.
    /// </summary>
    [Test]
    public async Task ARowWrittenByTheSameUpdate_MakesAYoungerTransactionAHolder()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d6");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        Assert.IsTrue(tx.HoldsNoLocksOrWrites);
        stub.HeldKeys = static _ => true;
        stub.Holder = OlderThan(tx);
        stub.Refusals = Forever;

        CompositeColumnValue oldKey = new([new ColumnValue(ColumnType.Integer64, 7L)]);
        AssertDiesAtOnce(stub, () => store.UpdateRowsBatch(tx,
        [
            new KvTableStore.RowUpdate
            {
                RowId = rowIds[0],
                NewRowData = BranchKvCodec.EncodeValue([2]),
                OldIndexEntries = [new KvTableStore.IndexDelete("ix", oldKey, rowIds[0], Unique: false)],
            },
        ]));
        await RollbackAsync(stub, tx);
    }

    [Test]
    public async Task ADyingDelete_WithASink_RecordsTheAbortAsAValue()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d7");
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        stub.HeldKeys = static _ => true;
        stub.Holder = OlderThan(tx);
        stub.Refusals = Forever;

        RetryableAbortSink aborts = new();
        await store.UpdateRowsBatch(tx,
        [
            new KvTableStore.RowUpdate
            {
                RowId = rowIds[0],
                NewRowData = BranchKvCodec.EncodeValue([2]),
                OldIndexEntries = [new KvTableStore.IndexDelete("ix", new([new ColumnValue(ColumnType.Integer64, 7L)]), rowIds[0], Unique: false)],
            },
        ], CancellationToken.None, aborts);

        Assert.IsTrue(aborts.HasAbort);
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, aborts.Abort!.Code);
        Assert.That(tx.GetModifiedKeyPairs(), Is.Empty, "a statement that gave way records nothing for the commit");
        await RollbackAsync(stub, tx);
    }

    [Test]
    public async Task AHolderThatStays_FailsTheWaiterAtTheDeadline()
    {
        (EmbeddedKahuna node, HoldingKahuna stub, KvTableStore store) = await CreateStoreAsync("d8", deadlineMs: 200);
        await using EmbeddedKahuna __ = node;
        List<ObjectIdValue> rowIds = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        stub.HeldKeys = static _ => true;
        stub.Holder = YoungerThan(tx);
        stub.Refusals = Forever;

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(() => store.DeleteRowsBatch(tx, Deletes(rowIds)))!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, ex.Code, ex.Message);
        Assert.Greater(stub.DeleteCalls, 1, "the older transaction waited");
        await RollbackAsync(stub, tx);
    }
}
