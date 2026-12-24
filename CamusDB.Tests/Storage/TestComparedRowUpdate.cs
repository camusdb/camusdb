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
/// The update of one row that is read with no registration and written only if its revision did not change
/// (<see cref="KvComparedRowWriter"/>). The tests change the row inside the compute step, between the read
/// and the write, so each refusal is exact. The answers that Kahuna gives only for a batch over several
/// leaders, or for a key that another transaction holds, are made here.
/// </summary>
[TestFixture]
// Serial: starts and stops its own embedded Kahuna node.
[NonParallelizable]
public sealed class TestComparedRowUpdate
{
    /// <summary>
    /// Answers the next batched sets with <see cref="Answers"/>, one per call, and sends every other call to
    /// the real node. An answer function gets the items of the call and returns null to use the real node.
    /// </summary>
    private sealed class AnsweringKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        public readonly Queue<Func<List<KahunaSetKeyValueRequestItem>, List<KahunaSetKeyValueResponseItem>?>> Answers = new();
        public Func<List<KahunaSetKeyValueRequestItem>, List<KahunaSetKeyValueResponseItem>>? Always;
        public readonly List<int> SetSizes = [];

        public override Task<List<KahunaSetKeyValueResponseItem>> LocateAndTrySetManyKeyValue(
            List<KahunaSetKeyValueRequestItem> items, CancellationToken ct,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            SetSizes.Add(items.Count);

            if (Always is not null)
                return Task.FromResult(Always(items));

            if (Answers.TryDequeue(out Func<List<KahunaSetKeyValueRequestItem>, List<KahunaSetKeyValueResponseItem>?>? answer) && answer(items) is { } made)
                return Task.FromResult(made);

            return inner.LocateAndTrySetManyKeyValue(items, ct, coordinatorKey, operationId);
        }
    }

    private static List<KahunaSetKeyValueResponseItem> AnswerEach(
        List<KahunaSetKeyValueRequestItem> items,
        KeyValueResponseType row,
        KeyValueResponseType others,
        HLCTimestamp rowHolder = default)
        => items.Select(i => i.Key!.Contains("|r/", StringComparison.Ordinal)
            ? new KahunaSetKeyValueResponseItem { Key = i.Key, Type = row, HolderTransactionId = rowHolder }
            : new KahunaSetKeyValueResponseItem { Key = i.Key, Type = others }).ToList();

    private static async Task<(EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store)> CreateStoreAsync(string tableId, int deadlineMs = 5_000)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tableId}/warmup", CancellationToken.None);
        AnsweringKahuna stub = new(node.Kahuna);
        return (node, stub, new KvTableStore(stub, CamusDBOptions.Default with { LockWaitDeadlineMs = deadlineMs }, "comparedrow", tableId));
    }

    private static async Task<KvTransaction> BeginAsync(
        IKahuna kahuna,
        KeyValueTransactionLocking locking = KeyValueTransactionLocking.Optimistic,
        int mutationLimit = 0)
    {
        string uniqueId = Guid.NewGuid().ToString("N");
        (KeyValueResponseType type, TransactionHandle handle) = await kahuna.LocateAndStartTransaction(
            new KeyValueTransactionOptions { CoordinatorKey = uniqueId, Locking = locking, ReadValidation = ReadValidation.None },
            CancellationToken.None);
        Assert.AreEqual(KeyValueResponseType.Set, type);
        return new KvTransaction(handle.TransactionId, uniqueId, isReadOnly: false, CamusIsolationLevel.ReadCommitted,
            CamusTransactionMode.ReadWrite, mutationLimit: mutationLimit, locking: locking);
    }

    private static async Task CommitAsync(IKahuna kahuna, KvTransaction tx)
    {
        (KeyValueResponseType result, _) = await kahuna.LocateAndCommitTransaction(tx.Handle, CancellationToken.None);
        Assert.AreEqual(KeyValueResponseType.Committed, result);
    }

    private static Task RollbackAsync(IKahuna kahuna, KvTransaction tx)
        => kahuna.LocateAndRollbackTransaction(tx.Handle, CancellationToken.None);

    private static async Task<ObjectIdValue> SeedAsync(IKahuna kahuna, KvTableStore store, byte value)
    {
        ObjectIdValue rowId = Generate();
        KvTransaction seed = await BeginAsync(kahuna);
        await store.InsertRow(seed, rowId, [value]);
        await CommitAsync(kahuna, seed);
        return rowId;
    }

    /// <summary>Commits <paramref name="value"/> into the row in a transaction of its own.</summary>
    private static async Task CommitOtherAsync(IKahuna kahuna, KvTableStore store, ObjectIdValue rowId, byte value)
    {
        KvTransaction other = await BeginAsync(kahuna);
        await store.UpdateRowsBatch(other, [Row(rowId, value)]);
        await CommitAsync(kahuna, other);
    }

    private static async Task<byte[]?> CommittedAsync(IKahuna kahuna, KvTableStore store, ObjectIdValue rowId)
    {
        KvTransaction read = await BeginAsync(kahuna);
        ReadOnlyMemory<byte>? row = await store.GetRow(read, rowId);
        await RollbackAsync(kahuna, read);
        return row?.ToArray();
    }

    private static KvTableStore.RowUpdate Row(ObjectIdValue rowId, byte value, long? uniqueKey = null) => new()
    {
        RowId = rowId,
        NewRowData = BranchKvCodec.EncodeValue([value]),
        NewIndexEntries = uniqueKey is { } key
            ? [new KvTableStore.IndexWrite("ux", new CompositeColumnValue([new ColumnValue(ColumnType.Integer64, key)]), Unique: true)]
            : null,
    };

    [Test]
    public async Task ARowThatChangedAfterTheRead_IsComputedAgain_InTheSameTransaction()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c1");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub, mutationLimit: 100);
        HLCTimestamp age = tx.TransactionId;
        List<byte> seen = [];

        bool settled = await store.TryUpdateComparedRowAsync(tx, rowId, async row =>
        {
            seen.Add(row.Span[0]);
            if (seen.Count <= 2)
                await CommitOtherAsync(stub, store, rowId, (byte)(seen.Count * 10));

            return Row(rowId, (byte)(row.Span[0] + 1));
        });

        Assert.IsTrue(settled);
        CollectionAssert.AreEqual(new byte[] { 1, 10, 20 }, seen, "each attempt must see the row the last commit left");
        Assert.AreEqual(age, tx.TransactionId, "the transaction must keep its age");
        Assert.AreEqual(1, tx.MutationCount, "the refused attempts must not spend the mutation budget");
        Assert.AreEqual(1, tx.GetModifiedKeyPairs().Count());

        await CommitAsync(stub, tx);
        CollectionAssert.AreEqual(new byte[] { 21 }, await CommittedAsync(stub, store, rowId));
    }

    /// <summary>The write is the proof of the read, so a commit after the write and before the end must not be possible.</summary>
    [Test]
    public async Task AWrittenRow_CannotBeChangedByAnotherTransactionBeforeTheCommit()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c2", deadlineMs: 200);
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        Assert.IsTrue(await store.TryUpdateComparedRowAsync(tx, rowId, row => Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, (byte)(row.Span[0] + 1)))));

        KvTransaction other = await BeginAsync(stub);
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() => store.UpdateRowsBatch(other, [Row(rowId, 99)]))!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused.Code, refused.Message);
        await RollbackAsync(stub, other);

        await CommitAsync(stub, tx);
        CollectionAssert.AreEqual(new byte[] { 2 }, await CommittedAsync(stub, store, rowId));
    }

    [Test]
    public async Task ARowTheCallerDoesNotWrite_AndARowThatIsGone_AreLeftToTheRegisteredRead()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c3");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        stub.SetSizes.Clear();

        KvTransaction tx = await BeginAsync(stub);
        Assert.IsFalse(await store.TryUpdateComparedRowAsync(tx, rowId, static _ => Task.FromResult<KvTableStore.RowUpdate?>(null)));
        Assert.IsFalse(await store.TryUpdateComparedRowAsync(tx, Generate(), static _ => throw new InvalidOperationException("an absent row has nothing to compute")));

        Assert.IsEmpty(stub.SetSizes);
        Assert.IsTrue(tx.HoldsNoLocksOrWrites);
        await RollbackAsync(stub, tx);
    }

    /// <summary>A transaction that already has a view of the row must keep it, so the compare must not replace it.</summary>
    [Test]
    public async Task ARowTheTransactionReadOrWroteBefore_IsLeftToTheRegisteredRead()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c4");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);

        static Task<KvTableStore.RowUpdate?> Unexpected(ReadOnlyMemory<byte> _) => throw new InvalidOperationException("the row must not be read again");

        KvTransaction wrote = await BeginAsync(stub);
        await store.UpdateRowsBatch(wrote, [Row(rowId, 5)]);
        Assert.IsFalse(await store.TryUpdateComparedRowAsync(wrote, rowId, Unexpected));
        await RollbackAsync(stub, wrote);

        KvTransaction read = await BeginAsync(stub);
        read.RememberPointRead(wrote.GetModifiedKeyPairs().Single().key, new byte[] { 1 });
        Assert.IsFalse(await store.TryUpdateComparedRowAsync(read, rowId, Unexpected));
        await RollbackAsync(stub, read);

        KvTransaction pessimistic = await BeginAsync(stub, KeyValueTransactionLocking.Pessimistic);
        Assert.IsFalse(await store.TryUpdateComparedRowAsync(pessimistic, rowId, Unexpected));
        await RollbackAsync(stub, pessimistic);
    }

    /// <summary>
    /// An earlier read that the transaction does not remember, such as one of a scan, left a pin in Kahuna.
    /// The write must fail when the row changed after that read, although the unregistered read was newer.
    /// </summary>
    [Test]
    public async Task ARowPinnedByAnEarlierRead_IsRefusedWhenItChanged()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c5");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        Assert.IsNotNull((await store.GetRowsBatch(tx, [rowId]))[0]);
        Assert.IsFalse(tx.HasRememberedPointReads, "the read must be one that the transaction does not remember");
        await CommitOtherAsync(stub, store, rowId, 50);

        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() =>
            store.TryUpdateComparedRowAsync(tx, rowId, row => Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, (byte)(row.Span[0] + 1)))))!;

        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused.Code, refused.Message);
        await RollbackAsync(stub, tx);
        CollectionAssert.AreEqual(new byte[] { 50 }, await CommittedAsync(stub, store, rowId));
    }

    /// <summary>
    /// The unique entry was computed from the old row, so its duplicate says nothing when the row changed in
    /// the same answer.
    /// </summary>
    [Test]
    public async Task AChangedRow_ComesBeforeADuplicateOfTheSameAnswer()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c6");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        stub.Answers.Enqueue(static items => AnswerEach(items, row: KeyValueResponseType.NotSet, others: KeyValueResponseType.NotSet));

        KvTransaction tx = await BeginAsync(stub);
        int attempts = 0;
        Assert.IsTrue(await store.TryUpdateComparedRowAsync(tx, rowId, row => Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, 2, uniqueKey: ++attempts))));

        Assert.AreEqual(2, attempts);
        await CommitAsync(stub, tx);
    }

    /// <summary>
    /// While another transaction holds the row, that transaction can be the one that wrote the duplicate. The
    /// entry must be asked again together with the row, and every entry must arrive.
    /// </summary>
    [Test]
    public async Task ADuplicateWhileTheRowIsHeld_IsAskedAgainWithTheRow()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c7");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        KvTransaction tx = await BeginAsync(stub);

        stub.SetSizes.Clear();
        stub.Answers.Enqueue(items => AnswerEach(items, KeyValueResponseType.MustRetry, KeyValueResponseType.NotSet,
            rowHolder: new HLCTimestamp(tx.TransactionId.N, tx.TransactionId.L + 1_000, 0)));

        KvTableStore.RowUpdate update = new()
        {
            RowId = rowId,
            NewRowData = BranchKvCodec.EncodeValue([2]),
            NewIndexEntries =
            [
                new KvTableStore.IndexWrite("ux", new CompositeColumnValue([new ColumnValue(ColumnType.Integer64, 7L)]), Unique: true),
                new KvTableStore.IndexWrite("uy", new CompositeColumnValue([new ColumnValue(ColumnType.Integer64, 8L)]), Unique: true),
            ],
        };
        Assert.IsTrue(await store.TryUpdateComparedRowAsync(tx, rowId, _ => Task.FromResult<KvTableStore.RowUpdate?>(update)));

        CollectionAssert.AreEqual(new[] { 3, 3 }, stub.SetSizes, "the row and both entries must be sent again");
        Assert.AreEqual(3, tx.GetModifiedKeyPairs().Count());
        await CommitAsync(stub, tx);
    }

    [Test]
    public async Task ADuplicateOfACurrentRow_FailsTheStatement()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c8");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        ObjectIdValue otherRow = await SeedAsync(stub, store, 1);

        KvTransaction owner = await BeginAsync(stub);
        await store.UpdateRowsBatch(owner, [Row(otherRow, 1, uniqueKey: 7)]);
        await CommitAsync(stub, owner);

        KvTransaction tx = await BeginAsync(stub);
        CamusDBException duplicate = Assert.ThrowsAsync<CamusDBException>(() =>
            store.TryUpdateComparedRowAsync(tx, rowId, _ => Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, 2, uniqueKey: 7))))!;

        Assert.AreEqual(CamusDBErrorCodes.DuplicateUniqueKeyValue, duplicate.Code, duplicate.Message);
        await RollbackAsync(stub, tx);
    }

    /// <summary>
    /// A batch over several leaders can be staged in part before the row is refused. The staged entry was
    /// computed from the old row, so the transaction must end and must know the key it holds.
    /// </summary>
    [Test]
    public async Task AChangedRow_AfterAPartOfTheBatchWasStaged_EndsTheTransaction()
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c9");
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        stub.Answers.Enqueue(static items => AnswerEach(items, row: KeyValueResponseType.NotSet, others: KeyValueResponseType.Set));

        KvTransaction tx = await BeginAsync(stub);
        RetryableAbortSink aborts = new();
        int attempts = 0;
        await store.TryUpdateComparedRowAsync(tx, rowId, _ => { attempts++; return Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, 2, uniqueKey: 7)); }, aborts);

        Assert.IsTrue(aborts.HasAbort);
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, aborts.Abort!.Code);
        Assert.AreEqual(1, attempts, "the row must not be written again over the staged part");
        Assert.That(tx.GetModifiedKeyPairs().Single().key, Does.Contain("|i:ux/"));
        await RollbackAsync(stub, tx);
    }

    /// <summary>
    /// The compare refuses every attempt although the committed row stays the same, as it does when the answer
    /// to a set was lost after Kahuna staged it. The statement must end and must not spin. A transaction that
    /// holds a write gets one lock-wait deadline for all attempts, and one that holds nothing gets five.
    /// </summary>
    [TestCase(false, 1_000)]
    [TestCase(true, 200)]
    public async Task ACompareThatNeverSucceeds_EndsAtTheLimitOfItsLockWaits(bool holdsWrite, int limitMs)
    {
        (EmbeddedKahuna node, AnsweringKahuna stub, KvTableStore store) = await CreateStoreAsync("c10", deadlineMs: 200);
        await using EmbeddedKahuna __ = node;
        ObjectIdValue rowId = await SeedAsync(stub, store, 1);
        ObjectIdValue otherRow = await SeedAsync(stub, store, 1);

        KvTransaction tx = await BeginAsync(stub);
        if (holdsWrite)
            await store.UpdateRowsBatch(tx, [Row(otherRow, 5)]);
        stub.SetSizes.Clear();
        stub.Always = static items => AnswerEach(items, row: KeyValueResponseType.NotSet, others: KeyValueResponseType.NotApplied);

        Stopwatch sw = Stopwatch.StartNew();
        CamusDBException refused = Assert.ThrowsAsync<CamusDBException>(() =>
            store.TryUpdateComparedRowAsync(tx, rowId, _ => Task.FromResult<KvTableStore.RowUpdate?>(Row(rowId, 2))))!;

        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused.Code, refused.Message);
        Assert.GreaterOrEqual(sw.ElapsedMilliseconds, limitMs - 10);
        if (holdsWrite)
            Assert.Less(sw.ElapsedMilliseconds, 900, "a transaction that holds a write must not wait five times");
        Assert.Less(stub.SetSizes.Count, 60, "attempts on an unchanged row must wait between them");
        await RollbackAsync(stub, tx);
    }
}
