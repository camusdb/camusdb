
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
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Cache;

/// <summary>
/// A commit closes the session first, to learn the exact keys that the result cache must evict. When the
/// node of the session is out of reach, the close gets no answer for as long as that lasts. The commit then
/// goes on after one try, and the cache evicts by the tables that the transaction wrote to.
/// </summary>
[TestFixture]
public sealed class TestCommitWithoutCloseAnswer
{
    private const string DatabaseId = "testdb";

    /// <summary>
    /// Wraps a real node. The close answers <c>MustRetry</c> unless <see cref="CloseAnswers"/> is set. A
    /// commit answers from <see cref="CommitAnswer"/>, or goes to the node when that is null.
    /// </summary>
    private sealed class LostSessionKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal bool CloseAnswers;

        internal TimeSpan CloseTakes = TimeSpan.Zero;

        internal KeyValueResponseType? CommitAnswer;

        /// <summary>Runs when a commit request arrives, before it is answered.</summary>
        internal Action? OnCommit;

        /// <summary>Holds back the answer of each write until it completes. The node has applied the write by then.</summary>
        internal Task? WriteAnswersAfter;

        internal readonly TaskCompletionSource WriteApplied = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int CloseRequests;

        internal int CommitRequests;

        public override async Task<(KeyValueResponseType, TransactionWorkingSet?)> LocateAndCloseTransaction(
            string coordinatorKey, HLCTimestamp transactionId, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref CloseRequests);

            if (CloseAnswers)
                return await base.LocateAndCloseTransaction(coordinatorKey, transactionId, cancellationToken);

            await Task.Delay(CloseTakes, cancellationToken);
            return (KeyValueResponseType.MustRetry, null);
        }

        public override Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref CommitRequests);
            OnCommit?.Invoke();

            return CommitAnswer is { } answer
                ? Task.FromResult(TransactionCommitAnswer.Of(answer, null))
                : base.LocateAndCommitTransaction(handle, cancellationToken);
        }

        public override async Task<KeyValueWriteAnswer> LocateAndTrySetKeyValue(
            HLCTimestamp transactionId, string key, byte[]? value, byte[]? compareValue, long compareRevision, KeyValueFlags flags,
            int expiresMs, KeyValueDurability durability, CancellationToken cancellationToken, long routedGeneration = 0,
            string coordinatorKey = "", TransactionOperationId operationId = default)
        {
            KeyValueWriteAnswer answer = await base.LocateAndTrySetKeyValue(
                transactionId, key, value, compareValue, compareRevision, flags, expiresMs, durability, cancellationToken,
                routedGeneration, coordinatorKey, operationId);

            if (WriteAnswersAfter is { } release)
            {
                WriteApplied.TrySetResult();
                await release;
            }

            return answer;
        }
    }

    /// <summary>One node, a cache, and a manager whose session is lost.</summary>
    private sealed record Engine(EmbeddedKahuna Node, LostSessionKahuna Kahuna, QueryResultCache Cache, KvTransactionsManager Transactions) : IAsyncDisposable
    {
        public KvTableStore Table(string tableId) => new(Kahuna, CamusDBOptions.Default, DatabaseId, tableId);

        public Task<KvTransaction> BeginAsync() => Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Optimistic);

        /// <summary>Stores a cached result that read <paramref name="bucket"/> of <paramref name="table"/>.</summary>
        public async Task PublishAsync(string fingerprint, KvTableStore table, string bucket)
        {
            QueryCacheStatus status = await PublishAsync(fingerprint, Cache.PublishGate.SnapshotGenerations([table.RowKeySpace]), bucket);
            Assert.That(status, Is.EqualTo(QueryCacheStatus.Miss), "the entry must be stored before the write");
        }

        public async Task<QueryCacheStatus> PublishAsync(string fingerprint, CacheGenerationToken token, string bucket)
        {
            CachedQueryResult result = new("c", DatabaseId, [], fingerprint, default, QueryCacheStatus.Miss);
            (QueryCacheStatus status, _) = await Cache.TryPublishAsync(result, token, new QueryDependencySet([bucket], [], []));
            return status;
        }

        public async Task<bool> IsCachedAsync(string fingerprint) => await Cache.TryGetAsync(DatabaseId, "c", fingerprint) is not null;

        public async ValueTask DisposeAsync()
        {
            Transactions.Dispose();
            Cache.Dispose();
            await Node.DisposeAsync();
        }
    }

    private static async Task<Engine> StartAsync(string tag, int? finalizeRetryBudgetMs = null)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);

        // The results live longer than any wait here, so only an eviction can remove one.
        CamusDBOptions options = CamusDBOptions.Default with
        {
            QueryResultCacheDefaultTtlMs = 600_000,
            TransactionFinalizeRetryBudgetMs = finalizeRetryBudgetMs ?? CamusDBOptions.Default.TransactionFinalizeRetryBudgetMs,
        };

        LostSessionKahuna kahuna = new(node.Kahuna);
        QueryResultCache cache = new(options, sweepIntervalMs: -1);

        return new Engine(node, kahuna, cache, new KvTransactionsManager(kahuna, options, cache: cache));
    }

    private static readonly byte[] SomeRow = [1, 2, 3];

    [Test]
    [NonParallelizable]
    public async Task AnAbortedCommit_EndsAfterOneClose_AndKeepsTheCachedResults()
    {
        await using Engine engine = await StartAsync("CA-01");
        engine.Kahuna.CommitAnswer = KeyValueResponseType.Aborted;

        KvTableStore table = engine.Table("ca01");
        await engine.PublishAsync("rows", table, table.RowKeySpace);

        KvTransaction tx = await engine.BeginAsync();
        await table.InsertRow(tx, new ObjectIdValue(1, 0, 0), SomeRow);

        Stopwatch watch = Stopwatch.StartNew();
        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));
        watch.Stop();

        Assert.That(refused!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionConflict), refused.Message);
        Assert.That(refused.Message, Does.Contain("session close:"), "the message shows how long the close took");
        Assert.That(engine.Kahuna.CloseRequests, Is.EqualTo(1));
        Assert.That(engine.Kahuna.CommitRequests, Is.EqualTo(1));
        Assert.That(watch.ElapsedMilliseconds, Is.LessThan(CamusDBOptions.Default.TransactionFinalizeRetryBudgetMs / 3),
            "the client must not wait for the retry budget");

        Assert.That(await engine.IsCachedAsync("rows"), Is.True, "nothing was committed");
        Assert.That(engine.Cache.PublishGate.HasInFlightWrite([table.RowKeySpace]), Is.False);
    }

    /// <summary>
    /// The node applied the write, and its answer is still on the way when the COMMIT comes. The transaction
    /// does not have the key in its own list then, and the commit stores it.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ACommitWithAWriteThatStillRuns_EvictsEveryResultOfItsTable()
    {
        await using Engine engine = await StartAsync("CA-02");

        KvTableStore table = engine.Table("ca02");
        KvTableStore longerId = engine.Table("ca02b");
        await engine.PublishAsync("rows", table, table.RowKeySpace);
        await engine.PublishAsync("index", table, table.IndexKeySpace("ix"));
        await engine.PublishAsync("other", longerId, longerId.RowKeySpace);
        CacheGenerationToken beforeTheWrite = engine.Cache.PublishGate.SnapshotGenerations([table.RowKeySpace]);

        KvTransaction tx = await engine.BeginAsync();

        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        engine.Kahuna.WriteAnswersAfter = release.Task;
        ObjectIdValue rowId = new(2, 0, 0);
        Task write = table.InsertRow(tx, rowId, SomeRow);
        await engine.Kahuna.WriteApplied.Task.WaitAsync(TimeSpan.FromSeconds(10));

        Assert.That(tx.GetModifiedKeyPairs(), Is.Empty, "the transaction does not know of the write yet");

        await engine.Transactions.CommitAsync(tx);
        release.SetResult();
        await write;

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Committed));
        Assert.That(await table.GetRow(KvTransaction.CreateReadOnly(), rowId), Is.Not.Null, "the commit stored the write");
        Assert.That(engine.Kahuna.CloseRequests, Is.EqualTo(1));

        Assert.That(await engine.IsCachedAsync("rows"), Is.False);
        Assert.That(await engine.IsCachedAsync("index"), Is.False, "nothing says which index the write touched");
        Assert.That(await engine.IsCachedAsync("other"), Is.True, "another table, whose id starts with the same letters");

        Assert.That(await engine.PublishAsync("late", beforeTheWrite, table.RowKeySpace), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish),
            "a query that read before the commit must not store its rows after it");
        Assert.That(engine.Cache.PublishGate.HasInFlightWrite([table.RowKeySpace]), Is.False);
    }

    /// <summary>
    /// A statement reserves a write to a second table while the commit request is on its way. The table had
    /// no mark, so the fence must cover it and must not take the mark of another transaction off it.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ATableThatJoinsDuringTheCommit_IsEvictedToo()
    {
        await using Engine engine = await StartAsync("CA-03");

        KvTableStore first = engine.Table("ca03");
        KvTableStore late = engine.Table("ca03late");
        await engine.PublishAsync("late", late, late.RowKeySpace);

        KvTransaction tx = await engine.BeginAsync();
        await first.InsertRow(tx, new ObjectIdValue(3, 0, 0), SomeRow);

        engine.Cache.PublishGate.MarkWriteInFlight([late.RowKeySpace]);
        engine.Kahuna.OnCommit = () => tx.ReserveMutations(1, late.RowKeySpace);

        await engine.Transactions.CommitAsync(tx);

        Assert.That(await engine.IsCachedAsync("late"), Is.False);
        Assert.That(engine.Cache.PublishGate.HasInFlightWrite([first.RowKeySpace]), Is.False);
        Assert.That(engine.Cache.PublishGate.HasInFlightWrite([late.RowKeySpace]), Is.True, "the mark of the other transaction stays");
    }

    [Test]
    [NonParallelizable]
    public async Task AnAnsweredClose_EvictsByTheExactKeys()
    {
        await using Engine engine = await StartAsync("CA-04");
        engine.Kahuna.CloseAnswers = true;

        KvTableStore table = engine.Table("ca04");
        await engine.PublishAsync("rows", table, table.RowKeySpace);
        await engine.PublishAsync("index", table, table.IndexKeySpace("ix"));

        KvTransaction tx = await engine.BeginAsync();
        await table.InsertRow(tx, new ObjectIdValue(4, 0, 0), SomeRow);
        await engine.Transactions.CommitAsync(tx);

        Assert.That(await engine.IsCachedAsync("rows"), Is.False);
        Assert.That(await engine.IsCachedAsync("index"), Is.True, "the write touched no key of the index");
    }

    /// <summary>
    /// A commit has no entry to remove from an empty cache. It must still raise the fence and take its mark off: a
    /// statement that read before the commit stores nothing, and one that starts after it does.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ACommitBesideAnEmptyCache_RefusesTheStatementThatRuns([Values] bool closeAnswers)
    {
        await using Engine engine = await StartAsync("empty-cache");
        engine.Kahuna.CloseAnswers = closeAnswers;

        KvTableStore table = engine.Table("empty");
        CacheGenerationToken before = engine.Cache.PublishGate.SnapshotGenerations([table.RowKeySpace]);

        KvTransaction tx = await engine.BeginAsync();
        await table.InsertRow(tx, new ObjectIdValue(12, 0, 0), SomeRow);
        await engine.Transactions.CommitAsync(tx);

        Assert.That(engine.Cache.EntryCount, Is.Zero);
        Assert.That(engine.Cache.PublishGate.HasInFlightWrite([table.RowKeySpace]), Is.False);
        Assert.That(await engine.PublishAsync("during", before, table.RowKeySpace), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));

        await engine.PublishAsync("after", table, table.RowKeySpace);
        Assert.That(await engine.IsCachedAsync("after"), Is.True);
    }

    /// <summary>
    /// The close takes the whole budget and the commit gets no outcome. The commit is sent once, because the
    /// client waits for both together.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task TheCloseAndTheCommit_ShareOneBudget()
    {
        const int budgetMs = 1_000;
        await using Engine engine = await StartAsync("CA-05", budgetMs);
        engine.Kahuna.CloseTakes = TimeSpan.FromMilliseconds(budgetMs);
        engine.Kahuna.CommitAnswer = KeyValueResponseType.MustRetry;

        KvTableStore table = engine.Table("ca05");
        await engine.PublishAsync("rows", table, table.RowKeySpace);

        KvTransaction tx = await engine.BeginAsync();
        await table.InsertRow(tx, new ObjectIdValue(5, 0, 0), SomeRow);

        int commitsAtTheAnswer = 0;
        CamusDBException? unresolved = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            try
            {
                await engine.Transactions.CommitAsync(tx);
            }
            finally
            {
                commitsAtTheAnswer = Volatile.Read(ref engine.Kahuna.CommitRequests);
            }
        });

        Assert.That(unresolved!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionFinalizeUnresolved), unresolved.Message);
        Assert.That(commitsAtTheAnswer, Is.EqualTo(1), "the close used up the budget");
        Assert.That(await engine.IsCachedAsync("rows"), Is.False, "the write can have been committed");
    }

    /// <summary>The node asks for the outcome itself, and each time it sends one close and one commit.</summary>
    [Test]
    [NonParallelizable]
    public async Task TheFollowUpOfTheNode_SendsOneCloseForEachCommit()
    {
        await using Engine engine = await StartAsync("CA-06", finalizeRetryBudgetMs: 2_000);
        engine.Kahuna.CommitAnswer = KeyValueResponseType.MustRetry;

        KvTransaction tx = await engine.BeginAsync();
        await engine.Table("ca06").InsertRow(tx, new ObjectIdValue(6, 0, 0), SomeRow);

        Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));
        Assert.That(engine.Kahuna.CloseRequests, Is.EqualTo(1));
        int commitsOfTheClient = engine.Kahuna.CommitRequests;
        Assert.That(commitsOfTheClient, Is.GreaterThan(1), "the commit is still repeated");

        engine.Kahuna.OnCommit = () =>
        {
            if (Volatile.Read(ref engine.Kahuna.CommitRequests) >= commitsOfTheClient + 2)
                engine.Kahuna.CommitAnswer = KeyValueResponseType.Aborted;
        };

        Stopwatch watch = Stopwatch.StartNew();
        while (tx.Status != KvTransactionStatus.RolledBack && watch.Elapsed < TimeSpan.FromSeconds(20))
            await Task.Delay(25);

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.RolledBack));
        Assert.That(engine.Kahuna.CommitRequests, Is.EqualTo(commitsOfTheClient + 2));
        Assert.That(engine.Kahuna.CloseRequests, Is.EqualTo(3), "one for the client, two for the node");
    }

    /// <summary>A write that ends while the key list is copied must not break the copy.</summary>
    [Test]
    public async Task TheKeyList_CanBeCopiedWhileAWriteEnds()
    {
        KvTransaction tx = new(new HLCTimestamp(1, 1, 1), "probe");
        const int writes = 10_000;

        Task writer = Task.Run(() =>
        {
            for (int i = 0; i < writes; i++)
                tx.TrackModified($"db:t|r/{i}", KeyValueDurability.Persistent);
        });

        int seen = 0;
        while (!writer.IsCompleted)
        {
            int count = tx.GetModifiedKeyPairs().Count;
            Assert.That(count, Is.GreaterThanOrEqualTo(seen));
            seen = count;
        }

        await writer;
        Assert.That(tx.GetModifiedKeyPairs(), Has.Count.EqualTo(writes));
    }

    [Test]
    public void AReservedWrite_RecordsItsTable_WithAndWithoutAMutationLimit()
    {
        foreach (int limit in new[] { 0, 10 })
        {
            KvTransaction tx = new(new HLCTimestamp(1, 1, 1), "probe", mutationLimit: limit);

            tx.ReserveMutations(0, "db:none|r");
            tx.ReserveMutations(1, "db:a|r");
            tx.ReserveMutations(2, "db:a|r");
            tx.ReserveMutations(1, "db:b|r");

            Assert.That(tx.GetWrittenRowKeySpaces().Order(StringComparer.Ordinal), Is.EqualTo(new[] { "db:a|r", "db:b|r" }), $"limit {limit}");
        }
    }
}
