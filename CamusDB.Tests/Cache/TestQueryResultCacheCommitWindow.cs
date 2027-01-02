
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading;
using System.Threading.Tasks;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Tests.Storage;
using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using NUnit.Framework;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The time between the commit request and the answer that reaches the cache. The rows of the write can be readable in
/// it, so the results that the write makes stale are neither served nor stored. They come back only when it is known
/// that nothing committed.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheCommitWindow
{
    private const string DatabaseId = "testdb";

    /// <summary>The fingerprint of an entry that the write of the test makes stale.</summary>
    private const string Stale = "stale";

    /// <summary>The fingerprint of an entry of the same table that the write does not concern.</summary>
    private const string OtherRow = "other-row";

    private static readonly byte[] SomeRow = [1, 2, 3];

    private static readonly ObjectIdValue written = new(1, 0, 0), other = new(2, 0, 0);

    /// <summary>A node whose answers to a commit can be replaced or held back.</summary>
    private sealed class CommitKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        /// <summary>The answer in place of a commit, which then does not run; or null for the one of the node.</summary>
        internal KeyValueResponseType? Answer;

        /// <summary>The answer in place of the one of the node, after the commit ran.</summary>
        internal KeyValueResponseType? HideAs;

        /// <summary>The answer in place of a rollback, which then does not run.</summary>
        internal KeyValueResponseType? RollbackAnswer;

        /// <summary>Holds each answer back until it completes.</summary>
        internal Task AnswersAfter = Task.CompletedTask;

        internal readonly TaskCompletionSource Decided = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int Commits;

        public override async Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref Commits);

            TransactionCommitAnswer answer = Answer is { } replaced
                ? TransactionCommitAnswer.Of(replaced, null)
                : await base.LocateAndCommitTransaction(handle, cancellationToken);

            Decided.TrySetResult();
            await AnswersAfter;

            return HideAs is { } hidden ? answer with { Type = hidden } : answer;
        }

        public override Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken) =>
            RollbackAnswer is { } answer ? Task.FromResult(answer) : base.LocateAndRollbackTransaction(handle, cancellationToken);
    }

    private sealed record Engine(EmbeddedKahuna Node, CommitKahuna Kahuna, QueryResultCache Cache, KvTransactionsManager Transactions, KvTableStore Table) : IAsyncDisposable
    {
        public Task PublishAsync(string fingerprint, string rowKey) => PublishAsync(
            fingerprint, Cache.PublishGate.SnapshotGenerations([Table.RowKeySpace], Transactions.BeginReadOnly().ReadTimestamp), rowKey);

        public async Task<QueryCacheStatus> PublishAsync(string fingerprint, CacheGenerationToken token, string rowKey)
        {
            QueryDependencySet deps = new([Table.IndexKeySpace("ix")], [rowKey], []);
            token.Reads = new([.. deps.RangeDeps], [.. deps.PointDeps]);

            return (await Cache.TryPublishAsync(
                new("c", DatabaseId, [], fingerprint, token.ReadTimestamp, QueryCacheStatus.Miss), token, deps)).Status;
        }

        public async Task<KvTransaction> WriteAsync()
        {
            KvTransaction tx = await Transactions.BeginAsync(
                CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Optimistic);
            await Table.InsertRow(tx, written, SomeRow);
            return tx;
        }

        /// <summary>What a reader gets for <see cref="Stale"/> now: the entry, a refusal of the cache, or nothing.</summary>
        public string Reader => Cache.Probe(Stale) is { Result: not null } ? "entry" : Cache.Probe(Stale).Bypass.ToString();

        public async Task<bool> IsReadableAsync() => await Table.GetRow(KvTransaction.CreateReadOnly(), written) is not null;

        public async ValueTask DisposeAsync()
        {
            Transactions.Dispose();
            Cache.Dispose();
            await Node.DisposeAsync();
        }
    }

    /// <summary>A node with two entries: one that depends on the row that the test writes, and one that depends on another row.</summary>
    private static async Task<Engine> StartAsync(string tag)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);

        CamusDBOptions options = CamusDBOptions.Default with { QueryResultCacheDefaultTtlMs = 600_000, TransactionFinalizeRetryBudgetMs = 0 };
        CommitKahuna kahuna = new(node.Kahuna);
        QueryResultCache cache = new(options, sweepIntervalMs: -1);

        Engine engine = new(node, kahuna, cache, new KvTransactionsManager(kahuna, options, node.Clock, cache: cache), new(kahuna, options, DatabaseId, tag));
        await engine.PublishAsync(Stale, engine.Table.RowPointKey(written));
        await engine.PublishAsync(OtherRow, engine.Table.RowPointKey(other));
        Assert.That(engine.Reader, Is.EqualTo("entry"));

        return engine;
    }

    private static void AssertTheOtherRowIsServed(Engine engine) =>
        Assert.That(engine.Cache.Probe(OtherRow).Result, Is.Not.Null, "the write has no key of this entry");

    [TestCase(null, "None", TestName = "AnAnswerOnItsWay_HidesTheEntry_ThatTheCommitRemoves")]
    [TestCase(KeyValueResponseType.Aborted, "entry", TestName = "AnAnswerOnItsWay_HidesTheEntry_ThatAnAbortGivesBack")]
    [TestCase(KeyValueResponseType.Errored, "None", TestName = "AnAnswerOnItsWay_HidesTheEntry_ThatAnErrorRemoves")]
    public async Task WhileTheAnswerIsOnItsWay(KeyValueResponseType? answer, string after)
    {
        await using Engine engine = await StartAsync("window");
        CacheGenerationToken before = engine.Cache.PublishGate.SnapshotGenerations(
            [engine.Table.RowKeySpace], engine.Transactions.BeginReadOnly().ReadTimestamp);

        TaskCompletionSource release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        engine.Kahuna.AnswersAfter = release.Task;
        engine.Kahuna.Answer = answer;

        KvTransaction tx = await engine.WriteAsync();
        Task commit = engine.Transactions.CommitAsync(tx);

        try
        {
            await engine.Kahuna.Decided.Task.WaitAsync(TimeSpan.FromSeconds(30));

            Assert.That(await engine.IsReadableAsync(), Is.EqualTo(answer is null), "the store has the row before the commit call returns");
            Assert.That(engine.Reader, Is.EqualTo(nameof(QueryCacheBypassReason.InFlightWrite)));
            AssertTheOtherRowIsServed(engine);

            Assert.That(await engine.PublishAsync("new", before, engine.Table.RowPointKey(written)), Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));
            Assert.That(await engine.PublishAsync("new-other", before, engine.Table.RowPointKey(other)), Is.EqualTo(QueryCacheStatus.Miss));
        }
        finally
        {
            release.SetResult();
        }

        if (answer is null)
            await commit;
        else
            Assert.ThrowsAsync<CamusDBException>(() => commit);

        Assert.That(engine.Reader, Is.EqualTo(after));
        AssertTheOtherRowIsServed(engine);
    }

    private static async Task UntilAsync(Func<bool> condition, string what)
    {
        for (int i = 0; i < 1_200 && !condition(); i++)
            await Task.Delay(25);

        Assert.That(condition(), Is.True, what);
    }

    /// <summary>
    /// The client has the answer that the outcome is not known. The node sends the commit again by itself, and the write
    /// can land at any of those requests. Between two of them the entry must not come back.
    /// </summary>
    [Test]
    public async Task ACommitWithNoOutcome_HidesTheEntry_UntilTheNodeFindsTheOutcome([Values] bool commits)
    {
        await using Engine engine = await StartAsync("no-outcome");
        engine.Kahuna.Answer = KeyValueResponseType.MustRetry;

        KvTransaction tx = await engine.WriteAsync();
        CamusDBException? unresolved = Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));
        Assert.That(unresolved!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionFinalizeUnresolved));

        using CancellationTokenSource stop = new();
        int wrongReads = 0;
        Task reader = Task.Run(() =>
        {
            while (!stop.IsCancellationRequested)
            {
                if (engine.Reader != nameof(QueryCacheBypassReason.InFlightWrite))
                    Interlocked.Increment(ref wrongReads);
            }
        });

        await UntilAsync(() => Volatile.Read(ref engine.Kahuna.Commits) >= 3, "the node asks for the outcome itself");
        stop.Cancel();
        await reader;
        Assert.That(wrongReads, Is.Zero, "a reader got the entry, or a place to store a new one");
        AssertTheOtherRowIsServed(engine);

        engine.Kahuna.Answer = commits ? null : KeyValueResponseType.Aborted;
        await UntilAsync(() => tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack, "the node finds the outcome");

        Assert.That(await engine.IsReadableAsync(), Is.EqualTo(commits));
        await UntilAsync(() => engine.Reader == (commits ? nameof(QueryCacheBypassReason.None) : "entry"), engine.Reader);
        AssertTheOtherRowIsServed(engine);
    }

    /// <summary>The write landed and the node cannot learn it. Nothing looks for the outcome after the answer.</summary>
    [TestCase(KeyValueResponseType.Errored, "None")]
    [TestCase(KeyValueResponseType.RolledBack, "entry")]
    public async Task ARollbackAfterACommitWithNoOutcome_DecidesByItsAnswer(KeyValueResponseType answer, string after)
    {
        await using Engine engine = await StartAsync("rollback");
        engine.Kahuna.Answer = KeyValueResponseType.MustRetry;
        KvTransaction tx = await engine.WriteAsync();
        Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));
        Assert.That(engine.Reader, Is.EqualTo(nameof(QueryCacheBypassReason.InFlightWrite)));

        engine.Kahuna.RollbackAnswer = answer;

        try
        {
            await engine.Transactions.RollbackAsync(tx);
        }
        catch (CamusDBException)
        {
            // The client can get the unknown outcome of the commit here. The cache decides by the answer of the store.
        }

        await UntilAsync(() => engine.Reader == after, $"{engine.Reader}, {tx.Status}");
    }

    /// <summary>The last owner of the transaction ends. The entry can be stale, and no write may stay open in the gate.</summary>
    [Test]
    public async Task TheEndOfTheTransactionManager_RemovesTheEntryOfACommitWithNoOutcome()
    {
        await using Engine engine = await StartAsync("dispose");
        engine.Kahuna.Answer = KeyValueResponseType.MustRetry;
        KvTransaction tx = await engine.WriteAsync();
        Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));

        engine.Transactions.Dispose();

        await UntilAsync(() => engine.Reader == nameof(QueryCacheBypassReason.None), engine.Reader);
        AssertTheOtherRowIsServed(engine);
    }

    /// <summary>The write landed, its answer was lost, and the client sends COMMIT again.</summary>
    [Test]
    public async Task ALostAnswer_HidesTheEntry_AndTheNextCommitRemovesIt()
    {
        await using Engine engine = await StartAsync("lost");
        engine.Kahuna.HideAs = KeyValueResponseType.MustRetry;
        KvTransaction tx = await engine.WriteAsync();
        Assert.ThrowsAsync<CamusDBException>(() => engine.Transactions.CommitAsync(tx));

        Assert.That(await engine.IsReadableAsync(), Is.True, "the write landed");
        Assert.That(engine.Reader, Is.EqualTo(nameof(QueryCacheBypassReason.InFlightWrite)));

        engine.Kahuna.HideAs = null;
        await engine.Transactions.CommitAsync(tx);

        Assert.That(engine.Reader, Is.EqualTo(nameof(QueryCacheBypassReason.None)));

        // A statement that reads after the commit stores its result.
        await engine.PublishAsync(Stale, engine.Table.RowPointKey(written));
        Assert.That(engine.Reader, Is.EqualTo("entry"));
    }

    /// <summary>Two writes hold one entry. The abort of the first one must not give it back while the second one is open.</summary>
    [Test]
    public async Task AnEntryThatTwoWritesHold_ComesBackAfterTheLastOne([Values] bool lastCommits)
    {
        await using Engine engine = await StartAsync("two");
        string key = engine.Table.RowPointKey(written);
        KvTransaction first = new(new HLCTimestamp(1, 1, 0), "first"), second = new(new HLCTimestamp(1, 2, 0), "second");

        CommitCacheFence one = CommitCacheFence.Mark(engine.Cache, first, [(key, KeyValueDurability.Persistent)]);
        CommitCacheFence two = CommitCacheFence.Mark(engine.Cache, second, [(key, KeyValueDurability.Persistent)]);

        one.NotCommitted();
        Assert.That(engine.Reader, Is.EqualTo(nameof(QueryCacheBypassReason.InFlightWrite)));

        if (lastCommits)
            two.Committed(engine.Transactions.BeginReadOnly().ReadTimestamp);
        else
            two.NotCommitted();

        Assert.That(engine.Reader, Is.EqualTo(lastCommits ? nameof(QueryCacheBypassReason.None) : "entry"));

        two.NotCommitted();
        Assert.That(engine.Reader, Is.EqualTo(lastCommits ? nameof(QueryCacheBypassReason.None) : "entry"), "the second end changes nothing");
    }
}
