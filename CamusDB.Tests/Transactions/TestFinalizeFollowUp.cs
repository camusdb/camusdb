/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// A commit or a rollback that returns <see cref="CamusDBErrorCodes.TransactionFinalizeUnresolved"/> leaves
/// the transaction with no outcome. The node then asks for the outcome itself, one request at a time,
/// until it has one, and a client that sends COMMIT or ROLLBACK again gets what the node found.
/// </summary>
[TestFixture]
public sealed class TestFinalizeFollowUp
{
    private static readonly TimeSpan EndsWithin = TimeSpan.FromSeconds(20);

    /// <summary>
    /// Wraps a real node. A commit or a rollback request answers from <see cref="CommitAnswer"/> or
    /// <see cref="RollbackAnswer"/> when the function returns one for the request's number (from 1), and
    /// goes to the real coordinator otherwise. Counts the requests and how many were under way at once.
    /// </summary>
    private sealed class ScriptedFinalizeKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal Func<int, TransactionCommitAnswer?>? CommitAnswer;

        internal Func<int, KeyValueResponseType?>? RollbackAnswer;

        /// <summary>Runs before each commit request goes on, with the request's number.</summary>
        internal Func<int, Task>? BeforeCommit;

        internal int CommitRequests;

        internal int RollbackRequests;

        internal int MostAtOnce;

        private int underWay;

        private void Enter()
        {
            int now = Interlocked.Increment(ref underWay);
            int seen;
            while (now > (seen = Volatile.Read(ref MostAtOnce)) && Interlocked.CompareExchange(ref MostAtOnce, now, seen) != seen) { }
        }

        public override async Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            int request = Interlocked.Increment(ref CommitRequests);
            Enter();
            try
            {
                if (BeforeCommit is { } before)
                    await before(request);

                return CommitAnswer?.Invoke(request) ?? await base.LocateAndCommitTransaction(handle, cancellationToken);
            }
            finally
            {
                Interlocked.Decrement(ref underWay);
            }
        }

        public override async Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            int request = Interlocked.Increment(ref RollbackRequests);
            Enter();
            try
            {
                return RollbackAnswer?.Invoke(request) ?? await base.LocateAndRollbackTransaction(handle, cancellationToken);
            }
            finally
            {
                Interlocked.Decrement(ref underWay);
            }
        }
    }

    private static readonly TransactionCommitAnswer NoOutcome =
        new(KeyValueResponseType.MustRetry, null, CommitRefusalClass.Unresolved, "The forwarded commit was not answered");

    /// <summary>A manager whose finalize sends one request per call of the client, so a test counts requests exactly.</summary>
    private static async Task<(EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr)> CreateAsync(string tag)
    {
        EmbeddedKahuna node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync($"{tag}/warmup", CancellationToken.None);

        ScriptedFinalizeKahuna kahuna = new(node.Kahuna);

        return (node, kahuna, new KvTransactionsManager(kahuna, CamusDBOptions.Default with { TransactionFinalizeRetryBudgetMs = 0 }));
    }

    private static Task<KvTransaction> BeginAsync(KvTransactionsManager mgr) =>
        mgr.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);

    private static async Task EventuallyAsync(Func<bool> done, string what)
    {
        Stopwatch timer = Stopwatch.StartNew();
        while (!done() && timer.Elapsed < EndsWithin)
            await Task.Delay(25);

        Assert.IsTrue(done(), $"after {timer.ElapsedMilliseconds} ms: {what}");
    }

    private static void AssertUnresolved(AsyncTestDelegate finalize)
    {
        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(finalize);
        Assert.AreEqual(CamusDBErrorCodes.TransactionFinalizeUnresolved, ex!.Code, ex.Message);
    }

    [Test]
    [NonParallelizable]
    public async Task TheNodeAsksAgainUntilTheCommitHasAnOutcome_AndALaterCommitGetsItsToken()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-01");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        // The first three requests get no answer; the fourth reaches the coordinator.
        kahuna.CommitAnswer = request => request <= 3 ? NoOutcome : null;

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));
        Assert.AreEqual(1, kahuna.CommitRequests);

        await EventuallyAsync(() => tx.Status == KvTransactionStatus.Committed, $"the transaction is {tx.Status}");

        Assert.AreEqual(4, kahuna.CommitRequests, "one request by the client, three by the node");
        Assert.AreEqual(1, kahuna.MostAtOnce);
        Assert.IsFalse(mgr.HasUnfinishedTransactions);

        // The client comes back: it gets the commit's token, and no request goes out for it.
        HLCTimestamp token = await mgr.CommitAsync(tx);
        Assert.IsFalse(token.IsNull());
        Assert.AreEqual(token, await mgr.CommitAsync(tx));
        Assert.AreEqual(4, kahuna.CommitRequests);

        CamusDBException? rollback = Assert.ThrowsAsync<CamusDBException>(async () => await mgr.RollbackAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionAlreadyCompleted, rollback!.Code, rollback.Message);
    }

    [Test]
    [NonParallelizable]
    public async Task ACommitThatTheNodeFindsRefused_GivesTheRefusalToALaterCommit_AndAcceptsARollback()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-02");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        kahuna.CommitAnswer = request => request == 1
            ? NoOutcome
            : new TransactionCommitAnswer(KeyValueResponseType.Aborted, null, CommitRefusalClass.Unresolved, "refused for the test");

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));

        await EventuallyAsync(() => tx.Status == KvTransactionStatus.RolledBack, $"the transaction is {tx.Status}");
        Assert.AreEqual(2, kahuna.CommitRequests);
        Assert.IsFalse(mgr.HasUnfinishedTransactions);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await mgr.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code, refused.Message);
        StringAssert.Contains("refused for the test", refused.Message);

        await mgr.RollbackAsync(tx);
        Assert.AreEqual(2, kahuna.CommitRequests);
        Assert.AreEqual(0, kahuna.RollbackRequests);
    }

    /// <summary>
    /// The commit admission window refuses a commit whose timestamp is too old for its log entry. Nothing
    /// was committed and a new attempt takes a new timestamp, so the client must get the code that says so,
    /// with the cause in the message.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ACommitRefusedByTheAdmissionWindow_IsARetryableConflictThatNamesTheWindow()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-09");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        kahuna.CommitAnswer = _ => new TransactionCommitAnswer(
            KeyValueResponseType.Aborted, null, CommitRefusalClass.CommitTimestampOutsideWindow, "the timestamp was too old");

        KvTransaction tx = await BeginAsync(mgr);
        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await mgr.CommitAsync(tx));

        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused!.Code, refused.Message);
        StringAssert.Contains(nameof(CommitRefusalClass.CommitTimestampOutsideWindow), refused.Message);
        Assert.IsTrue(SerializableRetryHelper.IsRetryable(refused));
        Assert.AreEqual(1, kahuna.CommitRequests, "the same transaction cannot commit with a second request");
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
    }

    [Test]
    [NonParallelizable]
    public async Task TheNodeFinishesARollbackThatReturnedWithNoOutcome_AndALaterRollbackReturns()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-03");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        kahuna.RollbackAnswer = request => request <= 2 ? KeyValueResponseType.MustRetry : null;

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.RollbackAsync(tx));

        await EventuallyAsync(() => tx.Status == KvTransactionStatus.RolledBack, $"the transaction is {tx.Status}");
        Assert.AreEqual(3, kahuna.RollbackRequests, "one request by the client, two by the node");
        Assert.AreEqual(0, kahuna.CommitRequests);
        Assert.IsFalse(mgr.HasUnfinishedTransactions);

        await mgr.RollbackAsync(tx);
        Assert.AreEqual(3, kahuna.RollbackRequests);
    }

    /// <summary>
    /// A COMMIT sent while a rollback has no outcome could meet a transaction that is half rolled back,
    /// so it is refused and no commit request goes out.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ACommitSentAfterARollbackWithNoOutcome_IsRefused_AndSendsNoRequest()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-08");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        kahuna.RollbackAnswer = _ => KeyValueResponseType.MustRetry;

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.RollbackAsync(tx));

        CamusDBException? commit = Assert.ThrowsAsync<CamusDBException>(async () => await mgr.CommitAsync(tx));

        Assert.AreEqual(CamusDBErrorCodes.TransactionAlreadyCompleted, commit!.Code, commit.Message);
        StringAssert.Contains("is being rolled back", commit.Message);
        Assert.AreEqual(0, kahuna.CommitRequests);
        Assert.AreEqual(KvTransactionStatus.Finalizing, tx.Status);
    }

    /// <summary>
    /// The commit took effect and its answer was lost, so the client has <c>CADB0509</c>. A ROLLBACK
    /// sent then cannot undo the commit: the coordinator answers that the transaction is committed. The
    /// transaction ends as committed, with its commit timestamp, and the rollback is refused.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ARollbackSentAfterACommitThatTookEffect_EndsTheTransactionAsCommitted()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-04");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        // The first request reaches the coordinator and commits; its answer does not come back.
        kahuna.BeforeCommit = async request =>
        {
            if (request != 1)
                return;

            kahuna.BeforeCommit = null;
            await kahuna.LocateAndCommitTransaction(Committing!.Handle, CancellationToken.None);
            throw new InvalidOperationException("the answer of the commit was lost");
        };

        KvTransaction tx = Committing = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));

        CamusDBException? rollback = Assert.ThrowsAsync<CamusDBException>(async () => await mgr.RollbackAsync(tx));

        Assert.AreEqual(CamusDBErrorCodes.TransactionAlreadyCompleted, rollback!.Code, rollback.Message);
        StringAssert.Contains("is committed", rollback.Message);
        Assert.AreEqual(KvTransactionStatus.Committed, tx.Status);
        Assert.IsFalse(mgr.HasUnfinishedTransactions);
    }

    private KvTransaction? Committing;

    /// <summary>
    /// While a request of the node is under way, a COMMIT of the client waits for it and then answers from
    /// what the node found. No second request goes out, and the commit still counts as left by its client
    /// for a schema change that needs its outcome.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ACommitOfTheClientWaitsForTheRequestOfTheNode_AndSendsNone()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-05");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        TaskCompletionSource nodeAsks = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource letItThrough = new(TaskCreationOptions.RunContinuationsAsynchronously);

        kahuna.CommitAnswer = request => request == 1 ? NoOutcome : null;
        kahuna.BeforeCommit = async request =>
        {
            if (request != 2)
                return;

            nodeAsks.TrySetResult();
            await letItThrough.Task;
        };

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));

        await nodeAsks.Task.WaitAsync(EndsWithin);

        Assert.IsTrue(tx.IsCommitLeftWithoutOutcome(0), "a request of the node does not count as an attempt of the client");

        Task<HLCTimestamp> client = mgr.CommitAsync(tx);
        await Task.Delay(300);
        Assert.IsFalse(client.IsCompleted, "the client's COMMIT waits for the request that is under way");
        Assert.AreEqual(2, kahuna.CommitRequests);

        letItThrough.TrySetResult();

        Assert.IsFalse((await client.WaitAsync(EndsWithin)).IsNull());
        Assert.AreEqual(KvTransactionStatus.Committed, tx.Status);
        Assert.AreEqual(2, kahuna.CommitRequests);
        Assert.AreEqual(1, kahuna.MostAtOnce);
    }

    [Test]
    [NonParallelizable]
    public async Task AClientThatAsksAgainAtOnce_CommitsItself_AndTheNodeSendsNothing()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-06");
        await using EmbeddedKahuna __ = node;
        using KvTransactionsManager ___ = mgr;

        kahuna.CommitAnswer = request => request == 1 ? NoOutcome : null;

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));

        Assert.IsFalse((await mgr.CommitAsync(tx)).IsNull());
        Assert.AreEqual(KvTransactionStatus.Committed, tx.Status);

        // Past the grace the node would have asked.
        await Task.Delay(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs + 500);
        Assert.AreEqual(2, kahuna.CommitRequests);
    }

    [Test]
    [NonParallelizable]
    public async Task AManagerThatIsDisposed_StopsAsking()
    {
        (EmbeddedKahuna node, ScriptedFinalizeKahuna kahuna, KvTransactionsManager mgr) = await CreateAsync("FU-07");
        await using EmbeddedKahuna __ = node;

        kahuna.CommitAnswer = _ => NoOutcome;

        KvTransaction tx = await BeginAsync(mgr);
        AssertUnresolved(async () => await mgr.CommitAsync(tx));

        await EventuallyAsync(() => kahuna.CommitRequests >= 2, "the node did not ask");

        mgr.Dispose();
        await Task.Delay(200);
        int afterDispose = kahuna.CommitRequests;

        await Task.Delay(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs + 1_500);
        Assert.AreEqual(afterDispose, kahuna.CommitRequests);
    }
}
