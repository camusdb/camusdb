/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// The rule for a causal token that a client sends: how far it may move the clock of the node, and which
/// snapshot it gives to a read-only transaction.
///
/// <para>The manager under test mints from a clock of its own, separate from the clock of the Kahuna node
/// that starts its sessions. A test can then put the local clock ahead, and the session id behind a token,
/// as they are on two nodes of a cluster.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestCausalTokenClockBound
{
    private const int LocalNode = 1;

    private EmbeddedKahuna node = null!;
    private HybridLogicalClock clock = null!;
    private KvTransactionsManager manager = null!;

    [OneTimeSetUp]
    public async Task StartNodeAsync()
    {
        node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("causal-token/warmup", CancellationToken.None);
    }

    [OneTimeTearDown]
    public async Task StopNodeAsync() => await node.DisposeAsync();

    [SetUp]
    public void CreateManager()
    {
        clock = new HybridLogicalClock();
        manager = new KvTransactionsManager(
            node.Kahuna, CamusDBOptions.Default, new NodeClock(clock, LocalNode, node.Raft.Configuration.MaxClockOffset));
    }

    [TearDown]
    public async Task DisposeClockAsync()
    {
        await manager.RollbackAllActiveAsync();
        clock.Dispose();
    }

    private static long Wall() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    /// <summary>How far the clock under test leads the wall clock, in milliseconds.</summary>
    private long Lead() => clock.SendOrLocalEvent(LocalNode).L - Wall();

    private static HLCTimestamp TokenAhead(long milliseconds) => new(2, Wall() + milliseconds, 0);

    /// <summary>Begins one transaction in each way a client can, with <paramref name="token"/>.</summary>
    private async Task<KvTransaction> BeginAsync(string kind, HLCTimestamp token) => kind switch
    {
        "autocommit" => manager.BeginReadOnly(token),
        "read committed" => await manager.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, causalToken: token),
        "read committed, deferred" => await manager.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, deferStart: true, causalToken: token),
        "serializable" => await manager.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite, causalToken: token),
        "serializable read-only" => await manager.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, causalToken: token),
        _ => throw new ArgumentOutOfRangeException(nameof(kind), kind, null),
    };

    /// <summary>
    /// A token from the future is refused by every begin with the retryable code. The clock does not move
    /// and no transaction stays open.
    /// </summary>
    [TestCase("autocommit")]
    [TestCase("read committed")]
    [TestCase("read committed, deferred")]
    [TestCase("serializable")]
    [TestCase("serializable read-only")]
    public void FutureToken_IsRefusedAndMovesNothing(string kind)
    {
        CamusDBException refusal = Assert.ThrowsAsync<CamusDBException>(
            () => BeginAsync(kind, TokenAhead(30L * 24 * 60 * 60 * 1000)))!;

        Assert.That(refusal.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), refusal.Message);
        Assert.That(refusal.Message, Does.StartWith("The causal token "), "the drivers drop a refused token by these words");
        Assert.That(Lead(), Is.LessThan(1_000), "a refused token must not move the clock");
        Assert.That(manager.HasUnfinishedTransactions, Is.False, "a refused begin must leave no transaction");
    }

    /// <summary>A token inside the bound is accepted by every begin. This is the normal clock difference of two nodes.</summary>
    [TestCase("autocommit")]
    [TestCase("read committed")]
    [TestCase("read committed, deferred")]
    [TestCase("serializable")]
    [TestCase("serializable read-only")]
    public async Task TokenInsideTheBound_IsAccepted(string kind)
    {
        HLCTimestamp token = TokenAhead(3_000);

        KvTransaction tx = await BeginAsync(kind, token);

        if (tx.ReadTimestamp.IsNull())
            Assert.That(tx.CausalFloor, Is.EqualTo(token), "a transaction without a fixed snapshot keeps the token as its floor");
        else
            Assert.That(tx.ReadTimestamp > token, Is.True, $"the snapshot {tx.ReadTimestamp} must be later than the token {token}");
    }

    /// <summary>
    /// The clock of a cluster can already lead the wall clock by more than the bound. A token that this
    /// node's clock passed is accepted then, because it moves nothing.
    /// </summary>
    [Test]
    public void TokenBehindAClockThatLeads_IsAccepted()
    {
        HLCTimestamp token = clock.ReceiveEvent(LocalNode, TokenAhead(60_000));

        KvTransaction tx = manager.BeginReadOnly(token);

        Assert.That(tx.ReadTimestamp > token, Is.True);
    }

    /// <summary>
    /// The bound is on the wall clock. Tokens that are each a little ahead of the node's clock cannot move
    /// that clock forward step by step.
    /// </summary>
    [Test]
    public void RepeatedTokens_CannotMoveTheClockPastTheBound()
    {
        int refused = 0;

        for (int i = 0; i < 50; i++)
        {
            HLCTimestamp ahead = clock.SendOrLocalEvent(LocalNode) + 4_000;
            try
            {
                manager.BeginReadOnly(ahead);
            }
            catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.TransactionMustRetry)
            {
                refused++;
            }
        }

        Assert.That(refused, Is.GreaterThan(40));
        Assert.That(Lead(), Is.LessThanOrEqualTo(KvTransactionsManager.MaxCausalTokenLeadMs + 1));
    }

    /// <summary>A token with a counter or a node but no time is malformed input, not a clock difference.</summary>
    [TestCase(0L)]
    [TestCase(-1L)]
    public void TokenWithoutATime_IsInvalidInput(long time)
    {
        CamusDBException refusal = Assert.Throws<CamusDBException>(() => manager.BeginReadOnly(new HLCTimestamp(2, time, 7)))!;

        Assert.That(refusal.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput), refusal.Message);
    }

    /// <summary>
    /// A Serializable read-only transaction reads at the id of its session when that id is not before the
    /// token, and when there is no token.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task SerializableReadOnly_WithoutALaterToken_ReadsAtItsSessionId(bool withToken)
    {
        HLCTimestamp? token = withToken ? TokenAhead(-1_000) : null;

        KvTransaction tx = await manager.BeginAsync(
            CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, causalToken: token);

        Assert.That(tx.TransactionId.IsNull(), Is.False);
        Assert.That(tx.ReadTimestamp, Is.EqualTo(tx.TransactionId));
    }

    /// <summary>
    /// <c>SET TRANSACTION … SERIALIZABLE READ ONLY</c> gives the same floor, whether the session is open
    /// or deferred.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task SetTransactionSerializableReadOnly_KeepsTheTokenAsTheFloor(bool deferStart)
    {
        HLCTimestamp token = TokenAhead(3_000);
        KvTransaction tx = await manager.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, deferStart: deferStart, causalToken: token);

        tx.ApplyIsolationLevel(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, () => manager.MintReadSnapshot(tx));

        Assert.That(tx.ReadTimestamp > token, Is.True, $"the snapshot {tx.ReadTimestamp} must be later than the token {token}");
    }
}
