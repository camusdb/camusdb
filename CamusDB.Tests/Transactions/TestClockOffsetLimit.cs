/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Server.KeyValues.Transactions.Data;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.Transactions;

/// <summary>
/// The timestamps that a transactions manager takes from other nodes, with one past the clock offset limit.
///
/// <para>The manager under test has a clock of its own, separate from the clock of the Kahuna node that runs its
/// sessions, as on a gateway whose coordinator is another node. A test moves the clock of the Kahuna node ahead,
/// which is what a fast wall clock does there. It can also move the real time of the manager's clock.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClockOffsetLimit
{
    private const int LocalNode = 1;

    private const long FarAheadMs = 60_000;

    private static readonly TimeSpan EndsWithin = TimeSpan.FromSeconds(20);

    private EmbeddedKahuna node = null!;
    private ScriptedKahuna kahuna = null!;
    private HybridLogicalClock clock = null!;
    private KvTransactionsManager manager = null!;
    private KvTableStore store = null!;

    /// <summary>How far the real time of the manager's clock is past the wall clock, in milliseconds.</summary>
    private long elapsed;

    [SetUp]
    public async Task StartAsync()
    {
        elapsed = 0;

        node = TestNodeDefaults.InMemoryNode();
        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("clock-limit/warmup", CancellationToken.None);

        kahuna = new ScriptedKahuna(node.Kahuna);
        clock = new HybridLogicalClock(() => Wall() + Volatile.Read(ref elapsed));
        manager = NewManager(node.Raft.Configuration.MaxClockOffset);
        store = new KvTableStore(node.Kahuna, CamusDBOptions.Default, "clocklimit", "t");
    }

    [TearDown]
    public async Task StopAsync()
    {
        ServerDiagnostics.Enabled = false;
        await manager.RollbackAllActiveAsync();
        manager.Dispose();
        clock.Dispose();
        await node.DisposeAsync();
    }

    private KvTransactionsManager NewManager(TimeSpan limit) => new(
        kahuna,
        CamusDBOptions.Default with { TransactionFinalizeRetryBudgetMs = 0 },
        new NodeClock(clock, LocalNode, limit));

    private static long Wall() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    /// <summary>How far the manager's clock leads its real time, in milliseconds.</summary>
    private long Lead()
    {
        clock.SendOrLocalEvent(LocalNode);
        return clock.LeadMs;
    }

    /// <summary>Moves the clock of the Kahuna node, which mints the commit timestamps, ahead of real time.</summary>
    private void MoveCoordinatorAhead(long milliseconds) =>
        node.Raft.HybridLogicalClock.ReceiveEvent(node.Raft.GetLocalNodeId(), new HLCTimestamp(2, Wall() + milliseconds, 0));

    private static HLCTimestamp Ahead(long milliseconds) => new(2, Wall() + milliseconds, 0);

    private static readonly ObjectIdValue Row = new(1, 0, 0);

    /// <summary>Begins a transaction and writes one row, then puts the coordinator ahead.</summary>
    private async Task<KvTransaction> WriteThenMoveCoordinatorAheadAsync(long milliseconds)
    {
        KvTransaction tx = await manager.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await store.InsertRow(tx, Row, new byte[] { 1, 2, 3 });
        MoveCoordinatorAhead(milliseconds);
        return tx;
    }

    private async Task AssertCommittedPastTheLimitAsync(KvTransaction tx, HLCTimestamp token)
    {
        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Committed));
        Assert.That(tx.CommitTimestamp.L - Wall(), Is.GreaterThan(FarAheadMs - 20_000), "sanity: the commit is past the limit");
        Assert.That(token, Is.EqualTo(tx.CommitTimestamp), "the token is the commit itself, so a read at the token sees it");
        Assert.That(Lead(), Is.LessThan(1_000), "the commit timestamp must not move the clock of this node");

        ReadOnlyMemory<byte>? seen = await store.GetRow(KvTransaction.CreateSnapshotReadOnly(token), Row);
        Assert.That(seen?.ToArray(), Is.EqualTo(new byte[] { 1, 2, 3 }), "a read at the token sees the commit");

        CamusDBException refusal = Assert.Throws<CamusDBException>(() => manager.BeginReadOnly(token))!;
        Assert.That(refusal.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), refusal.Message);
    }

    /// <summary>
    /// The commit is durable, so the client gets success whatever its timestamp is. The clock of this node keeps
    /// its value.
    /// </summary>
    [Test]
    public async Task ACommitPastTheLimit_IsCommitted_AndDoesNotMoveTheClock()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);

        HLCTimestamp token = await manager.CommitAsync(tx);

        await AssertCommittedPastTheLimitAsync(tx, token);
    }

    /// <summary>A lead within the limit is a normal clock difference: the token and each later snapshot are above the commit.</summary>
    [Test]
    public async Task ACommitWithinTheLimit_MovesTheClockPastIt()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(10_000);

        HLCTimestamp token = await manager.CommitAsync(tx);

        Assert.That(tx.CommitTimestamp.L - Wall(), Is.GreaterThan(5_000), "sanity: the commit is ahead of this node");
        Assert.That(token > tx.CommitTimestamp, Is.True, $"the token {token} must be later than the commit {tx.CommitTimestamp}");

        KvTransaction read = manager.BeginReadOnly();
        Assert.That(read.ReadTimestamp > tx.CommitTimestamp, Is.True);
        Assert.That((await store.GetRow(read, Row))?.ToArray(), Is.EqualTo(new byte[] { 1, 2, 3 }), "a read with no token sees the commit");
    }

    /// <summary>A commit that the node finished itself, after the client got an answer with no outcome.</summary>
    [Test]
    public async Task ACommitThatTheNodeFinished_PastTheLimit_DoesNotMoveTheClock()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);
        kahuna.CommitAnswer = request => request == 1 ? NoOutcome : null;

        AssertCode(CamusDBErrorCodes.TransactionFinalizeUnresolved, () => manager.CommitAsync(tx));
        await EventuallyCommittedAsync(tx);

        await AssertCommittedPastTheLimitAsync(tx, await manager.CommitAsync(tx));
        Assert.That(kahuna.CommitRequests, Is.EqualTo(2), "the node committed, and the client's second COMMIT read its outcome");
    }

    /// <summary>
    /// A rollback that the node finished itself and that met a commit which had landed: the transaction ends as
    /// committed, and the token of its commit comes from a third place in the code.
    /// </summary>
    [Test]
    public async Task ARollbackOfTheNode_ThatMeetsACommitPastTheLimit_DoesNotMoveTheClock()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);
        kahuna.LoseAnswerOfFirstCommit = true;
        kahuna.RollbackAnswer = request => request == 1 ? KeyValueResponseType.MustRetry : null;

        AssertCode(CamusDBErrorCodes.TransactionFinalizeUnresolved, () => manager.CommitAsync(tx));
        AssertCode(CamusDBErrorCodes.TransactionFinalizeUnresolved, () => manager.RollbackAsync(tx));
        await EventuallyCommittedAsync(tx);
        Assert.That(kahuna.RollbackRequests, Is.EqualTo(2), "sanity: the node asked for a rollback");

        await AssertCommittedPastTheLimitAsync(tx, await manager.CommitAsync(tx));
    }

    /// <summary>A COMMIT sent again after the rows committed, which completes the publish of the schema changes.</summary>
    [Test]
    public async Task ARepeatedCommitThatCompletesAPublish_PastTheLimit_DoesNotMoveTheClock()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);
        tx.SchemaChanges = new UnconfirmedPublish();

        AssertCode(CamusDBErrorCodes.TransactionFinalizeUnresolved, () => manager.CommitAsync(tx));
        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Committed), "sanity: the rows are committed");

        await AssertCommittedPastTheLimitAsync(tx, await manager.CommitAsync(tx));
        Assert.That(kahuna.CommitRequests, Is.EqualTo(1), "the second COMMIT completes the publish only");
    }

    private static readonly string[] SnapshotKinds =
        ["autocommit", "statement", "serializable read-only", "set transaction", "set transaction, deferred", "refresh", "engine"];

    /// <summary>Takes a snapshot in each way the manager can, and returns its timestamp.</summary>
    private async Task<HLCTimestamp> TakeSnapshotAsync(string kind)
    {
        switch (kind)
        {
            case "autocommit":
                return manager.BeginReadOnly().ReadTimestamp;

            case "serializable read-only":
                return (await manager.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly)).ReadTimestamp;

            case "engine":
                return manager.MintSnapshot();

            case "refresh":
                return manager.RefreshStatementLocalSnapshot(
                    KvTransaction.CreateSnapshotReadOnly(new HLCTimestamp(LocalNode, Wall(), 0)).WithStatementLocalSnapshot());
        }

        KvTransaction tx = await manager.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, deferStart: kind == "set transaction, deferred");

        try
        {
            if (kind == "statement")
            {
                Assert.That(manager.TryMintStatementTimestamp(tx, out HLCTimestamp timestamp), Is.True);
                return timestamp;
            }

            tx.ApplyIsolationLevel(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly, () => manager.MintReadSnapshot(tx));
            return tx.ReadTimestamp;
        }
        catch when (kind != "statement")
        {
            Assert.That(tx.IsolationLevel, Is.EqualTo(CamusIsolationLevel.ReadCommitted), "a refused SET TRANSACTION changes nothing");
            Assert.That(tx.ReadTimestamp.IsNull(), Is.True);
            throw;
        }
        finally
        {
            await manager.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// A schema publish or a fork past the limit stays the lowest snapshot. No snapshot below it is given out, the
    /// clock does not move, and the refusal ends when real time is within the limit.
    /// </summary>
    [TestCaseSource(nameof(SnapshotKinds))]
    public async Task ASnapshotFloorPastTheLimit_RefusesEachSnapshot_UntilRealTimeIsWithinTheLimit(string kind)
    {
        HLCTimestamp floor = Ahead(FarAheadMs);
        manager.RaiseSnapshotFloor(floor, ServerDiagnostics.Tags.ClockSource.SchemaPublish);

        Assert.That(manager.SnapshotFloor, Is.EqualTo(floor));
        Assert.That(manager.HasUnreachedSnapshotFloor, Is.True);

        AssertCode(CamusDBErrorCodes.TransactionMustRetry, () => TakeSnapshotAsync(kind));
        Assert.That(Lead(), Is.LessThan(1_000), "a refused snapshot must not move the clock");
        Assert.That(manager.HasUnfinishedTransactions, Is.False, "a refused begin must leave no transaction");

        Volatile.Write(ref elapsed, FarAheadMs - 10_000);

        HLCTimestamp snapshot = await TakeSnapshotAsync(kind);
        Assert.That(snapshot > floor, Is.True, $"the snapshot {snapshot} must be later than the floor {floor}");
        Assert.That(manager.HasUnreachedSnapshotFloor, Is.False);
    }

    /// <summary>The refusal of a Serializable read-only begin comes before its Kahuna session, which nothing would end.</summary>
    [Test]
    public void ARefusedSerializableReadOnlyBegin_StartsNoSession()
    {
        manager.RaiseSnapshotFloor(Ahead(FarAheadMs), ServerDiagnostics.Tags.ClockSource.SchemaPublish);

        AssertCode(
            CamusDBErrorCodes.TransactionMustRetry,
            () => manager.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly));

        Assert.That(kahuna.StartRequests, Is.Zero);
    }

    /// <summary>A write reads the latest values and needs no snapshot, so it goes on.</summary>
    [Test]
    public async Task ASnapshotFloorPastTheLimit_DoesNotRefuseAWrite()
    {
        manager.RaiseSnapshotFloor(Ahead(FarAheadMs), ServerDiagnostics.Tags.ClockSource.SchemaPublish);

        KvTransaction tx = await manager.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await store.InsertRow(tx, Row, new byte[] { 1, 2, 3 });
        await manager.CommitAsync(tx);

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Committed));
    }

    [Test]
    public void ASnapshotFloorWithinTheLimit_MovesTheClock_AndALowerOneChangesNothing()
    {
        HLCTimestamp floor = Ahead(10_000);
        manager.RaiseSnapshotFloor(floor, ServerDiagnostics.Tags.ClockSource.SchemaPublish);

        Assert.That(manager.BeginReadOnly().ReadTimestamp > floor, Is.True);
        Assert.That(manager.HasUnreachedSnapshotFloor, Is.False);

        manager.RaiseSnapshotFloor(Ahead(2_000), ServerDiagnostics.Tags.ClockSource.SchemaPublish);
        Assert.That(manager.SnapshotFloor, Is.EqualTo(floor));
    }

    /// <summary>
    /// A branch keeps its fork timestamp for its whole life, so a fork from a node with a fast clock is refused
    /// before the creation writes anything.
    /// </summary>
    [Test]
    public async Task AForkTimestampPastTheLimit_IsRefused()
    {
        KvTransaction near = await manager.BeginAsync();
        Assert.DoesNotThrow(() => manager.EnsureForkTimestampIsUsable(near.TransactionId));

        MoveCoordinatorAhead(FarAheadMs);
        KvTransaction far = await manager.BeginAsync();

        AssertCode(CamusDBErrorCodes.TransactionMustRetry, () =>
        {
            manager.EnsureForkTimestampIsUsable(far.TransactionId);
            return Task.CompletedTask;
        });
        Assert.That(Lead(), Is.LessThan(1_000));
    }

    /// <summary>With the limit off, all clocks follow the fastest node, as before the limit.</summary>
    [Test]
    public async Task ALimitOfZero_FollowsTheFastestNode()
    {
        manager.Dispose();
        manager = NewManager(TimeSpan.Zero);

        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);
        HLCTimestamp token = await manager.CommitAsync(tx);

        Assert.That(token > tx.CommitTimestamp, Is.True);
        Assert.That(Lead(), Is.GreaterThan(FarAheadMs - 20_000));
    }

    /// <summary>Each refused merge is counted once, under what carried the timestamp.</summary>
    [Test]
    public async Task EachRefusal_IsCountedBySource()
    {
        KvTransaction tx = await WriteThenMoveCoordinatorAheadAsync(FarAheadMs);

        List<string> sources = [];
        using MeterListener listener = new();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == ServerDiagnostics.MeterName && instrument.Name == "camus.clock.refusals")
                l.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            Assert.That(value, Is.EqualTo(1));
            lock (sources)
                sources.Add((string)tags[0].Value!);
        });
        listener.Start();
        ServerDiagnostics.Enabled = true;

        await manager.CommitAsync(tx);
        manager.RaiseSnapshotFloor(Ahead(FarAheadMs), ServerDiagnostics.Tags.ClockSource.ForkTimestamp);
        manager.RaiseSnapshotFloor(Ahead(FarAheadMs + 5_000), ServerDiagnostics.Tags.ClockSource.SchemaPublish);
        AssertCode(CamusDBErrorCodes.TransactionMustRetry, () => TakeSnapshotAsync("autocommit"));

        lock (sources)
            Assert.That(sources, Is.EqualTo(new[] { "commit_answer", "fork_timestamp", "schema_publish", "snapshot_floor" }));
    }

    private static void AssertCode(string code, Func<Task> action)
    {
        CamusDBException refusal = Assert.ThrowsAsync<CamusDBException>(() => action())!;
        Assert.That(refusal.Code, Is.EqualTo(code), refusal.Message);
    }

    private static async Task EventuallyCommittedAsync(KvTransaction tx)
    {
        Stopwatch timer = Stopwatch.StartNew();
        while (tx.Status != KvTransactionStatus.Committed && timer.Elapsed < EndsWithin)
            await Task.Delay(25);

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Committed), $"after {timer.ElapsedMilliseconds} ms");
    }

    private static readonly TransactionCommitAnswer NoOutcome =
        new(KeyValueResponseType.MustRetry, null, CommitRefusalClass.Unresolved, "The forwarded commit was not answered");

    /// <summary>Test-only: a real node whose first finalize answers can be lost, and that counts the requests.</summary>
    private sealed class ScriptedKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        internal Func<int, TransactionCommitAnswer?>? CommitAnswer;

        internal Func<int, KeyValueResponseType?>? RollbackAnswer;

        /// <summary>The first commit request takes effect, and its answer does not come back.</summary>
        internal bool LoseAnswerOfFirstCommit;

        internal int StartRequests;

        internal int CommitRequests;

        internal int RollbackRequests;

        public override Task<(KeyValueResponseType, TransactionHandle)> LocateAndStartTransaction(KeyValueTransactionOptions options, CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref StartRequests);
            return base.LocateAndStartTransaction(options, cancellationToken);
        }

        public override async Task<TransactionCommitAnswer> LocateAndCommitTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            int request = Interlocked.Increment(ref CommitRequests);

            if (CommitAnswer?.Invoke(request) is { } scripted)
                return scripted;

            TransactionCommitAnswer answer = await base.LocateAndCommitTransaction(handle, cancellationToken);
            return LoseAnswerOfFirstCommit && request == 1 ? NoOutcome : answer;
        }

        public override async Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken)
        {
            int request = Interlocked.Increment(ref RollbackRequests);
            return RollbackAnswer?.Invoke(request) ?? await base.LocateAndRollbackTransaction(handle, cancellationToken);
        }
    }

    /// <summary>Test-only: schema changes whose first publish is not confirmed, so the client must send COMMIT again.</summary>
    private sealed class UnconfirmedPublish : ITransactionSchemaChanges
    {
        public bool HasChanges => true;

        public bool HoldsDdlLock => false;

        public bool IsCommitPrepared => true;

        public bool PublicationOutstanding { get; private set; }

        public bool TryValidateSchemaPins(KvTransaction tx, out string? refusal)
        {
            refusal = null;
            return true;
        }

        public Task PrepareCommitAsync(KvTransaction tx, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task OnCommitOutcomeAsync(KvTransaction tx, SchemaChangesCommitOutcome outcome)
        {
            Assert.That(outcome, Is.EqualTo(SchemaChangesCommitOutcome.Committed));
            PublicationOutstanding = true;
            throw new CamusDBException(CamusDBErrorCodes.TransactionFinalizeUnresolved, "the publish is not confirmed");
        }

        public Task ResumePublicationAsync(KvTransaction tx, CancellationToken cancellationToken)
        {
            PublicationOutstanding = false;
            return Task.CompletedTask;
        }

        public Task DiscardAsync(KvTransaction tx) => Task.CompletedTask;

        public Task ReleaseAsync(KvTransaction tx) => Task.CompletedTask;
    }
}
