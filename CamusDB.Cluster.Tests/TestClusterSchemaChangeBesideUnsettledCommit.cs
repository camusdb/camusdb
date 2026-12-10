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
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Schema changes in a three-node cluster while one node holds a commit that has no outcome: it passed
/// its commit gate and never reported committed or aborted. That is the state a transaction is left in
/// when its coordinator dies during the commit and its client does not ask again, and it lasts until the
/// session of the transaction can no longer be alive.
///
/// <para>The commit holds back the schema changes that must read the table it wrote, and nothing else.
/// A transaction's schema change on that table is refused and its change set is aborted, so the table
/// stays open to every statement; schema changes of other tables run; and the refused change runs once
/// the commit has an outcome.</para>
///
/// <para>The commit is put in that state by passing its gate without sending the request, on a node
/// that neither leads the schema log nor runs the schema change.</para>
///
/// <para>Two more rules follow from the same state. A transaction whose schema changes touch no table
/// of the commit (a view, a sequence, a table it creates) commits without waiting. And once the commit
/// was left by its client, with no attempt running, a change that needs its table is refused at once:
/// the refused transaction held the DDL lock for the whole acknowledgement timeout before, and every
/// schema change of the database waited behind it.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterSchemaChangeBesideUnsettledCommit
{
    /// <summary>The acknowledgement timeout of the cluster here, short so that a refused change is refused soon.</summary>
    private static readonly TimeSpan AckTimeout = TimeSpan.FromSeconds(3);

    /// <summary>The longest time a change set may stay pending after its commit was refused.</summary>
    private static readonly TimeSpan EndsWithin = TimeSpan.FromSeconds(30);

    /// <summary>The longest time one statement may take. It turns a hang into a failure.</summary>
    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static readonly string[] Seed =
    [
        "CREATE TABLE busy (id int64 PRIMARY KEY, v int64)",
        "CREATE INDEX busy_v ON busy (v)",
        "INSERT INTO busy (id, v) VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE calm (id int64 PRIMARY KEY, v int64)",
        "INSERT INTO calm (id, v) VALUES (1, 1), (2, 2)",
    ];

    private sealed record Scenario(
        InProcessSchemaCluster Cluster,
        string Db,
        InProcessSchemaCluster.Node Leader,
        InProcessSchemaCluster.Node Driver,
        InProcessSchemaCluster.Node Holder);

    private static Task<InProcessSchemaCluster> StartClusterAsync() => StartClusterAsync(AckTimeout);

    private static async Task<InProcessSchemaCluster> StartClusterAsync(TimeSpan ackTimeout, int resolveAfterMs = 1_000)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with
            {
                TransactionalDdlEnabled = true,
                TransactionalDdlResolveAfterMs = resolveAfterMs,
                CoordinatorJobSweepIntervalMs = 2_000,
            });

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckWaitTimeout = ackTimeout;

        return cluster;
    }

    private static async Task<Scenario> PrepareAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in Seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        InProcessSchemaCluster.Node[] followers = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];

        return new Scenario(cluster, db, leader, Driver: followers[0], Holder: followers[1]);
    }

    /// <summary>
    /// Writes a row of <c>busy</c> on <paramref name="holder"/> and takes the transaction through its commit
    /// gate without sending the commit request: a commit in flight with no outcome.
    /// </summary>
    private static async Task<KvTransaction> HoldCommitWithoutOutcomeAsync(InProcessSchemaCluster.Node holder, string db)
    {
        KvTransaction tx = await holder.Database!.Transactions.BeginAsync();
        await Write(holder, tx, db, "INSERT INTO busy (id, v) VALUES (60, 60)");

        Assert.IsTrue(tx.TryEnterCommit(out _), "the commit must pass its gate before the schema change");
        Assert.IsTrue(tx.IsCommitInFlight);

        return tx;
    }

    /// <summary>
    /// As <see cref="HoldCommitWithoutOutcomeAsync"/>, and then the attempt returns to its client with no
    /// outcome and the client does not ask again: what a commit is after <c>CADB0509</c> when its client
    /// moves on. Returns once the node counts the commit as left.
    /// </summary>
    private static async Task<KvTransaction> LeaveCommitWithoutOutcomeAsync(InProcessSchemaCluster.Node holder, string db)
    {
        KvTransaction tx = await HoldCommitWithoutOutcomeAsync(holder, db);

        tx.NoteFinalizeAttemptEnded();
        await Task.Delay(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs + 200);

        Assert.IsTrue(tx.IsCommitLeftWithoutOutcome(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs));

        return tx;
    }

    /// <summary>Runs the statements and a COMMIT in one transaction on <paramref name="node"/>, and returns how long the COMMIT took.</summary>
    private static async Task<TimeSpan> CommitInATransactionAsync(InProcessSchemaCluster.Node node, string db, params (string Sql, bool Ddl)[] statements)
    {
        KvTransaction tx = await BeginSessionAsync(node);
        try
        {
            foreach ((string sql, bool ddl) in statements)
            {
                if (ddl)
                    await Ddl(node, tx, db, sql).WaitAsync(StatementLimit);
                else
                    await Write(node, tx, db, sql).WaitAsync(StatementLimit);
            }

            Stopwatch commit = Stopwatch.StartNew();
            await node.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
            return commit.Elapsed;
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static Task<List<Dictionary<string, ColumnValue>>> ReadAsync(InProcessSchemaCluster.Node node, string db, string sql) =>
        QueryAsync(node, db, sql, CamusIsolationLevel.ReadCommitted).WaitAsync(StatementLimit);

    private static async Task EventuallyAsync(TimeSpan within, Func<string?> describeUnfinished)
    {
        Stopwatch timer = Stopwatch.StartNew();
        string? unfinished;

        while ((unfinished = describeUnfinished()) is not null && timer.Elapsed < within)
            await Task.Delay(100);

        Assert.IsNull(unfinished, $"after {timer.ElapsedMilliseconds} ms: {unfinished}");
    }

    private static string? DescribePending(InProcessSchemaCluster cluster)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            if (node.Database!.Schema.PendingChangeSet is { } pending)
                return $"node {node.Index} still has change set {pending.ChangeSetId} pending";
        }

        return null;
    }

    /// <summary>Names a node whose schema still has index <paramref name="index"/> of <c>busy</c>, or null when none has.</summary>
    private static string? DescribeIndexLeft(InProcessSchemaCluster cluster, string index)
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            if (node.Database!.Schema.Tables["busy"].Indexes?.Exists(ix => ix.Name == index) == true)
                return $"node {node.Index} still has index {index}";
        }

        return null;
    }

    private const string StageNotNull = "ALTER TABLE busy ALTER COLUMN v SET NOT NULL";

    private const string StageCheck = "ALTER TABLE busy ADD CONSTRAINT busy_ck CHECK (v < 1000)";

    /// <summary>
    /// Stages <paramref name="constraintSql"/> on <c>busy</c> in a transaction on <paramref name="node"/>,
    /// writes row <paramref name="calmId"/> of <c>calm</c>, and commits: the shape of a migration that adds
    /// a constraint to a table that others write.
    /// </summary>
    private static async Task StageConstraintInATransactionAsync(InProcessSchemaCluster.Node node, string db, string constraintSql, int calmId)
    {
        KvTransaction tx = await BeginSessionAsync(node);
        try
        {
            await Ddl(node, tx, db, constraintSql).WaitAsync(StatementLimit);
            await Write(node, tx, db, $"INSERT INTO calm (id, v) VALUES ({calmId}, {calmId})").WaitAsync(StatementLimit);
            await node.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs <c>DROP INDEX busy_v</c> and a write in one transaction on <paramref name="node"/>.</summary>
    private static async Task DropIndexInATransactionAsync(InProcessSchemaCluster.Node node, string db)
    {
        KvTransaction tx = await BeginSessionAsync(node);
        try
        {
            await Ddl(node, tx, db, "DROP INDEX busy_v ON busy");
            await Write(node, tx, db, "INSERT INTO calm (id, v) VALUES (500, 500)");
            await node.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// A transaction drops an index of a table on which another node holds a commit with no outcome. Its
    /// COMMIT is refused with a retryable code, because the rows of that commit could land after its own.
    /// The change set must then be aborted on every node: every statement on the table runs, an autocommit
    /// schema change and a transaction's schema change on another table run, on the leader and on the node
    /// that holds the commit. When the commit has an outcome, the same transaction commits.
    /// </summary>
    [Test]
    public async Task ChangeSetOnTheTable_IsAborted_AndTheTableAndOtherSchemaChangesGoOn()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await HoldCommitWithoutOutcomeAsync(scenario.Holder, db);

        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await DropIndexInATransactionAsync(scenario.Driver, db))!;
        Assert.IsTrue(
            refused.Code is CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.TransactionConflict,
            $"the refusal must tell the client to run the transaction again: {refused.Code} {refused.Message}");

        // The abort is proposed from the pending version, which every node applied. Before the applied
        // version was reported apart from the fence, the node that holds the commit never acknowledged
        // that version, so the abort could not be proposed and the change set stayed pending.
        await EventuallyAsync(EndsWithin, () => DescribePending(cluster));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(3, (await ReadAsync(node, db, "SELECT * FROM busy")).Count, $"node {node.Index} reads the table");
            Assert.AreEqual(1, (await ReadAsync(node, db, "SELECT id FROM busy@{FORCE_INDEX=busy_v} WHERE v = 2")).Count, $"node {node.Index} keeps the index");
            Assert.AreEqual(2, (await ReadAsync(node, db, "SELECT * FROM calm")).Count, $"node {node.Index}: the refused transaction left no row");
        }

        await AutocommitAsync(scenario.Driver, db, "INSERT INTO busy (id, v) VALUES (70, 70)", ddl: false).WaitAsync(StatementLimit);

        // Schema changes that do not read the table, proposed through the leader and from the holder.
        await AutocommitAsync(scenario.Leader, db, "CREATE TABLE made_on_leader (id int64 PRIMARY KEY)", ddl: true).WaitAsync(StatementLimit);
        await AutocommitAsync(scenario.Holder, db, "CREATE TABLE made_on_holder (id int64 PRIMARY KEY)", ddl: true).WaitAsync(StatementLimit);
        await AutocommitAsync(scenario.Leader, db, "CREATE INDEX calm_v ON calm (v)", ddl: true).WaitAsync(StatementLimit);

        KvTransaction elsewhere = await BeginSessionAsync(scenario.Driver);
        try
        {
            await Ddl(scenario.Driver, elsewhere, db, "ALTER TABLE calm ADD COLUMN w int64");
            await Write(scenario.Driver, elsewhere, db, "INSERT INTO calm (id, v, w) VALUES (9, 9, 9)");
            await scenario.Driver.Database!.Transactions.CommitAsync(elsewhere).WaitAsync(StatementLimit);
        }
        finally
        {
            await scenario.Driver.Database!.Transactions.RollbackIfNotCompletedAsync(elsewhere);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(9, (await ReadAsync(node, db, "SELECT w FROM calm WHERE id = 9"))[0]["w"].LongValue, $"node {node.Index}");

        // The commit gets its outcome: its client asks again.
        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await RetryAsync("the drop of the index in a transaction", () => DropIndexInATransactionAsync(scenario.Driver, db));

        await EventuallyAsync(EndsWithin, () => DescribePending(cluster));
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsFalse(
                node.Database!.Schema.Tables["busy"].Indexes?.Exists(index => index.Name == "busy_v") == true,
                $"node {node.Index}: the index is dropped");

            CollectionAssert.AreEquivalent(
                new long[] { 1, 2, 3, 60, 70 },
                (await ReadAsync(node, db, "SELECT id FROM busy")).Select(row => row["id"].LongValue).ToArray(),
                $"node {node.Index}: the row of the held commit is there");
        }
    }

    /// <summary>
    /// An index build outside a transaction on the table of the held commit cannot read the table, so it
    /// fails. Every other schema change still runs, from the leader and from the node that holds the
    /// commit, and the build runs once the commit has an outcome.
    /// </summary>
    [Test]
    public async Task IndexBuildOnTheTable_Fails_AndOtherSchemaChangesGoOn()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await HoldCommitWithoutOutcomeAsync(scenario.Holder, db);

        Assert.CatchAsync<CamusDBException>(async () =>
            await AutocommitAsync(scenario.Leader, db, "CREATE INDEX busy_late ON busy (v)", ddl: true).WaitAsync(StatementLimit));

        // Before the applied version was reported apart from the fence, each of these was refused with
        // "Timed out waiting for live schema apply acknowledgements before proposing schema change".
        await RetryAsync("a table made on the leader", () => AutocommitAsync(scenario.Leader, db, "CREATE TABLE made_on_leader (id int64 PRIMARY KEY)", ddl: true));
        await RetryAsync("a table made on the holder", () => AutocommitAsync(scenario.Holder, db, "CREATE TABLE made_on_holder (id int64 PRIMARY KEY)", ddl: true));
        await RetryAsync("an index of another table", () => AutocommitAsync(scenario.Driver, db, "CREATE INDEX calm_v ON calm (v)", ddl: true));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(3, (await ReadAsync(node, db, "SELECT * FROM busy")).Count, $"node {node.Index} reads the table");

        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await RetryAsync("the index build after the commit ended", () => AutocommitAsync(scenario.Leader, db, "CREATE INDEX busy_late ON busy (v)", ddl: true));
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await ReadAsync(node, db, "SELECT id FROM busy@{FORCE_INDEX=busy_late} WHERE v = 60")).Count, $"node {node.Index}: the row of the held commit is in the index");
    }

    /// <summary>
    /// A node holds a commit with no outcome on <c>busy</c>, and a refused change of <c>busy</c> left that
    /// node with a fence on the table that still waits. Beside it, a transaction that drops a view, one
    /// that creates a sequence, and one that creates, fills, indexes and alters a table of its own each
    /// commit, and none waits at the acknowledgement gate. Their change sets change no live table, so no
    /// commit of another transaction wrote anything they change. They used to be refused after the whole
    /// timeout, with the DDL lock held, naming the node that holds the commit.
    /// </summary>
    [Test]
    public async Task ChangeSetsThatChangeNoLiveTable_CommitWithoutWaiting_BesideACommitWithNoOutcome()
    {
        TimeSpan ackTimeout = TimeSpan.FromSeconds(20);
        TimeSpan withoutWaiting = TimeSpan.FromSeconds(8);

        await using InProcessSchemaCluster cluster = await StartClusterAsync(ackTimeout);
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        await AutocommitAsync(scenario.Leader, db, "CREATE VIEW seven AS SELECT 7 AS x", ddl: true).WaitAsync(StatementLimit);
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        KvTransaction held = await LeaveCommitWithoutOutcomeAsync(scenario.Holder, db);

        // The change of the table stamps it on every node, and the holder then reports a fence on it.
        Assert.CatchAsync<CamusDBException>(async () => await DropIndexInATransactionAsync(scenario.Driver, db));
        await EventuallyAsync(EndsWithin, () => DescribePending(cluster));

        Assert.IsTrue(
            scenario.Holder.Database!.UnsettledWriteFences.Count > 0,
            "the node that holds the commit must report a fence that waits, or the commits below prove nothing");

        foreach (InProcessSchemaCluster.Node node in new[] { scenario.Driver, scenario.Holder, scenario.Leader })
        {
            int n = node.Index;

            TimeSpan view = await CommitInATransactionAsync(node, db,
                ("DROP VIEW IF EXISTS seven", true),
                ($"CREATE VIEW seven AS SELECT {70 + n} AS x", true));

            TimeSpan sequence = await CommitInATransactionAsync(node, db, ($"CREATE SEQUENCE counted_{n}", true));

            TimeSpan table = await CommitInATransactionAsync(node, db,
                ($"CREATE TABLE fresh_{n} (id int64 PRIMARY KEY, v int64)", true),
                ($"INSERT INTO fresh_{n} (id, v) VALUES (1, 10), (2, 20), (3, 30)", false),
                ($"CREATE INDEX fresh_{n}_v ON fresh_{n} (v)", true),
                ($"ALTER TABLE fresh_{n} ADD COLUMN w int64", true),
                ($"ALTER TABLE fresh_{n} ADD CONSTRAINT fresh_{n}_ck CHECK (v < 1000)", true));

            Assert.Less(view, withoutWaiting, $"node {n}: the view change waited at the gate");
            Assert.Less(sequence, withoutWaiting, $"node {n}: the new sequence waited at the gate");
            Assert.Less(table, withoutWaiting, $"node {n}: the new table waited at the gate");
        }

        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        Assert.IsTrue(held.IsCommitInFlight, "the commit must have had no outcome all along");
        Assert.IsTrue(scenario.Holder.Database!.UnsettledWriteFences.Count > 0, "and its fence must have waited all along");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.AreEqual(70L + scenario.Leader.Index, (await ReadAsync(node, db, "SELECT x FROM seven"))[0]["x"].LongValue, $"node {node.Index} reads the last view");

            foreach (InProcessSchemaCluster.Node maker in cluster.Nodes)
            {
                Assert.AreEqual(
                    1, (await ReadAsync(node, db, $"SELECT id FROM fresh_{maker.Index}@{{FORCE_INDEX=fresh_{maker.Index}_v}} WHERE v = 20")).Count,
                    $"node {node.Index} reads the table made on node {maker.Index} through its index");

                Assert.IsTrue(node.Database!.Schema.Sequences.ContainsKey($"counted_{maker.Index}"), $"node {node.Index} has the sequence made on node {maker.Index}");
            }
        }

        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);
    }

    /// <summary>
    /// A commit on <c>busy</c> was left by its client without an outcome. A transaction that drops an
    /// index of <c>busy</c> must still be refused, and now it is refused at once and names the reason: the
    /// gate cannot pass before that client asks again, so waiting out the timeout only held the DDL lock.
    /// Right after the refusal another transaction changes the schema, so the lock is free; an index
    /// build on the table fails soon as well; and once the commit has its outcome the drop commits.
    /// </summary>
    [Test]
    public async Task ChangeOfTheTableOfACommitLeftByItsClient_IsRefusedAtOnce_AndTheDdlLockIsFree()
    {
        TimeSpan ackTimeout = TimeSpan.FromSeconds(40);
        TimeSpan atOnce = TimeSpan.FromSeconds(15);

        await using InProcessSchemaCluster cluster = await StartClusterAsync(ackTimeout);
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await LeaveCommitWithoutOutcomeAsync(scenario.Holder, db);

        Stopwatch refusal = Stopwatch.StartNew();
        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await DropIndexInATransactionAsync(scenario.Driver, db))!;
        refusal.Stop();

        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused.Code, refused.Message);
        StringAssert.Contains("left without an outcome", refused.Message);
        Assert.Less(refusal.Elapsed, atOnce, $"the refusal waited: {refused.Message}");

        Assert.IsTrue(
            scenario.Holder.Database!.UnsettledWriteFences.Any(fence => fence.Stalled),
            "the node that holds the commit reports its fence as stalled");

        // The refused transaction no longer holds the DDL lock, and its change set ends without a wait.
        TimeSpan elsewhere = await CommitInATransactionAsync(scenario.Driver, db,
            ("ALTER TABLE calm ADD COLUMN w int64", true),
            ("INSERT INTO calm (id, v, w) VALUES (9, 9, 9)", false));

        Assert.Less(refusal.Elapsed + elsewhere, atOnce, "a schema change of another table waited behind the refused one");

        // The same for a change outside a transaction that must read the table. It takes its index back,
        // so the refusal tells the client to run it again.
        Stopwatch build = Stopwatch.StartNew();
        CamusDBException buildRefused = Assert.CatchAsync<CamusDBException>(async () =>
            await AutocommitAsync(scenario.Leader, db, "CREATE INDEX busy_late ON busy (v)", ddl: true).WaitAsync(StatementLimit))!;
        Assert.Less(build.Elapsed, atOnce, "the index build waited for a commit that its client left");
        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, buildRefused.Code, buildRefused.Message);
        StringAssert.Contains("left without an outcome", buildRefused.Message);
        await EventuallyAsync(EndsWithin, () => DescribeIndexLeft(cluster, "busy_late"));

        // A second attempt meets the fence of the first, which is stalled already.
        Stopwatch again = Stopwatch.StartNew();
        Assert.CatchAsync<CamusDBException>(async () => await DropIndexInATransactionAsync(scenario.Driver, db));
        Assert.Less(again.Elapsed, atOnce);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await ReadAsync(node, db, "SELECT id FROM busy@{FORCE_INDEX=busy_v} WHERE v = 2")).Count, $"node {node.Index} keeps the index");

        // The client asks again, and the commit gets its outcome.
        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await RetryAsync("the drop of the index in a transaction", () => DropIndexInATransactionAsync(scenario.Driver, db));

        await EventuallyAsync(EndsWithin, () => DescribePending(cluster));
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.IsFalse(
                node.Database!.Schema.Tables["busy"].Indexes?.Exists(index => index.Name == "busy_v") == true,
                $"node {node.Index}: the index is dropped");

        }

        await EventuallyAsync(EndsWithin, () =>
            cluster.Nodes.FirstOrDefault(node => node.Database!.UnsettledWriteFences.Count > 0) is { } waits
                ? $"node {waits.Index} still reports a fence that waits"
                : null);
    }

    /// <summary>
    /// A transaction on a node that does not lead the schema log changes the table of a commit that its
    /// client left. The leader refuses the COMMIT at once, and the refusal reaches the node before the
    /// pending entry of the change set does. The node must still abort its change set itself. It used to
    /// read its own schema, find nothing pending, and skip the abort: the change set stayed pending, with
    /// the table closed to every statement, until the resolver ended it.
    /// </summary>
    [Test]
    public async Task ChangeSetRefusedBeforeItsNodeAppliedIt_IsAbortedByItsOwner()
    {
        // The resolver would hide a change set that its owner left pending.
        await using InProcessSchemaCluster cluster = await StartClusterAsync(TimeSpan.FromSeconds(40), resolveAfterMs: 120_000);
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await LeaveCommitWithoutOutcomeAsync(scenario.Holder, db);

        long before = scenario.Leader.Database!.Schema.SchemaVersion;

        KvTransaction tx = await BeginSessionAsync(scenario.Driver);
        try
        {
            await Ddl(scenario.Driver, tx, db, "DROP INDEX busy_v ON busy");

            // From here the node receives no schema entry, so the refusal of the leader arrives first.
            cluster.PauseDelivery(scenario.Driver.Index);

            Task commit = scenario.Driver.Database!.Transactions.CommitAsync(tx);

            await EventuallyAsync(TimeSpan.FromSeconds(20), () =>
                scenario.Leader.Database!.Schema.SchemaVersion > before ? null : "the leader has not applied the pending entry");

            Assert.IsNull(scenario.Driver.Database!.Schema.PendingChangeSet, "the node of the transaction must not have applied the pending entry yet");

            await Task.Delay(500);
            cluster.ResumeDelivery(scenario.Driver.Index);

            CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await commit.WaitAsync(StatementLimit))!;
            StringAssert.Contains("left without an outcome", refused.Message);
        }
        finally
        {
            cluster.ResumeDelivery(scenario.Driver.Index);
            await scenario.Driver.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        await EventuallyAsync(TimeSpan.FromSeconds(10), () => DescribePending(cluster));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(3, (await ReadAsync(node, db, "SELECT * FROM busy")).Count, $"node {node.Index} reads the table");

        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);
    }

    /// <summary>
    /// An index build outside a transaction beside a commit in flight that has no outcome, with an attempt
    /// still running: the wait for the earlier writers to settle runs out, and the refusal is retryable
    /// and names the node that holds the commit. The build takes its index back, so the statement can run
    /// again, and it does once the commit has an outcome. The quorum backstop is short here so that the
    /// steps to <c>WriteOnly</c> pass on a majority, as they do in production before this wait.
    /// </summary>
    [Test]
    public async Task IndexBuildBesideACommitInFlight_TimesOutWithARetryableCode_AndTakesItsIndexBack()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync(TimeSpan.FromSeconds(6));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromMilliseconds(500);

        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await HoldCommitWithoutOutcomeAsync(scenario.Holder, db);

        CamusDBException timedOut = Assert.CatchAsync<CamusDBException>(async () =>
            await AutocommitAsync(scenario.Leader, db, "CREATE INDEX busy_late ON busy (v)", ddl: true).WaitAsync(StatementLimit))!;

        Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, timedOut.Code, timedOut.Message);
        StringAssert.Contains("Timed out waiting for every live node to settle", timedOut.Message);
        StringAssert.Contains("run the statement again", timedOut.Message);
        StringAssert.Contains(scenario.Holder.Kahuna.Raft.GetLocalEndpoint(), timedOut.Message, "the refusal names the node that holds the commit");
        await EventuallyAsync(EndsWithin, () => DescribeIndexLeft(cluster, "busy_late"));

        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await RunAgainWhileRetryableAsync("the index build", () => AutocommitAsync(scenario.Leader, db, "CREATE INDEX busy_late ON busy (v)", ddl: true));
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(1, (await ReadAsync(node, db, "SELECT id FROM busy@{FORCE_INDEX=busy_late} WHERE v = 60")).Count, $"node {node.Index}: the row of the held commit is in the index");
    }

    /// <summary>
    /// Transactions stage a NOT NULL and a CHECK on <c>busy</c>, whose commit on another node was left by
    /// its client. A staged constraint cannot be validated, so its statement is refused at once, and the
    /// refusal is retryable: the transaction's rollback removes what it staged, so the constraint is not in
    /// force afterwards, and the same transaction, run again, commits once the commit has an outcome. Each
    /// refusal on the way is retryable.
    /// </summary>
    [Test]
    public async Task StagedConstraintsBesideACommitLeftByItsClient_AreRefusedWithARetryableCode_AndLeaveNothing()
    {
        TimeSpan ackTimeout = TimeSpan.FromSeconds(40);
        TimeSpan atOnce = TimeSpan.FromSeconds(15);

        await using InProcessSchemaCluster cluster = await StartClusterAsync(ackTimeout);
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction held = await LeaveCommitWithoutOutcomeAsync(scenario.Holder, db);

        foreach (string constraintSql in new[] { StageNotNull, StageCheck })
        {
            Stopwatch refusal = Stopwatch.StartNew();
            CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () =>
                await StageConstraintInATransactionAsync(scenario.Driver, db, constraintSql, calmId: 600))!;
            refusal.Stop();

            Assert.AreEqual(CamusDBErrorCodes.TransactionMustRetry, refused.Code, $"{constraintSql}: {refused.Message}");
            StringAssert.Contains("left without an outcome", refused.Message);
            StringAssert.Contains("roll it back and run it again", refused.Message);
            StringAssert.Contains(scenario.Holder.Kahuna.Raft.GetLocalEndpoint(), refused.Message, "the refusal names the node that holds the commit");
            Assert.Less(refusal.Elapsed, atOnce, $"the refusal waited: {refused.Message}");
        }

        // The rollback removed what the transaction staged: a NULL and a value the CHECK refuses are
        // accepted on every node.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            await AcceptedWithinAsync(node, db, $"INSERT INTO busy (id, v) VALUES ({80 + node.Index}, NULL)");
            await AcceptedWithinAsync(node, db, $"INSERT INTO busy (id, v) VALUES ({90 + node.Index}, 5000)");
        }

        await AutocommitAsync(scenario.Leader, db, "DELETE FROM busy WHERE id >= 80 AND id < 100", ddl: false).WaitAsync(StatementLimit);

        // The client asks again, and the commit gets its outcome.
        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await RunAgainWhileRetryableAsync("the staged NOT NULL", () => StageConstraintInATransactionAsync(scenario.Driver, db, StageNotNull, calmId: 601));
        await RunAgainWhileRetryableAsync("the staged CHECK", () => StageConstraintInATransactionAsync(scenario.Driver, db, StageCheck, calmId: 602));
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Leader.Database!.Schema.SchemaVersion);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            CamusDBException nullRefused = Assert.CatchAsync<CamusDBException>(async () =>
                await AutocommitAsync(node, db, $"INSERT INTO busy (id, v) VALUES ({80 + node.Index}, NULL)", ddl: false).WaitAsync(StatementLimit))!;
            Assert.AreEqual(CamusDBErrorCodes.NotNullViolation, nullRefused.Code, $"node {node.Index}: {nullRefused.Message}");

            CamusDBException checkRefused = Assert.CatchAsync<CamusDBException>(async () =>
                await AutocommitAsync(node, db, $"INSERT INTO busy (id, v) VALUES ({90 + node.Index}, 5000)", ddl: false).WaitAsync(StatementLimit))!;
            Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, checkRefused.Code, $"node {node.Index}: {checkRefused.Message}");
        }
    }

    /// <summary>
    /// A foreign key added outside a transaction, beside a commit that its client left, is the one refusal
    /// of the wait for earlier writers that is not retryable: the statement does not take the constraint
    /// back, it stays enforced in <c>WriteOnly</c>, and its job validates and publishes it once the commit
    /// has an outcome. The refusal says so, and the constraint is public on every node afterwards without
    /// the statement running again.
    /// </summary>
    [Test]
    public async Task ForeignKeyOutsideATransactionBesideACommitLeftByItsClient_StaysForItsJob_AndIsPublishedLater()
    {
        TimeSpan ackTimeout = TimeSpan.FromSeconds(40);

        await using InProcessSchemaCluster cluster = await StartClusterAsync(ackTimeout);
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        // A parent row for every value of busy.v, the held commit's included.
        await AutocommitAsync(scenario.Leader, db, "INSERT INTO calm (id, v) VALUES (3, 3), (60, 60)", ddl: false).WaitAsync(StatementLimit);

        KvTransaction held = await LeaveCommitWithoutOutcomeAsync(scenario.Holder, db);

        // busy_v covers busy.v, so the constraint needs no index build and its own job meets the fence.
        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () =>
            await AutocommitAsync(scenario.Leader, db, "ALTER TABLE busy ADD CONSTRAINT busy_fk FOREIGN KEY (v) REFERENCES calm (id)", ddl: true)
                .WaitAsync(StatementLimit))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInternalOperation, refused.Code, refused.Message);
        StringAssert.Contains("left without an outcome", refused.Message);
        StringAssert.Contains("stays enforced in WriteOnly", refused.Message);

        await scenario.Holder.Database!.Transactions.CommitAsync(held).WaitAsync(StatementLimit);

        await EventuallyAsync(TimeSpan.FromSeconds(60), () =>
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                ForeignKeySchema? foreignKey = node.Database!.Schema.Tables["busy"].ForeignKeys?.Find(fk => fk.Name == "busy_fk");
                if (foreignKey?.State != SchemaElementState.Public)
                    return $"node {node.Index}: busy_fk is {(foreignKey is null ? "absent" : foreignKey.State.ToString())}";
            }

            return null;
        });
    }

    /// <summary>
    /// Runs an autocommit write on <paramref name="node"/> until it is accepted. A constraint that a rolled
    /// back transaction staged can be in force for a moment after the rollback returns, until every node
    /// applied its removal; only its own violation is retried.
    /// </summary>
    private static async Task AcceptedWithinAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        Stopwatch timer = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await AutocommitAsync(node, db, sql, ddl: false).WaitAsync(StatementLimit);
                return;
            }
            catch (CamusDBException ex) when (ex.Code is CamusDBErrorCodes.NotNullViolation or CamusDBErrorCodes.CheckConstraintViolation
                                              && timer.Elapsed < EndsWithin)
            {
                await Task.Delay(200);
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="action"/> as a client that follows the retry contract: again after a retryable
    /// refusal, until it succeeds. Any other refusal fails the test.
    /// </summary>
    private static async Task RunAgainWhileRetryableAsync(string what, Func<Task> action)
    {
        Stopwatch timer = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await action().WaitAsync(StatementLimit);
                return;
            }
            catch (CamusDBException ex) when (SerializableRetryHelper.IsRetryable(ex) && timer.Elapsed < EndsWithin)
            {
                await Task.Delay(200);
            }
            catch (Exception ex)
            {
                Assert.Fail($"{what} failed after {timer.ElapsedMilliseconds} ms: {ex}");
            }
        }
    }

    /// <summary>
    /// Runs <paramref name="action"/> until it succeeds, for as long as a change set may take to end. A
    /// statement can meet the leftovers of the refused change for a moment: an index that a failed build
    /// is taking back, or the DDL lock of a transaction that is being rolled back.
    /// </summary>
    private static async Task RetryAsync(string what, Func<Task> action)
    {
        Stopwatch timer = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await action().WaitAsync(StatementLimit);
                return;
            }
            catch (CamusDBException) when (timer.Elapsed < EndsWithin)
            {
                await Task.Delay(200);
            }
            catch (Exception ex)
            {
                Assert.Fail($"{what} failed after {timer.ElapsedMilliseconds} ms: {ex}");
            }
        }
    }
}
