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

    private static async Task<InProcessSchemaCluster> StartClusterAsync()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with
            {
                TransactionalDdlEnabled = true,
                TransactionalDdlResolveAfterMs = 1_000,
                CoordinatorJobSweepIntervalMs = 2_000,
            });

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckWaitTimeout = AckTimeout;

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
