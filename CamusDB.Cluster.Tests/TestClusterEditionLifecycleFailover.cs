/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// <c>COMPLETE EDITION</c> and <c>ROLLBACK EDITION</c> on a cluster of three nodes, when the schema leader moves or
/// the node that runs the job dies at a step of the job. Each step is one schema change through the schema log, and
/// the edition record holds the state of the job. When the leader moves, the job goes on against the new leader.
/// When the node of the job dies, the same statement on a survivor continues from the recorded state. In both cases
/// every node ends with the same catalog and the same rows as after a job that did not stop.
/// </summary>
[TestFixture]
public sealed class TestClusterEditionLifecycleFailover
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    private static readonly CamusDBOptions options = CamusDBOptions.Default with { TransactionalDdlEnabled = true, EditionRecentUseMs = 0 };

    private static readonly TimeSpan Wait = TimeSpan.FromSeconds(90);

    /// <summary>The job runs on a follower and the schema leader moves to the third node while the job waits at a step.</summary>
    [Test]
    public async Task LeaderMovesAtAStep_TheJobFinishes(
        [Values("complete:contract", "complete:indexes", "complete:columns", "complete:end", "rollback:indexes", "rollback:hide", "rollback:drop", "rollback:end")] string step)
    {
        InProcessSchemaCluster cluster = await StartAsync();
        try
        {
            (string db, InProcessSchemaCluster.Node leader) = await PrepareAsync(cluster);
            InProcessSchemaCluster.Node runner = cluster.Nodes.First(n => n.Index != leader.Index);
            InProcessSchemaCluster.Node target = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != runner.Index);
            bool completes = step.StartsWith("complete:", StringComparison.Ordinal);

            (Task reached, Action release) = HoldAt(runner, step);
            Task job = LifecycleAsync(runner, db, Statement(db, completes));

            await Task.WhenAny(reached, job).WaitAsync(Wait);
            Assert.IsTrue(reached.IsCompleted, $"the job must reach {step}: {job.Exception?.GetBaseException().Message}");

            await cluster.TransferSchemaLeadershipAsync(db, target);
            release();
            await job.WaitAsync(Wait);

            await RequireEndAsync(cluster, db, completes);
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    /// <summary>
    /// The node that runs the job dies while the job waits at a step: the schema leader, or a follower. The same
    /// statement on a survivor continues from the state that the edition record holds.
    /// </summary>
    [Test]
    public async Task JobNodeDiesAtAStep_ASurvivorFinishesTheJob(
        [Values("complete:contract", "complete:indexes", "complete:end", "rollback:move", "rollback:drop", "rollback:restore")] string step,
        [Values] bool onLeader)
    {
        InProcessSchemaCluster cluster = await StartAsync();
        try
        {
            (string db, InProcessSchemaCluster.Node leader) = await PrepareAsync(cluster);
            InProcessSchemaCluster.Node runner = onLeader ? leader : cluster.Nodes.First(n => n.Index != leader.Index);
            bool completes = step.StartsWith("complete:", StringComparison.Ordinal);

            (Task reached, Action release) = HoldAt(runner, step);
            Task job = LifecycleAsync(runner, db, Statement(db, completes));
            _ = job.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);

            await Task.WhenAny(reached, job).WaitAsync(Wait);
            Assert.IsTrue(reached.IsCompleted, $"the job must reach {step}: {job.Exception?.GetBaseException().Message}");

            try
            {
                await cluster.KillNodeAsync(runner.Index);
            }
            finally
            {
                // What the dead node still runs reaches no other node.
                release();
            }

            // The follower among the survivors runs the statement again, so each step of the job crosses to the leader.
            InProcessSchemaCluster.Node newLeader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node survivor = cluster.LiveNodes.First(n => n.Index != newLeader.Index);

            await LifecycleAsync(survivor, db, Statement(db, completes));

            await RequireEndAsync(cluster, db, completes);
        }
        finally
        {
            await cluster.DisposeAsync();
        }
    }

    private static Task<InProcessSchemaCluster> StartAsync() =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options, wireLeaderForwarder: true);

    private static string Statement(string db, bool completes) =>
        completes ? $"ALTER DATABASE {db} COMPLETE EDITION 'v2'" : $"ALTER DATABASE {db} ROLLBACK EDITION 'v2'";

    /// <summary>
    /// A table with an index and a view, three rows, and an edition block that adds a column with <c>USING</c>,
    /// changes the type of the indexed column, renames the table, creates a table and drops a table. Row 4 is a
    /// write of the previous edition and row 5 a write of the new edition, through two other nodes.
    /// </summary>
    private static async Task<(string Db, InProcessSchemaCluster.Node Leader)> PrepareAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in new[]
        {
            "CREATE TABLE ledger (id INT64 PRIMARY KEY, total FLOAT64 NOT NULL, note STRING NULL)",
            "CREATE INDEX ledger_total ON ledger (total)",
            "CREATE VIEW ledger_totals AS SELECT id, total FROM ledger",
            "CREATE TABLE notes (id INT64 PRIMARY KEY)",
        })
            await ClusterStatements.AutocommitAsync(leader, db, sql, ddl: true).WaitAsync(Wait);

        await ClusterStatements.AutocommitAsync(leader, db,
            "INSERT INTO ledger (id, total, note) VALUES (1, 1.25, 'n1'), (2, 2.5, 'n2'), (3, 3.75, 'n3')", ddl: false).WaitAsync(Wait);

        KvTransaction tx = await ClusterStatements.BeginSessionAsync(leader);
        try
        {
            foreach (string sql in new[]
            {
                "BEGIN EDITION 'v2'",
                "ALTER TABLE ledger ADD COLUMN region STRING NOT NULL USING ('unknown')",
                "ALTER TABLE ledger ALTER COLUMN total TYPE INT64 USING (CAST(total * 100 AS int64)) DOWN USING (CAST(total AS float64) / 100)",
                "ALTER TABLE ledger RENAME COLUMN note TO remark",
                "ALTER TABLE ledger RENAME TO customer_orders",
                "CREATE TABLE regions (id INT64 PRIMARY KEY)",
                "DROP TABLE notes",
            })
                await ClusterStatements.Ddl(leader, tx, db, sql).WaitAsync(Wait);

            await leader.Database!.Transactions.CommitAsync(tx).WaitAsync(Wait);
        }
        finally
        {
            await leader.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
        await ClusterStatements.AutocommitAsync(others[0], db + "@base",
            "INSERT INTO ledger (id, total, note) VALUES (4, 4.25, 'n4')", ddl: false).WaitAsync(Wait);
        await ClusterStatements.AutocommitAsync(others[1], db + "@v2",
            "INSERT INTO customer_orders (id, total, remark, region) VALUES (5, 525, 'n5', 'eu')", ddl: false).WaitAsync(Wait);

        return (db, leader);
    }

    private static readonly Dictionary<long, long> NewTotals = new() { [1] = 125, [2] = 250, [3] = 375, [4] = 425, [5] = 525 };

    /// <summary>Every live node has the catalog and the rows of the end of the job, after it opened the database again.</summary>
    private static async Task RequireEndAsync(InProcessSchemaCluster cluster, string db, bool completes)
    {
        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.SharedSchema.SchemaVersion, timeout: TimeSpan.FromSeconds(30));

        foreach (InProcessSchemaCluster.Node node in cluster.LiveNodes.ToArray())
        {
            await cluster.ReopenDatabaseAsync(node.Index, db);
            Schema schema = cluster.Nodes[node.Index].Database!.SharedSchema;
            string where = $"node {node.Index}";

            Assert.AreEqual(completes ? EditionState.Current : EditionState.RolledBack, schema.Editions!.Find("v2")!.State, where);
            Assert.IsNull(schema.Editions.Migration, where);
            Assert.That(schema.Tables.Keys.Where(EditionNames.IsHidden), Is.Empty, where);

            InProcessSchemaCluster.Node reopened = cluster.Nodes[node.Index];
            string table = completes ? "customer_orders" : "ledger";
            Assert.That(schema.Tables.Keys.Order(StringComparer.Ordinal),
                Is.EqualTo(completes ? new[] { "customer_orders", "regions" } : new[] { "ledger", "notes" }), where);
            Assert.That(schema.Tables[table].Columns!.Select(c => c.Name),
                Is.EqualTo(completes ? new[] { "id", "total", "remark", "region" } : new[] { "id", "total", "note" }), where);
            Assert.That((schema.Tables[table].Indexes ?? []).Select(i => i.Name).Where(EditionNames.IsHidden), Is.Empty, where);

            Dictionary<long, Dictionary<string, ColumnValue>> rows = (await ClusterStatements.QueryAsync(
                reopened, db, $"SELECT * FROM {table}@{{FORCE_INDEX=ledger_total}} WHERE total >= 0").WaitAsync(Wait)).ToDictionary(r => r["id"].LongValue);
            Assert.That(rows.Keys, Is.EquivalentTo(NewTotals.Keys), where);

            foreach ((long id, long total) in NewTotals)
            {
                if (completes)
                    Assert.AreEqual(total, rows[id]["total"].LongValue, $"{where}, row {id}");
                else
                    Assert.AreEqual(total / 100.0, rows[id]["total"].FloatValue, $"{where}, row {id}");
            }

            Assert.AreEqual(NewTotals.Count, (await ClusterStatements.QueryAsync(reopened, db, "SELECT id FROM ledger_totals").WaitAsync(Wait)).Count, where);
        }
    }

    /// <summary>Stops the job of <paramref name="node"/> before <paramref name="step"/> until the returned action runs.</summary>
    private static (Task Reached, Action Release) HoldAt(InProcessSchemaCluster.Node node, string step)
    {
        TaskCompletionSource reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        TaskCompletionSource goOn = new(TaskCreationOptions.RunContinuationsAsynchronously);

        node.Executor.EditionLifecycle.TestBeforeStep = async now =>
        {
            if (now != step)
                return;

            reached.TrySetResult();
            await goOn.Task;
        };

        return (reached.Task, () =>
        {
            node.Executor.EditionLifecycle.TestBeforeStep = null;
            goOn.TrySetResult();
        });
    }

    private static Task LifecycleAsync(InProcessSchemaCluster.Node node, string db, string sql) =>
        ClusterStatements.AutocommitAsync(node, db, sql, ddl: true).WaitAsync(Wait);
}
