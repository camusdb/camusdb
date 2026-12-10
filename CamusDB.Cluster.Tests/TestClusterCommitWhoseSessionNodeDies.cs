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
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A transaction stages an index on a table that other statements read and write, and the node that holds
/// its coordinator session dies during its COMMIT, after the change set was announced. The transaction
/// wrote no row: its only persistent writes are the schema meta keys of the commit. Its COMMIT must still
/// end with a known outcome, because a commit with no outcome leaves the change set pending until the
/// resolver ends it, and every statement that opens the table waits for that.
/// </summary>
[TestFixture]
public sealed class TestClusterCommitWhoseSessionNodeDies
{
    /// <summary>
    /// The resolver's delay, far above the time the test allows: the change set must end through the outcome
    /// of the COMMIT, and a run in which only the resolver could end it fails.
    /// </summary>
    private const int ResolveAfterMs = 300_000;

    private static readonly TimeSpan EndsWithin = TimeSpan.FromSeconds(60);

    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static readonly string[] Seed =
    [
        "CREATE TABLE busy (id int64 PRIMARY KEY, v int64)",
        "INSERT INTO busy (id, v) VALUES " + string.Join(", ", Enumerable.Range(1, 50).Select(i => $"({i}, {i})")),
    ];

    /// <summary>
    /// <c>Holder</c> runs the transaction. <c>Far</c> leads every partition, so it holds the coordinator
    /// session of the transaction and is the node that dies. <c>Other</c> is the third node.
    /// </summary>
    private sealed record Scenario(
        InProcessSchemaCluster Cluster,
        string Db,
        InProcessSchemaCluster.Node Holder,
        InProcessSchemaCluster.Node Far,
        InProcessSchemaCluster.Node Other);

    private static Task<InProcessSchemaCluster> StartClusterAsync() =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with
            {
                TransactionalDdlEnabled = true,
                TransactionalDdlResolveAfterMs = ResolveAfterMs,
                CoordinatorJobSweepIntervalMs = 2_000,
            });

    private static async Task<Scenario> PrepareAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in Seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        InProcessSchemaCluster.Node far = leader;
        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != far.Index)];
        string farEndpoint = far.Kahuna.Raft.GetLocalEndpoint();

        // Every partition is led by the node that will die, so the session of a transaction that another
        // node runs lives there.
        foreach (Kommander.System.RaftPartitionRange range in far.Kahuna.Raft.GetPartitionMap())
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (!await far.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
            {
                Assert.That(waited.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)), $"partition {range.PartitionId} did not move");

                foreach (InProcessSchemaCluster.Node other in others)
                {
                    if (await other.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
                        await other.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, farEndpoint);
                }

                await Task.Delay(200);
            }
        }

        return new Scenario(cluster, db, Holder: others[0], Far: far, Other: others[1]);
    }

    private static ChangeSetCommitter CommitterOf(KvTransaction tx) => ((TransactionSchemaOverlay)tx.SchemaChanges!).Committer;

    /// <summary>
    /// Sends COMMIT as a client does: again on the same transaction while it has no outcome yet. Returns
    /// true for a commit and false for a refusal that says nothing was committed. Any other answer fails the
    /// test, the "outcome is unavailable" answer among them.
    /// </summary>
    private static async Task<bool> CommitAsClientAsync(KvTransactionsManager transactions, KvTransaction tx)
    {
        Stopwatch timer = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                await transactions.CommitAsync(tx).WaitAsync(StatementLimit);
                return true;
            }
            catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TransactionFinalizeUnresolved && timer.Elapsed < EndsWithin)
            {
                await TestContext.Progress.WriteLineAsync($"COMMIT is not resolved: {ex.Message}");
                await Task.Delay(500);
            }
            catch (CamusDBException ex) when (ex.Code is CamusDBErrorCodes.TransactionConflict or CamusDBErrorCodes.TransactionMustRetry)
            {
                await TestContext.Progress.WriteLineAsync($"COMMIT was refused: {ex.Code} {ex.Message}");
                return false;
            }
        }
    }

    private static async Task EventuallyAsync(TimeSpan within, Func<string?> describeUnfinished)
    {
        Stopwatch timer = Stopwatch.StartNew();
        string? unfinished;

        while ((unfinished = describeUnfinished()) is not null && timer.Elapsed < within)
            await Task.Delay(100);

        Assert.IsNull(unfinished, $"after {timer.ElapsedMilliseconds} ms: {unfinished}");
    }

    /// <summary>Reads and writes <c>busy</c> on <paramref name="node"/> until one attempt passes, as a client that retries.</summary>
    private static async Task ReadAndWriteBusyAsync(InProcessSchemaCluster.Node node, string db, int id)
    {
        Stopwatch timer = Stopwatch.StartNew();

        while (true)
        {
            try
            {
                List<Dictionary<string, ColumnValue>> rows =
                    await QueryAsync(node, db, "SELECT id FROM busy WHERE id = 1", CamusIsolationLevel.ReadCommitted).WaitAsync(StatementLimit);
                Assert.AreEqual(1, rows.Count);

                await AutocommitAsync(node, db, $"INSERT INTO busy (id, v) VALUES ({id}, {id})", ddl: false).WaitAsync(StatementLimit);
                return;
            }
            catch (Exception ex) when (ex is not AssertionException && timer.Elapsed < EndsWithin)
            {
                await TestContext.Progress.WriteLineAsync($"node {node.Index}: {ex.GetType().Name} {ex.Message}");
                await Task.Delay(500);
            }
        }
    }

    [Test]
    public async Task CommitOfAStagedIndex_WhoseSessionNodeDiesAfterTheAnnouncement_EndsWithAKnownOutcome_AndTheTableIsUsedAgain()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransactionsManager transactions = scenario.Holder.Database!.Transactions;
        KvTransaction tx = await BeginSessionAsync(scenario.Holder);

        // The only statement: the index is built by transactions of its own, and this transaction writes no row.
        await Ddl(scenario.Holder, tx, db, "CREATE INDEX busy_v ON busy (v)");

        bool died = false;
        CommitterOf(tx).TestAtStep = async reached =>
        {
            if (reached != ChangeSetStep.Announced || died)
                return;

            died = true;
            await cluster.KillNodeAsync(scenario.Far.Index);
        };

        Stopwatch timer = Stopwatch.StartNew();

        bool committed;
        try
        {
            committed = await CommitAsClientAsync(transactions, tx);
        }
        finally
        {
            await transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.IsTrue(died, "the commit did not reach the announcement");
        await TestContext.Progress.WriteLineAsync($"COMMIT ended as {(committed ? "committed" : "aborted")} after {timer.ElapsedMilliseconds} ms");

        // The change set ends on every live node through that outcome, and the table is read and written.
        await EventuallyAsync(EndsWithin, () =>
            cluster.LiveNodes.FirstOrDefault(node => node.Database!.Schema.PendingChangeSet is not null) is { } pending
                ? $"node {pending.Index} still has the change set pending"
                : null);

        await ReadAndWriteBusyAsync(scenario.Holder, db, 1_001);
        await ReadAndWriteBusyAsync(scenario.Other, db, 1_002);

        Assert.That(timer.ElapsedMilliseconds, Is.LessThan(ResolveAfterMs), "only the resolver's delay could have ended the change set");

        // The index is there exactly when the transaction committed.
        await EventuallyAsync(EndsWithin, () =>
        {
            foreach (InProcessSchemaCluster.Node node in cluster.LiveNodes)
            {
                bool present = node.Database!.Schema.Tables.TryGetValue("busy", out TableSchema? table)
                    && table.Indexes is { } indexes && indexes.Exists(static index => index.Name == "busy_v");

                if (present != committed)
                    return $"node {node.Index}: index busy_v present={present}, the transaction {(committed ? "committed" : "did not commit")}";
            }

            return null;
        });
    }
}
