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
/// A commit or a rollback whose request cannot reach the node that holds the transaction's coordinator
/// session returns to its client with no outcome. The client of an autocommit statement has nothing to
/// send again, and another client may never ask. The node that ran the transaction then asks for the
/// outcome itself once the other node can be reached, so the transaction ends within seconds, and the
/// schema changes of the tables it wrote run again.
/// </summary>
[TestFixture]
public sealed class TestClusterCommitLeftWithoutOutcome
{
    private static readonly TimeSpan EndsWithin = TimeSpan.FromSeconds(20);

    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static readonly string[] Seed =
    [
        "CREATE TABLE busy (id int64 PRIMARY KEY, v int64)",
        "CREATE INDEX busy_v ON busy (v)",
        "INSERT INTO busy (id, v) VALUES (1, 1), (2, 2), (3, 3)",
        "CREATE TABLE calm (id int64 PRIMARY KEY, v int64)",
        "INSERT INTO calm (id, v) VALUES (1, 1), (2, 2)",
    ];

    /// <summary>
    /// <c>Holder</c> runs the transaction. <c>Far</c> leads every partition, so it holds the coordinator
    /// session of the transaction and is the node the test cuts off.
    /// </summary>
    private sealed record Scenario(
        InProcessSchemaCluster Cluster,
        string Db,
        InProcessSchemaCluster.Node Holder,
        InProcessSchemaCluster.Node Far,
        InProcessSchemaCluster.Node Driver);

    private static Task<InProcessSchemaCluster> StartClusterAsync() =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with
            {
                TransactionalDdlEnabled = true,
                TransactionalDdlResolveAfterMs = 1_000,
                CoordinatorJobSweepIntervalMs = 2_000,
                // A finalize gives up after one second, so the test does not wait out the default 15 s.
                TransactionFinalizeRetryBudgetMs = 1_000,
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

        // Every partition is led by the node that will be cut off, so the session of a transaction that
        // another node runs lives there.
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

        return new Scenario(cluster, db, Holder: others[0], Far: far, Driver: others[1]);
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
    /// Writes a row of <c>busy</c> in a transaction on the holder, cuts the Kahuna calls of the node that
    /// holds the transaction's session, and sends the finalize, which returns with no outcome.
    /// </summary>
    private static async Task<KvTransaction> FinalizeWhileCutOffAsync(Scenario scenario, bool commit)
    {
        KvTransactionsManager transactions = scenario.Holder.Database!.Transactions;

        KvTransaction tx = await transactions.BeginAsync();
        await Write(scenario.Holder, tx, scenario.Db, "INSERT INTO busy (id, v) VALUES (60, 60)");

        scenario.Cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: true);

        CamusDBException unresolved = Assert.CatchAsync<CamusDBException>(async () =>
        {
            if (commit)
                await transactions.CommitAsync(tx).WaitAsync(StatementLimit);
            else
                await transactions.RollbackAsync(tx).WaitAsync(StatementLimit);
        })!;

        Assert.AreEqual(CamusDBErrorCodes.TransactionFinalizeUnresolved, unresolved.Code, unresolved.Message);
        Assert.AreEqual(KvTransactionStatus.Finalizing, tx.Status);

        return tx;
    }

    /// <summary>
    /// The commit of a write is cut off from its coordinator and returns <c>CADB0509</c>. Nobody sends
    /// COMMIT again, as after an autocommit statement. When the nodes can reach each other again, the
    /// transaction ends by itself, the node counts no transaction as unfinished, and a schema change of the
    /// table commits.
    /// </summary>
    [Test]
    public async Task CommitCutOffFromItsCoordinator_EndsByItselfAfterTheHeal_AndItsTableTakesSchemaChanges()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction tx = await FinalizeWhileCutOffAsync(scenario, commit: true);
        Assert.IsTrue(tx.IsCommitInFlight);

        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);

        await EventuallyAsync(EndsWithin, () =>
            tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack ? null : $"the transaction is still {tx.Status}");

        Assert.IsFalse(scenario.Holder.Database!.Transactions.HasUnfinishedTransactions, "the node still counts the transaction as unfinished");

        await EventuallyAsync(EndsWithin, () =>
            cluster.Nodes.FirstOrDefault(node => node.Database!.UnsettledWriteFences.Count > 0) is { } waits
                ? $"node {waits.Index} still reports a fence that waits"
                : null);

        await DropIndexInATransactionAsync(scenario.Driver, db);
        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Driver.Database!.Schema.SchemaVersion);

        // The row is there exactly when the transaction committed, on every node.
        int expected = tx.Status == KvTransactionStatus.Committed ? 1 : 0;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(expected, (await ReadAsync(node, db, "SELECT id FROM busy WHERE id = 60")).Count, $"node {node.Index}, transaction {tx.Status}");
    }

    /// <summary>
    /// The cut outlasts several attempts of the node. While it lasts, the transaction has no outcome and a
    /// schema change of its table is refused at once, as for any commit that its client left. After the
    /// heal the transaction ends and the schema change commits.
    /// </summary>
    [Test]
    public async Task CommitCutOffForSeveralAttempts_StaysLeftUntilTheHeal_ThenEnds()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction tx = await FinalizeWhileCutOffAsync(scenario, commit: true);

        await Task.Delay(TimeSpan.FromSeconds(4));

        Assert.AreEqual(KvTransactionStatus.Finalizing, tx.Status, "no node could give an outcome during the cut");
        Assert.IsTrue(
            tx.IsCommitLeftWithoutOutcome(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs),
            "the attempts of the node do not make the commit look worked on by its client");

        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);

        await EventuallyAsync(EndsWithin, () =>
            tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack ? null : $"the transaction is still {tx.Status}");

        await EventuallyAsync(EndsWithin, () =>
            cluster.Nodes.FirstOrDefault(node => node.Database!.UnsettledWriteFences.Count > 0) is { } waits
                ? $"node {waits.Index} still reports a fence that waits"
                : null);

        await DropIndexInATransactionAsync(scenario.Driver, db);

        int expected = tx.Status == KvTransactionStatus.Committed ? 1 : 0;
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(expected, (await ReadAsync(node, db, "SELECT id FROM busy WHERE id = 60")).Count, $"node {node.Index}, transaction {tx.Status}");
    }

    /// <summary>
    /// The node's schema lease runs out while its commit has no outcome: the schema leader may have gone
    /// on without the node, so the node may not let the writes commit any more. The commit request never
    /// reached the other node here, so nothing took effect, and the node rolls the transaction back where
    /// it would otherwise commit it. A client that sends COMMIT again is told why.
    /// </summary>
    [Test]
    public async Task CommitWhoseNodeLostItsSchemaLease_IsRolledBackByTheNode()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;
        KvTransactionsManager transactions = scenario.Holder.Database!.Transactions;

        // A lease of 3 s: its lock lasts 1.5 s and counts for 1 s after each extension.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckLiveNodeLease = TimeSpan.FromSeconds(3);

        KvTransaction tx = await FinalizeWhileCutOffAsync(scenario, commit: true);
        long pinned = tx.SchemaLeasePin ?? -1;
        Assert.GreaterOrEqual(pinned, 0, "the write pinned the lease");

        // Longer than the lock of the lease, so the node has to take the lease as new after the heal.
        await Task.Delay(TimeSpan.FromSeconds(4));
        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);

        await EventuallyAsync(EndsWithin, () =>
            tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack ? null : $"the transaction is still {tx.Status}");

        Assert.IsFalse(scenario.Holder.Database!.SchemaLease.Holds(pinned), "the lease the transaction pinned is gone");
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status, "a node without the lease it planned under does not commit");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(0, (await ReadAsync(node, db, "SELECT id FROM busy WHERE id = 60")).Count, $"node {node.Index}");

        CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await transactions.CommitAsync(tx).WaitAsync(StatementLimit))!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused.Code, refused.Message);
        StringAssert.Contains("lost contact with the cluster", refused.Message);
    }

    /// <summary>
    /// As above for a rollback: it returns with no outcome, nobody sends ROLLBACK again, and after the heal
    /// the transaction is rolled back and its row is not there.
    /// </summary>
    [Test]
    public async Task RollbackCutOffFromItsCoordinator_EndsByItselfAfterTheHeal()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction tx = await FinalizeWhileCutOffAsync(scenario, commit: false);

        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);

        await EventuallyAsync(EndsWithin, () =>
            tx.Status == KvTransactionStatus.RolledBack ? null : $"the transaction is still {tx.Status}");

        Assert.IsFalse(scenario.Holder.Database!.Transactions.HasUnfinishedTransactions, "the node still counts the transaction as unfinished");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(0, (await ReadAsync(node, db, "SELECT id FROM busy WHERE id = 60")).Count, $"node {node.Index}");

        // The row's key is free again: the same row can be written.
        await AutocommitAsync(scenario.Driver, db, "INSERT INTO busy (id, v) VALUES (60, 61)", ddl: false).WaitAsync(StatementLimit);
    }

    /// <summary>
    /// A client that sends COMMIT again after the node ended the transaction gets the outcome the node
    /// found: the commit's answer when it committed, and the refusal of the commit when it did not. A
    /// ROLLBACK sent then is refused when the transaction committed and accepted when it did not.
    /// </summary>
    [Test]
    public async Task ClientThatAsksAgainAfterTheNodeEndedTheTransaction_GetsTheOutcomeTheNodeFound()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        KvTransactionsManager transactions = scenario.Holder.Database!.Transactions;

        KvTransaction tx = await FinalizeWhileCutOffAsync(scenario, commit: true);

        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);

        await EventuallyAsync(EndsWithin, () =>
            tx.Status is KvTransactionStatus.Committed or KvTransactionStatus.RolledBack ? null : $"the transaction is still {tx.Status}");

        if (tx.Status == KvTransactionStatus.Committed)
        {
            Kommander.Time.HLCTimestamp first = await transactions.CommitAsync(tx).WaitAsync(StatementLimit);
            Kommander.Time.HLCTimestamp second = await transactions.CommitAsync(tx).WaitAsync(StatementLimit);

            Assert.IsFalse(first.IsNull(), "the commit answers with its causal token");
            Assert.IsFalse(second.IsNull());

            CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await transactions.RollbackAsync(tx).WaitAsync(StatementLimit))!;
            Assert.AreEqual(CamusDBErrorCodes.TransactionAlreadyCompleted, refused.Code, refused.Message);
        }
        else
        {
            CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () => await transactions.CommitAsync(tx).WaitAsync(StatementLimit))!;
            Assert.AreNotEqual(CamusDBErrorCodes.TransactionFinalizeUnresolved, refused.Code, refused.Message);

            await transactions.RollbackAsync(tx).WaitAsync(StatementLimit);
        }
    }

    /// <summary>
    /// A write's commit on <c>busy</c> returns <c>CADB0509</c> while the node of its session is cut off, and
    /// its client moves on. Right after the heal a transaction stages a NOT NULL and a CHECK on <c>busy</c>,
    /// as a migration does on a table that others write. Its statements may be refused while the commit has
    /// no outcome, and only with a retryable code; run again as the retry contract says, the transaction
    /// commits within seconds of the heal, because the node ends the commit itself. Before, the commit
    /// stayed without an outcome, each staged constraint waited out the acknowledgement timeout with the
    /// DDL lock held, and the refusal was the internal <c>CADB0099</c>.
    /// </summary>
    [Test]
    public async Task StagedConstraintsAfterTheHeal_CommitWithinSeconds_WithOnlyRetryableRefusals()
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync();
        Scenario scenario = await PrepareAsync(cluster);
        string db = scenario.Db;

        KvTransaction left = await FinalizeWhileCutOffAsync(scenario, commit: true);

        // The cut outlasts the grace, so the node already reports the fence on busy as stalled when the
        // transaction below starts, as after the freeze of a node.
        await Task.Delay(TimeSpan.FromSeconds(4));
        Assert.IsTrue(left.IsCommitLeftWithoutOutcome(KvTransactionsManager.CommitLeftWithoutOutcomeGraceMs), "the commit must be left by its client");

        cluster.SetKahunaLinksBlocked(scenario.Far.Index, blocked: false);
        Stopwatch sinceHeal = Stopwatch.StartNew();

        int refusals = 0;

        // One staged constraint per transaction, run again after each retryable refusal; any other
        // refusal ends the test.
        async Task StageAsync(string constraintSql, int calmId)
        {
            while (true)
            {
                KvTransaction tx = await BeginSessionAsync(scenario.Driver);
                try
                {
                    await Ddl(scenario.Driver, tx, db, constraintSql).WaitAsync(StatementLimit);
                    await Write(scenario.Driver, tx, db, $"INSERT INTO calm (id, v) VALUES ({calmId}, {calmId})").WaitAsync(StatementLimit);
                    await scenario.Driver.Database!.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
                    return;
                }
                catch (CamusDBException ex) when (SerializableRetryHelper.IsRetryable(ex) && sinceHeal.Elapsed < EndsWithin)
                {
                    refusals++;
                    await Task.Delay(200);
                }
                finally
                {
                    await scenario.Driver.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }
        }

        await StageAsync("ALTER TABLE busy ALTER COLUMN v SET NOT NULL", calmId: 600);
        await StageAsync("ALTER TABLE busy ADD CONSTRAINT busy_ck CHECK (v < 1000)", calmId: 601);

        Assert.Less(sinceHeal.Elapsed, EndsWithin, $"the staged constraints committed {sinceHeal.ElapsedMilliseconds} ms after the heal, after {refusals} refusal(s)");
        Assert.AreNotEqual(KvTransactionStatus.Finalizing, left.Status, "the node ended the commit that its client left");

        await cluster.WaitForSchemaConvergenceAsync(db, scenario.Driver.Database!.Schema.SchemaVersion);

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
}
