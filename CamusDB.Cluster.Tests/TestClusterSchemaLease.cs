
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

using Kahuna.Server.Locks.Data;
using Kahuna.Shared.Locks;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The schema lease of a node (<see cref="NodeSchemaLease"/>) in a three-node cluster: when a node takes
/// it, how long it keeps it, and what a node that lost it may still do.
///
/// <para>The schema leader goes on without a node it cannot reach only after that node's lease ran out,
/// and the node runs no statement and commits no write without a valid lease. The case in which both
/// halves meet, an index created while a node is cut off, is in
/// <c>TestClusterIndexBuildUnderOptimisticWrites</c>.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterSchemaLease
{
    /// <summary>The setting the lease is derived from here. The lease lock lasts half of it.</summary>
    private static readonly TimeSpan LiveNodeLease = TimeSpan.FromSeconds(3);

    private static readonly TimeSpan LockLength = LiveNodeLease / 2;

    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(60);

    private static async Task<(InProcessSchemaCluster Cluster, string Db)> StartAsync(TimeSpan? liveNodeLease = null)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, wireLeaderForwarder: true);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckLiveNodeLease = liveNodeLease ?? LiveNodeLease;

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await AutocommitAsync(leader, db, "CREATE TABLE t (id int64 PRIMARY KEY, v int64)", ddl: true);
        await AutocommitAsync(leader, db, "INSERT INTO t (id, v) VALUES (1, 1), (2, 2), (3, 3)", ddl: false);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        return (cluster, db);
    }

    /// <summary>Who holds the lease lock of <paramref name="node"/> as Kahuna sees it, or null when nobody does.</summary>
    private static async Task<string?> LeaseHolderAsync(InProcessSchemaCluster.Node asker, InProcessSchemaCluster.Node node)
    {
        string resource = NodeSchemaLease.ResourceOf(node.Database!.Id, node.Kahuna.Raft.GetLocalEndpoint());

        (LockResponseType type, ReadOnlyLockEntry? entry) =
            await asker.Kahuna.Kahuna.LocateAndGetLock(resource, LockDurability.Persistent, CancellationToken.None);

        return type == LockResponseType.Got && entry?.Owner is { } owner ? System.Text.Encoding.UTF8.GetString(owner) : null;
    }

    private static async Task EventuallyAsync(TimeSpan within, Func<Task<string?>> describeUnfinished)
    {
        Stopwatch timer = Stopwatch.StartNew();
        string? unfinished;

        while ((unfinished = await describeUnfinished()) is not null && timer.Elapsed < within)
            await Task.Delay(50);

        Assert.IsNull(unfinished, $"after {timer.ElapsedMilliseconds} ms: {unfinished}");
    }

    /// <summary>
    /// The first statement on a database takes the lease of its node. A database that no statement uses
    /// lets the lease run out, so it costs no renewal, and its next statement takes the lease again.
    /// </summary>
    [Test]
    public async Task AStatementTakesTheLease_AndADatabaseThatIsNotUsedLetsItRunOut()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node node = cluster.Nodes[1];
        string endpoint = node.Kahuna.Raft.GetLocalEndpoint();

        Assert.AreEqual(3, (await QueryAsync(node, db, "SELECT * FROM t")).Count);

        Assert.IsTrue(node.Database!.SchemaLease.IsValidNow);
        Assert.AreEqual("node:" + endpoint, await LeaseHolderAsync(cluster.Nodes[0], node), "the lock names the node");

        // Statements keep it: the lock is extended although several of its lengths pass.
        Stopwatch used = Stopwatch.StartNew();
        while (used.Elapsed < LockLength * 3)
        {
            Assert.AreEqual(3, (await QueryAsync(node, db, "SELECT * FROM t")).Count);
            Assert.IsTrue(node.Database.SchemaLease.IsValidNow, $"the lease must stay valid under use ({used.ElapsedMilliseconds} ms)");
            await Task.Delay(100);
        }

        long epoch = node.Database.SchemaLease.Epoch;

        // No statement: the lease runs out on the node and in Kahuna.
        await EventuallyAsync(LockLength * 6, async () =>
            node.Database.SchemaLease.IsValidNow ? "the node still counts its lease as valid"
            : await LeaseHolderAsync(cluster.Nodes[0], node) is { } holder ? $"Kahuna still shows the lock held by {holder}"
            : null);

        // The next statement takes it again. The lock had expired, so the node may have been skipped: the epoch moves.
        Assert.AreEqual(3, (await QueryAsync(node, db, "SELECT * FROM t")).Count);
        Assert.IsTrue(node.Database.SchemaLease.IsValidNow);
        Assert.Greater(node.Database.SchemaLease.Epoch, epoch);
    }

    /// <summary>
    /// A transaction that waits between its statements for longer than the lease lasts still commits: an
    /// open transaction keeps the lease of its node renewed.
    /// </summary>
    [Test]
    public async Task AnOpenTransactionKeepsTheLease_AndCommitsAfterItSatIdle()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node node = cluster.Nodes[1];

        KvTransaction tx = await BeginSessionAsync(node);
        try
        {
            await Write(node, tx, db, "UPDATE t SET v = 10 WHERE id = 1");

            await Task.Delay(LockLength * 4);

            Assert.IsTrue(node.Database!.SchemaLease.IsValidNow, "the lease of a node with an open transaction is renewed");

            await node.Database.Transactions.CommitAsync(tx).WaitAsync(StatementLimit);
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(10, (await QueryAsync(cluster.Nodes[0], db, "SELECT v FROM t WHERE id = 1"))[0]["v"].LongValue);
    }

    /// <summary>
    /// A node cannot reach the others for longer than its lease lasts while a transaction with a planned
    /// write is open on it. The schema leader may have gone on without the node in that time, so the COMMIT
    /// is refused with a retryable code and nothing is written. The next statement of the node takes the
    /// lease back and runs.
    /// </summary>
    [Test]
    public async Task ATransactionWhoseNodeLostItsLease_IsRefusedAtCommit_AndTheNodeServesAgain()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node node = cluster.Nodes.First(n => n.Index != leader.Index);

        KvTransaction tx = await BeginSessionAsync(node);
        try
        {
            await Write(node, tx, db, "UPDATE t SET v = 20 WHERE id = 2");
            long epoch = node.Database!.SchemaLease.Epoch;

            cluster.SetKahunaLinksBlocked(node.Index, blocked: true);
            try
            {
                await EventuallyAsync(LockLength * 6, () => Task.FromResult(
                    node.Database.SchemaLease.IsValidNow ? "the node still counts its lease as valid" : null));

                // The lock itself runs out a little later than the node stops using it.
                await Task.Delay(LockLength);
            }
            finally
            {
                cluster.SetKahunaLinksBlocked(node.Index, blocked: false);
            }

            CamusDBException refused = Assert.CatchAsync<CamusDBException>(async () =>
                await node.Database.Transactions.CommitAsync(tx).WaitAsync(StatementLimit))!;

            Assert.AreEqual(CamusDBErrorCodes.TransactionConflict, refused.Code, refused.Message);
            StringAssert.Contains("lost contact", refused.Message);

            await AutocommitAsync(node, db, "UPDATE t SET v = 21 WHERE id = 3", ddl: false).WaitAsync(StatementLimit);

            Assert.IsTrue(node.Database.SchemaLease.IsValidNow);
            Assert.Greater(node.Database.SchemaLease.Epoch, epoch, "the node could have been skipped, so it took the lease as new");
        }
        finally
        {
            cluster.SetKahunaLinksBlocked(node.Index, blocked: false);
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(leader, db, "SELECT id, v FROM t");
        Assert.AreEqual(2, rows.First(r => r["id"].LongValue == 2)["v"].LongValue, "the refused transaction wrote nothing");
        Assert.AreEqual(21, rows.First(r => r["id"].LongValue == 3)["v"].LongValue);
    }

    /// <summary>
    /// A node is cut off while it holds its lease, and then another node becomes the schema leader. The new
    /// leader never heard from the node, so it holds no sign that the node was alive a moment ago, and it
    /// used to go on without it at once. It must wait until the lease of the node ran out: when its schema
    /// change is through, the node no longer counts its lease as valid.
    /// </summary>
    [Test]
    public async Task ALeaderElectedAfterANodeWasCutOff_GoesOnWithoutIt_OnlyAfterItsLeaseRanOut()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(TimeSpan.FromSeconds(12));
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node cutOff = cluster.Nodes.First(n => n.Index != leader.Index);
        string leaderEndpoint = leader.Kahuna.Raft.GetLocalEndpoint();

        foreach (Kommander.System.RaftPartitionRange range in leader.Kahuna.Raft.GetPartitionMap())
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (await cutOff.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
            {
                Assert.Less(waited.Elapsed, TimeSpan.FromSeconds(30), $"partition {range.PartitionId} did not move");
                await cutOff.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, leaderEndpoint);
                await Task.Delay(200);
            }
        }

        Assert.AreEqual(3, (await QueryAsync(cutOff, db, "SELECT * FROM t")).Count);
        Assert.IsTrue(cutOff.Database!.SchemaLease.IsValidNow);

        InProcessSchemaCluster.Node next = cluster.Nodes.First(n => n.Index != leader.Index && n.Index != cutOff.Index);

        cluster.PauseDelivery(cutOff.Index);
        cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: true);
        cluster.SetSchemaCallsReachable(cutOff.Index, reachable: false);
        try
        {
            await cluster.TransferSchemaLeadershipAsync(db, next);
            leader = next;

            Assert.IsTrue(cutOff.Database.SchemaLease.IsValidNow, "the node still counts its lease as valid when the new leader starts");

            await AutocommitAsync(leader, db, "CREATE TABLE made_without_it (id int64 PRIMARY KEY)", ddl: true).WaitAsync(StatementLimit);

            Assert.IsFalse(cutOff.Database.SchemaLease.IsValidNow, "the leader went on while the node still counted its lease as valid");
            Assert.IsFalse(cutOff.Database.Schema.Tables.ContainsKey("made_without_it"));
        }
        finally
        {
            cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: false);
            cluster.SetSchemaCallsReachable(cutOff.Index, reachable: true);
            cluster.ResumeDelivery(cutOff.Index);
        }

        // Back: its next statement takes the lease again and sees the table.
        await AutocommitAsync(cutOff, db, "INSERT INTO made_without_it (id) VALUES (1)", ddl: false).WaitAsync(StatementLimit);
        Assert.AreEqual(1, (await QueryAsync(leader, db, "SELECT * FROM made_without_it")).Count);
    }

    /// <summary>With the strict setting the leader never goes on without a node, so no node takes a lease.</summary>
    [Test]
    public async Task WithTheStrictSetting_NoLeaseIsTaken()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(Timeout.InfiniteTimeSpan);
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node node = cluster.Nodes[1];

        Assert.AreEqual(3, (await QueryAsync(node, db, "SELECT * FROM t")).Count);
        await AutocommitAsync(node, db, "UPDATE t SET v = 5 WHERE id = 1", ddl: false);

        Assert.IsFalse(node.Database!.SchemaLease.IsEnabled);
        Assert.IsTrue(node.Database.SchemaLease.IsValidNow);
        Assert.IsNull(await LeaseHolderAsync(cluster.Nodes[0], node), "no lock is taken");
    }
}
