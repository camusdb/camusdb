/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Diagnostics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Cluster;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Another node holds the lock of the schema version key for longer than a checkpoint waits for it, as a
/// transaction whose node stopped does. The schema leader's checkpoint fails every attempt, so the leader is
/// degraded and refuses schema changes. Once the lock is free, the coordinator job sweep of the degraded node
/// writes the full schema and ends the degraded state, with no restart: every node accepts schema changes,
/// and a node that reopens the database loads a checkpoint that holds the lost change. The sweep timer is
/// off; the test runs each sweep by hand so that it knows whether the lock was held during it.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterLostSchemaCheckpointRepair
{
    private static async Task<KvTransaction> LockVersionKeyAsync(DatabaseDescriptor database)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await CatalogKeyLock.AcquireExclusiveAsync(database.Kahuna.Kahuna, tx, MetaKeys.VersionKey(database.Id), 32, "meta");
        return tx;
    }

    private static async Task WaitUntilNotSchemaLeaderAsync(InProcessSchemaCluster.Node node)
    {
        Stopwatch watch = Stopwatch.StartNew();
        while (await node.Kahuna.AmISchemaLeaderAsync(node.Database!.Id, CancellationToken.None))
        {
            if (watch.Elapsed > TimeSpan.FromSeconds(10))
                Assert.Fail("The degraded node did not give up the schema leadership");

            await Task.Delay(100);
        }
    }

    private static void AssertRefusedAsDegraded(InProcessSchemaCluster.Node node, string db)
    {
        CamusDBException refused = Assert.CatchAsync<CamusDBException>(
            () => AutocommitAsync(node, db, "CREATE TABLE refused (id int64 PRIMARY KEY)", ddl: true))!;
        StringAssert.Contains("degraded", refused.Message);
    }

    [Test]
    public async Task AVersionKeyLockHeldPastTheCheckpointBudget_DegradesTheLeaderUntilTheLockIsFree_ThenTheSweepRepairsIt()
    {
        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0 });

        // The node that takes the leadership from the degraded one would write the lost checkpoint itself. This
        // test is about the degraded node's own repair, so no other node writes it.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Executor.Catalogs.TestSkipCheckpointCatchUp = true;

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
        InProcessSchemaCluster.Node holder = others[0];
        InProcessSchemaCluster.Node reader = others[1];

        await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        DatabaseDescriptor degraded = leader.Database!;
        long lost;

        // A transaction of another node takes the version key's lock and keeps it.
        KvTransaction holderTx = await LockVersionKeyAsync(holder.Database!);
        try
        {
            // The schema change commits; its checkpoint waits for the lock on every attempt and gives up.
            await AutocommitAsync(leader, db, "CREATE TABLE lost (id int64 PRIMARY KEY)", ddl: true);

            lost = degraded.Schema.SchemaVersion;
            Assert.IsTrue(degraded.SchemaSubsystemDegraded, "every attempt of the checkpoint waited for the lock and failed");
            Assert.AreEqual(lost, degraded.LostCheckpointVersion);
            Assert.AreEqual(lost - 1, await SchemaLoader.TryReadPersistedVersionAsync(degraded), "the persisted version is one entry behind");
            AssertRefusedAsDegraded(leader, db);
        }
        finally
        {
            await holder.Database!.Transactions.RollbackIfNotCompletedAsync(holderTx);
        }

        // The degraded node gives up the schema leadership. With one partition, the version key lives on the
        // schema partition, and a leadership change drops the locks admitted under the old leader. The lock is
        // taken again, as a transaction of a stopped node on another partition would still hold it.
        await WaitUntilNotSchemaLeaderAsync(leader);

        holderTx = await LockVersionKeyAsync(holder.Database!);
        try
        {
            // A repair needs the same lock, so it fails while the lock is held.
            await leader.Executor.SweepCoordinatorJobsForTests();

            Assert.IsTrue(degraded.SchemaSubsystemDegraded, "the repair cannot write while another transaction holds the version key");
            Assert.AreEqual(0, leader.Executor.Catalogs.LostCheckpointsRepairedForTesting);
            AssertRefusedAsDegraded(leader, db);
        }
        finally
        {
            await holder.Database!.Transactions.RollbackIfNotCompletedAsync(holderTx);
        }

        // The lock is free: the next sweep writes the full schema. Nothing restarts.
        await leader.Executor.SweepCoordinatorJobsForTests();

        Assert.IsFalse(degraded.SchemaSubsystemDegraded, "the sweep ended the degraded state");
        Assert.AreEqual(1, leader.Executor.Catalogs.LostCheckpointsRepairedForTesting);
        long persisted = await SchemaLoader.TryReadPersistedVersionAsync(degraded) ?? 0;
        Assert.GreaterOrEqual(persisted, lost, "the full checkpoint holds the lost version");

        // Every node accepts a schema change: the formerly degraded node, and the others through the leader.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await AutocommitAsync(node, db, $"CREATE TABLE after_{node.Index} (id int64 PRIMARY KEY)", ddl: true);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsFalse(node.Database!.SchemaSubsystemDegraded, $"node {node.Index} is not degraded");

        long head = cluster.Nodes.Max(n => n.Database!.Schema.SchemaVersion);
        await cluster.WaitForSchemaConvergenceAsync(db, head);

        // A node that reopens loads the checkpoint and skips the log up to its version, so the checkpoint
        // must hold the lost table.
        await cluster.ReopenDatabaseAsync(reader.Index, db);

        Assert.AreEqual(head, reader.Database!.Schema.SchemaVersion, "the reopened node loaded the checkpoint at the head");
        Assert.IsTrue(reader.Database.Schema.Tables.ContainsKey("lost"), "the checkpoint holds the table whose checkpoint was lost");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.IsTrue(reader.Database.Schema.Tables.ContainsKey($"after_{node.Index}"));
    }
}
