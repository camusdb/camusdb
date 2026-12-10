/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Tests.Cluster;

using Kahuna;

using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A node that misses a committed schema change while the change has no checkpoint. The schema log delivers an
/// entry once, to the databases open at that moment, so a node whose database is closed while the entry commits
/// never receives it; it reopens from the stored checkpoint and repairs only from a newer checkpoint. Each test
/// closes the database on one node, commits a <c>CREATE TABLE</c> on the schema leader and holds the leader's
/// checkpoint of it, as a leader that stops between the commit and the checkpoint, and reopens the database on
/// the node, which then holds the schema of the version before the change.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterCheckpointOfAMissedSchemaChange
{
    private sealed record Setup(
        InProcessSchemaCluster Cluster,
        string Db,
        InProcessSchemaCluster.Node Leader,
        InProcessSchemaCluster.Node Survivor,
        InProcessSchemaCluster.Node Missed,
        long LostVersion,
        HeldCheckpoint Held,
        Task Statement);

    /// <summary>
    /// Holds the leader's checkpoint of the <c>CREATE TABLE</c>: the hook blocks the checkpoint's flow after the entry
    /// committed and applied, until the test releases it. The checkpoint then fails every attempt or writes, as
    /// <see cref="Fail"/> says.
    /// </summary>
    private sealed class HeldCheckpoint
    {
        public readonly ManualResetEventSlim Reached = new();

        public readonly ManualResetEventSlim Released = new();

        public volatile bool Fail;

        public bool Hook(SchemaChangeLogEntry entry)
        {
            if (entry.Op != SchemaOp.CreateTable)
                return false;

            Reached.Set();
            Released.Wait(TimeSpan.FromSeconds(120));
            return Fail;
        }
    }

    private static async Task<Setup> MissAChangeWithoutCheckpointAsync()
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0, SchemaFreshnessCheckIntervalMs = 0 });

        // A node whose database is closed never acknowledges, and a stopped node acknowledges nothing: the leader
        // goes on with a quorum after a second, and drops a stopped node from the ack gate after three.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromSeconds(1);
            node.Kahuna.SchemaAckLiveNodeLease = TimeSpan.FromSeconds(3);
        }

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
        InProcessSchemaCluster.Node survivor = others[0];
        InProcessSchemaCluster.Node missed = others[1];

        await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        await missed.Executor.CloseDatabase(new CloseDatabaseTicket(db));
        missed.Database = null;

        HeldCheckpoint held = new();
        leader.Executor.Catalogs.TestFailCheckpointOf = held.Hook;

        Task statement = Task.Run(() => AutocommitAsync(leader, db, "CREATE TABLE lost (id int64 PRIMARY KEY)", ddl: true));

        Assert.IsTrue(await Task.Run(() => held.Reached.Wait(TimeSpan.FromSeconds(30))), "the change committed and its checkpoint began");

        long lostVersion = leader.Database!.Schema.SchemaVersion;
        await cluster.WaitForSchemaConvergenceAsync(db, lostVersion);

        await AutocommitAsync(survivor, db, "INSERT INTO lost (id) VALUES (1), (2)", ddl: false);

        Assert.AreEqual(lostVersion - 1, await StoredVersionAsync(survivor), "the change has no checkpoint yet");

        missed.Database = await missed.Executor.OpenDatabase(db);

        Assert.AreEqual(lostVersion - 1, missed.Database.Schema.SchemaVersion, "the reopened node loaded the checkpoint and missed the change");

        return new Setup(cluster, db, leader, survivor, missed, lostVersion, held, statement);
    }

    /// <summary>Waits for the statement of the held checkpoint to end, whatever its answer.</summary>
    private static async Task EndStatementAsync(Setup setup)
    {
        try
        {
            await setup.Statement.WaitAsync(TimeSpan.FromSeconds(60));
        }
        catch (Exception)
        {
        }
    }

    private static async Task<long> StoredVersionAsync(InProcessSchemaCluster.Node node) =>
        await SchemaLoader.TryReadPersistedVersionAsync(node.Database!) ?? 0;

    /// <summary>
    /// The open of a database probes the checkpoint, and that probe starts the per-database cooldown of the probe
    /// that a missing table runs. Waited out so that the first read of the missed node runs its probe.
    /// </summary>
    private static async Task WaitOutTheMissProbeCooldownAsync(Stopwatch sinceOpen)
    {
        TimeSpan left = TimeSpan.FromMilliseconds(SchemaFreshnessReconciler.MissTriggeredCooldownMs + 100) - sinceOpen.Elapsed;

        if (left > TimeSpan.Zero)
            await Task.Delay(left);
    }

    /// <summary>
    /// Reads the stored schema version through <paramref name="node"/> until cancelled, and records each value it
    /// reads. A read that fails while a partition elects a leader is skipped.
    /// </summary>
    private static async Task WatchStoredVersionAsync(InProcessSchemaCluster.Node node, ConcurrentQueue<long> seen, CancellationToken stop)
    {
        while (!stop.IsCancellationRequested)
        {
            try
            {
                seen.Enqueue(await SchemaLoader.TryReadPersistedVersionAsync(node.Database!, stop) ?? 0);
            }
            catch (Exception) when (!stop.IsCancellationRequested)
            {
            }
            catch (OperationCanceledException)
            {
                return;
            }

            try
            {
                await Task.Delay(10, stop);
            }
            catch (OperationCanceledException)
            {
                return;
            }
        }
    }

    private static void AssertNeverWentDown(IReadOnlyCollection<long> seen)
    {
        long previous = 0;

        foreach (long version in seen)
        {
            Assert.GreaterOrEqual(version, previous, $"the stored schema version went down: {string.Join(", ", seen)}");
            previous = version;
        }
    }

    /// <summary>
    /// The leader that committed the change stops before its checkpoint. The node that becomes the schema leader
    /// writes the checkpoint of the change it applied, so the node that missed the change repairs from it on its
    /// first read, and the next schema change of the cluster commits. Before, nothing wrote that checkpoint: the
    /// missed node answered "table does not exist", and every later schema change waited for its acknowledgement.
    /// </summary>
    [Test]
    public async Task TheNextLeaderWritesTheCheckpointOfAChangeWhoseProposerStopped_AndTheNodeThatMissedItReadsIt()
    {
        Setup setup = await MissAChangeWithoutCheckpointAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;
        Stopwatch sinceOpen = Stopwatch.StartNew();

        ConcurrentQueue<long> seen = new();
        using CancellationTokenSource stopWatching = new();
        Task watcher = WatchStoredVersionAsync(setup.Survivor, seen, stopWatching.Token);

        // The leader stops before its checkpoint; what its held flow does afterwards reaches no other node.
        await setup.Cluster.KillNodeAsync(setup.Leader.Index);
        setup.Held.Fail = true;
        setup.Held.Released.Set();

        // The node that missed the change can win the election. It cannot write what it does not hold, so the
        // leadership goes to the node that applied the change.
        await setup.Cluster.TransferSchemaLeadershipAsync(setup.Db, setup.Survivor, TimeSpan.FromSeconds(30));

        // The new leader writes the checkpoint when it takes the leadership; the coordinator job sweep, which
        // this fixture runs by hand, writes it if that attempt did not.
        long deadline = Environment.TickCount64 + 15_000;
        long stored = await StoredVersionAsync(setup.Survivor);

        while (stored < setup.LostVersion && Environment.TickCount64 < deadline)
        {
            await Task.Delay(200);
            await setup.Survivor.Executor.SweepCoordinatorJobsForTests();
            stored = await StoredVersionAsync(setup.Survivor);
        }

        Assert.AreEqual(setup.LostVersion, stored, "the new schema leader wrote the checkpoint of the change it applied");

        await WaitOutTheMissProbeCooldownAsync(sinceOpen);

        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(setup.Missed, setup.Db, "SELECT id FROM lost ORDER BY id");
        CollectionAssert.AreEqual(new[] { 1L, 2L }, rows.Select(row => row["id"].LongValue).ToArray(), "the first read of the missed node sees the table");
        Assert.AreEqual(setup.LostVersion, setup.Missed.Database!.Schema.SchemaVersion);

        // Every live node is at the head again, so the leader can propose.
        await AutocommitAsync(setup.Survivor, setup.Db, "CREATE TABLE later (id int64 PRIMARY KEY)", ddl: true);

        await stopWatching.CancelAsync();
        await watcher;

        AssertNeverWentDown([.. seen]);
        Assert.AreEqual(setup.LostVersion + 1, await StoredVersionAsync(setup.Survivor));

        await EndStatementAsync(setup);
    }

    /// <summary>
    /// A node whose schema is behind the stored checkpoint writes its full checkpoint, as it does after the log
    /// replay of a restart. The write must not move the stored version back to the node's version: the node's own
    /// freshness check would then find nothing to repair, and every node that loads the checkpoint would read the
    /// older schema. The node writes nothing, and its first read of the missed table repairs it.
    /// </summary>
    [Test]
    public async Task AFullCheckpointOfANodeBehindTheStoredVersion_WritesNothing()
    {
        Setup setup = await MissAChangeWithoutCheckpointAsync();
        await using InProcessSchemaCluster _ = setup.Cluster;
        Stopwatch sinceOpen = Stopwatch.StartNew();

        // The leader's checkpoint goes through, after the node reopened from the one before it.
        setup.Held.Released.Set();
        await EndStatementAsync(setup);
        setup.Leader.Executor.Catalogs.TestFailCheckpointOf = null;

        Assert.AreEqual(setup.LostVersion, await StoredVersionAsync(setup.Leader), "the stored checkpoint holds the change");
        Assert.AreEqual(setup.LostVersion - 1, setup.Missed.Database!.Schema.SchemaVersion, "the missed node is still behind it");

        await setup.Missed.Executor.Catalogs.PersistFullSchemaCheckpointAsync(setup.Missed.Database);

        Assert.AreEqual(setup.LostVersion, await StoredVersionAsync(setup.Leader), "the stored version did not go down");
        Assert.AreEqual(setup.LostVersion - 1, setup.Missed.Database.Schema.SchemaVersion);

        await WaitOutTheMissProbeCooldownAsync(sinceOpen);

        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(setup.Missed, setup.Db, "SELECT id FROM lost ORDER BY id");
        CollectionAssert.AreEqual(new[] { 1L, 2L }, rows.Select(row => row["id"].LongValue).ToArray(), "the first read of the missed node sees the table");
    }

    /// <summary>
    /// Each node keeps its data and its Raft log on disk in a directory of its own, so that a stopped node can
    /// start again from them.
    /// </summary>
    private static void StoreOnDisk(EmbeddedKahunaOptions node, string root)
    {
        string data = Path.Combine(root, $"node{node.NodeId}");

        node.Storage = "rocksdb";
        node.StoragePath = Path.Combine(data, "kv");
        node.StorageRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision;
        node.WalStorage = "rocksdb";
        node.WalPath = Path.Combine(data, "wal");
        node.WalRevision = EmbeddedKahunaOptionsBuilder.CurrentStorageRevision;

        Directory.CreateDirectory(node.StoragePath);
        Directory.CreateDirectory(node.WalPath);
    }

    /// <summary>
    /// A node is stopped while the schema leader commits a <c>CREATE TABLE</c>, and starts again from its disk, so
    /// its log replay ends before the change. The leader stops before the change's checkpoint. The node that takes
    /// the leadership writes that checkpoint, the stored version never goes down, and the first read of the new
    /// table on the restarted node returns its rows.
    /// </summary>
    [Test]
    public async Task ANodeWhoseReplayEndsBeforeAChange_ReadsItAfterTheNextLeaderWritesItsCheckpoint()
    {
        string root = Path.Combine(Path.GetTempPath(), "camusdb-missed-change-" + Guid.NewGuid().ToString("N"));

        try
        {
            await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
                nodeCount: 3,
                wireLeaderForwarder: true,
                configureNode: node => StoreOnDisk(node, root),
                options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0, SchemaFreshnessCheckIntervalMs = 0 });

            // The leader goes on without a stopped node: with a quorum after a second, and without the node's
            // acknowledgement once its lease lapsed after three.
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                node.Kahuna.SchemaAckQuorumBackstopDelay = TimeSpan.FromSeconds(1);
                node.Kahuna.SchemaAckLiveNodeLease = TimeSpan.FromSeconds(3);
            }

            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != leader.Index)];
            InProcessSchemaCluster.Node survivor = others[0];
            int restartedIndex = others[1].Index;

            await AutocommitAsync(leader, db, "CREATE TABLE base (id int64 PRIMARY KEY)", ddl: true);
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

            await cluster.KillNodeAsync(restartedIndex);

            HeldCheckpoint held = new();
            leader.Executor.Catalogs.TestFailCheckpointOf = held.Hook;

            Task statement = Task.Run(() => AutocommitAsync(leader, db, "CREATE TABLE changed (id int64 PRIMARY KEY)", ddl: true));

            Assert.IsTrue(await Task.Run(() => held.Reached.Wait(TimeSpan.FromSeconds(30))), "the change committed and its checkpoint began");

            long changedVersion = leader.Database!.Schema.SchemaVersion;
            await cluster.WaitForSchemaConvergenceAsync(db, changedVersion);
            await AutocommitAsync(survivor, db, "INSERT INTO changed (id) VALUES (1), (2)", ddl: false);

            Assert.AreEqual(changedVersion - 1, await StoredVersionAsync(survivor), "the change has no checkpoint yet");

            InProcessSchemaCluster.Node restarted = await cluster.RestartNodeAsync(restartedIndex);
            await cluster.OpenDatabaseOnNodeAsync(restarted.Index, db);
            Stopwatch sinceOpen = Stopwatch.StartNew();

            ConcurrentQueue<long> seen = new();
            using CancellationTokenSource stopWatching = new();
            Task watcher = WatchStoredVersionAsync(survivor, seen, stopWatching.Token);

            // The leader stops before its checkpoint; what its held flow does afterwards reaches no other node.
            await cluster.KillNodeAsync(leader.Index);
            held.Fail = true;
            held.Released.Set();

            // The restarted node may hold the schema before the change, and a leader cannot write what it does not
            // hold, so the leadership goes to the node that applied the change.
            await cluster.TransferSchemaLeadershipAsync(db, survivor, TimeSpan.FromSeconds(30));

            long deadline = Environment.TickCount64 + 15_000;
            long stored = await StoredVersionAsync(survivor);

            while (stored < changedVersion && Environment.TickCount64 < deadline)
            {
                await Task.Delay(200);
                await survivor.Executor.SweepCoordinatorJobsForTests();
                stored = await StoredVersionAsync(survivor);
            }

            Assert.AreEqual(changedVersion, stored, "the new schema leader wrote the checkpoint of the change it applied");

            await WaitOutTheMissProbeCooldownAsync(sinceOpen);

            List<Dictionary<string, ColumnValue>> rows = await QueryAsync(restarted, db, "SELECT id FROM changed ORDER BY id");
            CollectionAssert.AreEqual(new[] { 1L, 2L }, rows.Select(row => row["id"].LongValue).ToArray(), "the first read of the restarted node sees the table");

            await AutocommitAsync(survivor, db, "CREATE TABLE later (id int64 PRIMARY KEY)", ddl: true);

            await stopWatching.CancelAsync();
            await watcher;

            AssertNeverWentDown([.. seen]);

            try
            {
                await statement.WaitAsync(TimeSpan.FromSeconds(60));
            }
            catch (Exception)
            {
            }
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { }
        }
    }
}
