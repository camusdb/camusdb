/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using static CamusDB.Tests.Cluster.ResultCacheClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The cluster-wide eviction when a watch cannot open, ends early or misses writes. Each test starts a cluster with
/// the fault it needs. The TTL of the hints is far above the limit of the tests, unless the test is about the TTL.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterResultCacheEvictionFaults
{
    private const string AllOrders = "SELECT id, amount FROM orders {cache=all_orders, ttl=10m} ORDER BY id";

    private static async Task<(InProcessSchemaCluster Cluster, string Db)> StartAsync(
        int nodes = 3, int partitions = 2, CamusDBOptions? options = null, Action<EmbeddedKahunaOptions>? configureNode = null)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: nodes, partitions: partitions, wireLeaderForwarder: true, options: options, configureNode: configureNode, resultCaches: true);

        try
        {
            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);
            await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)", ddl: true);
            await cluster.WaitForSchemaConvergenceAsync(db, 1);
            await WriteAsync(cluster.Nodes[0], db, "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2), ('c', 3), ('d', 4)");
            return (cluster, db);
        }
        catch
        {
            await cluster.DisposeAsync();
            throw;
        }
    }

    private static async Task ExpectOnEveryNodeAsync(InProcessSchemaCluster cluster, string db, string sql, string rows, string what = "")
    {
        foreach (InProcessSchemaCluster.Node node in cluster.LiveNodes)
            await ExpectAsync(node, db, sql, rows, what);
    }

    [Test]
    public async Task ChangesOfLeaderDuringTheWrites_LeaveNoStaleEntry()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster owned = cluster;
        string rows = await RowKeySpaceAsync(cluster.Nodes[0], db);
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        for (int value = 10; value < 16; value++)
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                await node.Kahuna.StepDownForKeyAsync(rows);

            await RetryAsync(() => WriteAsync(cluster.Nodes[value % 3], db, $"UPDATE orders SET amount = {value} WHERE id = 'a'"));
            await ExpectOnEveryNodeAsync(cluster, db, AllOrders, $"a/{value},b/2,c/3,d/4", $"after the write of {value}");
        }
    }

    [Test]
    public async Task ADeadNode_DoesNotStopTheEvictionOfTheOthers()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster owned = cluster;
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        await cluster.KillNodeAsync(2);
        await RetryAsync(() => WriteAsync(cluster.Nodes[0], db, "UPDATE orders SET amount = 7 WHERE id = 'a'"));

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/7,b/2,c/3,d/4");
    }

    /// <summary>
    /// A node that gets no log for a time applies the writes when it is connected again, from the log. Until then it
    /// serves the old result, which is the limit of the eviction that the documentation states.
    /// </summary>
    [Test]
    public async Task ANodeThatFellBehind_EvictsWhenItAppliesTheLog()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(partitions: 1);
        await using InProcessSchemaCluster owned = cluster;
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        InProcessSchemaCluster.Node behind = await AFollowerAsync(cluster);
        cluster.PauseDelivery(behind.Index);
        await RetryAsync(() => WriteAsync(cluster.Nodes.First(node => node != behind), db, "UPDATE orders SET amount = 7 WHERE id = 'a'"));
        cluster.ResumeDelivery(behind.Index);

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/7,b/2,c/3,d/4");
    }

    /// <summary>
    /// A node that starts again has no entry and no watch, also for the write that it missed. Its first cached
    /// statement opens the watch.
    /// </summary>
    [Test]
    public async Task ANodeThatStartsAgain_CachesAndEvictsAgain()
    {
        string root = Path.Combine(Path.GetTempPath(), "camusdb-cache-restart-" + Guid.NewGuid().ToString("N"));

        try
        {
            (InProcessSchemaCluster cluster, string db) = await StartAsync(configureNode: node => StoreOnDisk(node, root));
            await using InProcessSchemaCluster owned = cluster;
            await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

            await cluster.KillNodeAsync(2);
            await RetryAsync(() => WriteAsync(cluster.Nodes[0], db, "UPDATE orders SET amount = 7 WHERE id = 'a'"));

            InProcessSchemaCluster.Node restarted = await cluster.RestartNodeAsync(2);
            await cluster.OpenDatabaseOnNodeAsync(2, db);
            Assert.That(restarted.ResultCache!.Watches!.OpenWatchCount, Is.Zero);

            await RetryAsync(() => ExpectAsync(restarted, db, AllOrders, "a/7,b/2,c/3,d/4", "after the restart"));
            Assert.That(restarted.ResultCache.Watches.OpenWatchCount, Is.Positive);

            await RetryAsync(() => WriteAsync(cluster.Nodes[1], db, "UPDATE orders SET amount = 8 WHERE id = 'a'"));
            await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/8,b/2,c/3,d/4", "after a write to the restarted node");
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>The background removal of expired rows is a write as any other for the caches of the other nodes.</summary>
    [Test]
    public async Task TheRemovalOfExpiredRows_ReachesTheEntriesOfEveryNode()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(options: CamusDBOptions.Default with
        {
            TtlDefaultSelectRateLimit = 0, TtlDefaultDeleteRateLimit = 0, TtlLoadPauseThreshold = 0,
        });
        await using InProcessSchemaCluster owned = cluster;
        const long farAway = 9_000_000_000_000;
        await WriteAsync(cluster.Nodes[0], db, $"UPDATE orders SET amount = {farAway} WHERE id = 'd'");
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "ALTER TABLE orders SET (ttl_expiration_expression = 'amount')", ddl: true);
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, $"a/1,b/2,c/3,d/{farAway}");

        // The background loop of a node can remove them too, so the rows of the table decide.
        await UntilAsync(async () =>
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                await node.Executor.RunTtlSweepForTestsAsync();

            return (await SelectAsync(cluster.Nodes[0], db, "SELECT id FROM orders ORDER BY id")).Rows == "d";
        }, () => "the expired rows are still there");

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, $"d/{farAway}");
    }

    /// <summary>
    /// A rewrite of the storage writes each row again, some with their values in keys outside the row key space. The
    /// caches keep correct results, and the later writes reach them.
    /// </summary>
    [Test]
    public async Task ARewriteOfTheStorage_LeavesTheEvictionInPlace()
    {
        const string notes = "SELECT id, length(body) AS size FROM notes {cache=notes, ttl=10m} ORDER BY id";
        (InProcessSchemaCluster cluster, string db) = await StartAsync(options: CamusDBOptions.Default with { LargeValueCompressionEnabled = false });
        await using InProcessSchemaCluster owned = cluster;
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE notes (id STRING NOT NULL PRIMARY KEY, body STRING NOT NULL)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, 2);
        await WriteAsync(cluster.Nodes[0], db, $"INSERT INTO notes (id, body) VALUES ('a', '{new string('x', 5_000)}'), ('b', 'short')");
        await ExpectOnEveryNodeAsync(cluster, db, notes, "a/5000,b/5");

        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "ALTER TABLE notes REWRITE STORAGE INLINE", ddl: true);
        await ExpectOnEveryNodeAsync(cluster, db, notes, "a/5000,b/5", "after the rewrite to inline values");
        await ClusterStatements.AutocommitAsync(cluster.Nodes[1], db, "ALTER TABLE notes REWRITE STORAGE", ddl: true);
        await ExpectOnEveryNodeAsync(cluster, db, notes, "a/5000,b/5", "after the rewrite to large values");

        await WriteAsync(cluster.Nodes[2], db, $"UPDATE notes SET body = '{new string('y', 6_000)}' WHERE id = 'a'");
        await ExpectOnEveryNodeAsync(cluster, db, notes, "a/6000,b/5", "after a write");
    }

    /// <summary>
    /// The log that the node missed is gone, so it gets the state of the partition as a snapshot, which reports no
    /// keys. The watch ends, and its end evicts the table.
    /// </summary>
    [Test]
    public async Task ANodeThatGetsASnapshotOfThePartition_EvictsTheTable()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(partitions: 1, configureNode: node =>
        {
            node.CompactEveryOperations = 10;
            node.CompactNumberEntries = 1_000;
            node.DirtyObjectsWriterDelay = 50;
            node.CheckpointInterval = TimeSpan.FromMilliseconds(200);
        });
        await using InProcessSchemaCluster owned = cluster;

        // The leader then drops the entries that a node did not get, and has only a snapshot to send.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.Raft.Configuration.CompactionLiveReplicaLagBudget = 0;

        using WatchCloses closes = new();
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        InProcessSchemaCluster.Node behind = await AFollowerAsync(cluster);
        InProcessSchemaCluster.Node writer = cluster.Nodes.First(node => node != behind);
        cluster.PauseDelivery(behind.Index);

        DateTime end = DateTime.UtcNow.AddSeconds(5);
        int last = 100;

        while (DateTime.UtcNow < end)
        {
            int value = ++last;
            await RetryAsync(() => WriteAsync(writer, db, $"UPDATE orders SET amount = {value} WHERE id = 'a'"));
        }

        cluster.ResumeDelivery(behind.Index);
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, $"a/{last},b/2,c/3,d/4");
        Assert.That(closes.Reasons, Does.Contain(nameof(KeyValueWatchLagReason.PartitionStateReplaced)), "the node must have received a snapshot, or this test proves nothing");
    }

    [Test]
    public async Task AWatchThatOverflows_EvictsTheTable()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(partitions: 1, configureNode: node => node.WatchMaxCapacity = 16);
        await using InProcessSchemaCluster owned = cluster;
        using WatchCloses closes = new();
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        // The reader of the watch waits for the lock of the gate, so the events of the writes stay in the watch.
        InProcessSchemaCluster.Node slow = await AFollowerAsync(cluster);
        using ManualResetEventSlim release = new();
        Task holder = Task.Factory.StartNew(
            () => slow.ResultCache!.PublishGate.Fence("held", HLCTimestamp.Zero, () => release.Wait()), TaskCreationOptions.LongRunning);

        try
        {
            for (int i = 0; i < 40; i++)
                await WriteAsync(cluster.Nodes.First(node => node != slow), db, $"INSERT INTO orders (id, amount) VALUES ('x{i:D2}', 0)");

            await WriteAsync(cluster.Nodes.First(node => node != slow), db, "DELETE FROM orders WHERE amount = 0", "UPDATE orders SET amount = 8 WHERE id = 'a'");
        }
        finally
        {
            release.Set();
            await holder;
        }

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/8,b/2,c/3,d/4");
        Assert.That(closes.Reasons, Does.Contain(nameof(KeyValueWatchLagReason.Overflow)));
    }

    [Test]
    public async Task ASplitUnderAnOpenWatch_LeavesNoStaleEntry()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(options: CamusDBOptions.Default with { KeyRangeShardingEnabled = true });
        await using InProcessSchemaCluster owned = cluster;
        using WatchCloses closes = new();
        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        InProcessSchemaCluster.Node node = cluster.Nodes[0];
        TableDescriptor table = await node.Executor.OpenTable(new OpenTableTicket(db, "orders"));
        await KeyRangeSplitHarness.SplitAtAsync(
            cluster, table.Store.RowKeySpace, KeyRangeSplitHarness.MedianRowKey(table, await KeyRangeSplitHarness.ScanRowIdsAsync(node, table)));

        // The rows are on both sides of the split.
        string[] ids = ["a", "b", "c", "d"];
        int[] amounts = [1, 2, 3, 4];

        for (int i = 0; i < ids.Length; i++)
        {
            amounts[i] += 10;
            int changed = i;
            await RetryAsync(() => WriteAsync(cluster.Nodes[changed % 3], db, $"UPDATE orders SET amount = {amounts[changed]} WHERE id = '{ids[changed]}'"));
            await ExpectOnEveryNodeAsync(cluster, db, AllOrders, string.Join(",", ids.Zip(amounts, (id, amount) => $"{id}/{amount}")), $"after the write of '{ids[i]}'");
        }

        Assert.That(closes.Reasons, Does.Contain(nameof(KeyValueWatchLagReason.RangeMapChanged)));
    }

    /// <summary>
    /// Five nodes with three replicas of each partition: two nodes do not host the table, so they cannot watch it.
    /// They still cache, say so, and show a write of another node after the TTL.
    /// </summary>
    [Test]
    public async Task ANodeThatDoesNotHostTheTable_CachesWithTheTtlAlone()
    {
        const string shortLived = "SELECT id, amount FROM orders {cache=short_lived, ttl=3s} ORDER BY id";

        (InProcessSchemaCluster cluster, string db) = await StartAsync(nodes: 5, configureNode: node =>
        {
            node.ReplicationFactor = 3;
            node.EnablePlacementRebalancer = false;
        });
        await using InProcessSchemaCluster owned = cluster;
        List<InProcessSchemaCluster.Node> withoutWatch = [];

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            CachedAnswer hit = null!;
            await UntilAsync(async () => (hit = await SelectAsync(node, db, shortLived)).IsHit, () => $"node {node.Index} does not cache");

            if (hit.Cache.SeesEveryWrite == false)
                withoutWatch.Add(node);
        }

        Assert.That(withoutWatch, Has.Count.InRange(2, 4), "two nodes host no replica of the table, and at least one node hosts everything");
        await RetryAsync(() => WriteAsync(cluster.Nodes.First(node => !withoutWatch.Contains(node)), db, "UPDATE orders SET amount = 7 WHERE id = 'a'"));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await ExpectAsync(node, db, shortLived, "a/7,b/2,c/3,d/4");
    }

    /// <summary>
    /// The store moves the replica of the table away from a node that holds an entry. The watch of the node would report
    /// nothing more, so it must end and take the entry with it. The next entry says that it has no watch.
    /// </summary>
    [Test]
    public async Task WhenTheReplicaLeavesTheNode_TheEntryGoes_AndTheNextOneHasTheTtlAlone()
    {
        const string shortLived = "SELECT id, amount FROM orders {cache=short_lived, ttl=3s} ORDER BY id";

        using WatchCloses closes = new();
        (InProcessSchemaCluster cluster, string db) = await StartAsync(configureNode: node =>
        {
            node.ReplicationFactor = 3;
            node.EnablePlacementRebalancer = true;
            node.PlacementPassInterval = TimeSpan.FromMilliseconds(500);
        });
        await using InProcessSchemaCluster owned = cluster;

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.That((await SelectAsync(node, db, AllOrders)).Cache.SeesEveryWrite, Is.True, $"node {node.Index} hosts the table");

        int partition = cluster.Nodes[0].Kahuna.ReadPlacementUncached(await RowKeySpaceAsync(cluster.Nodes[0], db), out _).Spans[0].PartitionId;
        InProcessSchemaCluster.Node? left = null;

        await UntilAsync(async () =>
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                if (await node.Kahuna.Raft.AmILeaderQuick(0) && (await node.Kahuna.Raft.SetReplicationFactorAsync(partition, 2)).Success)
                    return true;
            }

            return false;
        }, () => "no leader accepts the new number of replicas");

        await UntilAsync(() =>
        {
            left = cluster.Nodes.FirstOrDefault(node => !node.Kahuna.Raft.HostsPartition(partition));
            return Task.FromResult(left is not null);
        }, () => "no replica leaves a node");

        CachedAnswer hit = null!;
        await UntilAsync(
            async () => (hit = await SelectAsync(left!, db, AllOrders)).IsHit && hit.Cache.SeesEveryWrite == false,
            () => $"node {left!.Index} still promises every write: {hit.Cache.Status}, {hit.Cache.SeesEveryWrite}");
        Assert.That(closes.Reasons, Does.Contain(nameof(KeyValueWatchLagReason.PartitionStateReplaced)));

        await RetryAsync(() => WriteAsync(cluster.Nodes.First(node => node != left), db, "UPDATE orders SET amount = 7 WHERE id = 'a'"));
        await ExpectOnEveryNodeAsync(cluster, db, shortLived, "a/7,b/2,c/3,d/4");
    }

    [Test]
    public async Task WithTheSettingOff_NoWatchOpens_AndTheEntrySaysSo()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(
            options: CamusDBOptions.Default with { QueryResultCacheClusterEvictionEnabled = false });
        await using InProcessSchemaCluster owned = cluster;
        InProcessSchemaCluster.Node node = cluster.Nodes[1];
        await ExpectAsync(node, db, AllOrders, "a/1,b/2,c/3,d/4");

        CachedAnswer hit = await SelectAsync(node, db, AllOrders);
        Assert.That((hit.IsHit, hit.Cache.SeesEveryWrite), Is.EqualTo((true, (bool?)false)));
        Assert.That(node.ResultCache!.Watches, Is.Null);
    }

    [Test]
    public async Task ANodeThatCachesNothing_WatchesNothing_AndTheStopClosesEveryWatch()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync();
        await using InProcessSchemaCluster owned = cluster;
        await SelectAsync(cluster.Nodes[0], db, "SELECT id FROM orders");
        Assert.That(cluster.Nodes.Select(node => node.ResultCache!.Watches!.OpenWatchCount), Is.All.Zero);

        await ExpectOnEveryNodeAsync(cluster, db, AllOrders, "a/1,b/2,c/3,d/4");
        Assert.That(cluster.Nodes.Select(node => node.ResultCache!.Watches!.OpenWatchCount), Is.All.EqualTo(2));

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await node.Executor.DisposeAsync();

        Assert.That(cluster.Nodes.Select(node => node.ResultCache!.Watches!.OpenWatchCount), Is.All.Zero);
        Assert.That(cluster.Nodes.Select(node => node.ResultCache!.GetFirstFingerprintByCacheName(node.Database!.Id, "all_orders")), Is.All.Null);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private static async Task<string> RowKeySpaceAsync(InProcessSchemaCluster.Node node, string db) =>
        (await node.Executor.OpenTable(new OpenTableTicket(db, "orders"))).Store.RowKeySpace;

    /// <summary>
    /// A node that leads no partition, so its isolation stops no write. With one data partition beside the one of the
    /// range map, one of three nodes leads neither.
    /// </summary>
    private static async Task<InProcessSchemaCluster.Node> AFollowerAsync(InProcessSchemaCluster cluster)
    {
        InProcessSchemaCluster.Node? follower = null;

        await UntilAsync(async () =>
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                if (!await node.Kahuna.Raft.AmILeaderQuick(0) && !await node.Kahuna.Raft.AmILeaderQuick(1))
                    follower = node;
            }

            return follower is not null;
        }, () => "every node leads a partition");

        return follower!;
    }

    /// <summary>Each node keeps its data and its Raft log in a directory of its own, so that it can start again from them.</summary>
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

    /// <summary>Repeats a write that the change of a leader or of a range can refuse.</summary>
    private static async Task RetryAsync(Func<Task> write)
    {
        DateTime deadline = DateTime.UtcNow + PropagationLimit;

        while (true)
        {
            try
            {
                await write();
                return;
            }
            catch (CamusDBException ex) when (DateTime.UtcNow < deadline)
            {
                TestContext.Progress.WriteLine($"write repeated: {ex.Code} {ex.Message}");
                await Task.Delay(50);
            }
        }
    }
}
