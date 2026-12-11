/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using Kahuna;
using Kommander;
using Kommander.Data;
using Kommander.System;

using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The readiness probe and <c>SHOW PARTITIONS</c> on the last node of a three-node cluster after the other two
/// stopped. No partition can elect a leader there, and writes through the node wait out their timeouts, so the
/// probe answers not ready and lists the partitions without a leader, and <c>SHOW PARTITIONS</c> stops naming a
/// dead node as their leader. When the two nodes start again and the partitions elect leaders, both clear.
///
/// <para>Before the stop, a node that is about to stop leads every partition, the system partition included.
/// The survivor is then a follower everywhere, and its leader belief names a dead node: its pre-vote rounds
/// find no majority, so it never becomes a candidate, and Kommander keeps the belief. A partition the survivor
/// led would clear its belief when check-quorum steps it down, and would not show the stale leader.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterHealthWithoutMajority
{
    [Test]
    public async Task NodeWhosePeersStopped_IsNotReadyAndNamesNoDeadLeader_UntilThePeersReturn()
    {
        string root = Path.Combine(Path.GetTempPath(), "camusdb-health-majority-" + Guid.NewGuid().ToString("N"));

        try
        {
            await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
                nodeCount: 3,
                partitions: 2,
                configureNode: node => StoreOnDisk(node, root),
                options: CamusDBOptions.Default with { CoordinatorJobSweepIntervalMs = 0, SchemaFreshnessCheckIntervalMs = 0 });

            InProcessSchemaCluster.Node survivor = cluster.Nodes[2];
            IRaft raft = survivor.Kahuna.Raft;

            ClusterHealthResponse healthy = await WaitForHealthAsync(
                survivor, h => h.Ready && h.LeaderlessPartitions is null, TimeSpan.FromSeconds(30), "the cluster to report ready before the stop");

            // Every node hosts every partition here, and the system partition as well.
            int hosted = healthy.HostedPartitions + 1;
            Assert.Greater(healthy.HostedPartitions, 0, "the survivor hosts the data partitions");

            RaftPartitionLeaderStatus? before = raft.GetPartitionLeaderStatus(RaftSystemConfig.SystemPartition);
            Assert.IsNotNull(before, "the survivor hosts the system partition");
            TimeSpan threshold = TimeSpan.FromMilliseconds(before!.LeaderlessThresholdMs);

            InProcessSchemaCluster.Node leader = cluster.Nodes[0];
            string leaderEndpoint = leader.Kahuna.Raft.GetLocalEndpoint();
            int[] partitionIds = HostedPartitionIds(raft);

            Assert.AreEqual(hosted, partitionIds.Length, "the survivor hosts the partitions the probe counts");

            await MoveEveryLeadershipToAsync(cluster, leader, partitionIds);

            // The precondition of the stale belief: the survivor names the node that is about to stop.
            foreach (int partitionId in partitionIds)
                await WaitForLeaderHintAsync(raft, partitionId, leaderEndpoint);

            HashSet<string> dead = [];
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes.Where(n => n.Index != survivor.Index).ToArray())
            {
                dead.Add(node.Kahuna.Raft.GetLocalEndpoint());
                await cluster.KillNodeAsync(node.Index);
            }

            Stopwatch sinceStop = Stopwatch.StartNew();

            // A follower's period starts at its last leader contact. A quiesced follower starts it when SWIM marks
            // the leader dead, so allow one more threshold and some scheduling slack.
            ClusterHealthResponse minority = await WaitForHealthAsync(
                survivor, h => h.LeaderlessPartitions?.Count == hosted, threshold * 2 + TimeSpan.FromSeconds(30),
                "every hosted partition to be reported leaderless");

            TestContext.Progress.WriteLine(
                $"all {hosted} hosted partitions reported leaderless {sinceStop.Elapsed.TotalSeconds:F1} s after the stop (threshold {threshold.TotalSeconds:F1} s)");

            Assert.IsFalse(minority.Ready, "a node whose partitions cannot elect a leader must answer 503");
            Assert.IsTrue(
                minority.LeaderlessPartitions!.Any(p => p.PartitionId == RaftSystemConfig.SystemPartition),
                "the system partition is listed");

            foreach (ClusterLeaderlessPartitionModel partition in minority.LeaderlessPartitions!)
            {
                Assert.Greater(partition.LeaderlessMs, partition.LeaderlessThresholdMs, $"partition {partition.PartitionId} is past the threshold");
                Assert.AreEqual(before.LeaderlessThresholdMs, partition.LeaderlessThresholdMs, "every partition uses the same threshold");
            }

            List<ShowPartitionsRow> rows = await ShowPartitionsReader.ReadAsync(survivor.Kahuna);

            foreach (ShowPartitionsRow row in rows)
            {
                Assert.IsFalse(row.Leader is not null && dead.Contains(row.Leader), $"SHOW PARTITIONS names the dead node {row.Leader} as the leader of partition {row.PartitionId}");

                if (row.HostedLocally)
                {
                    Assert.IsNull(row.Leader, $"partition {row.PartitionId} has no leader the survivor can reach");
                    Assert.IsNull(row.LeaderSource);
                    Assert.IsFalse(row.LeaderIsLocal);
                }
            }

            await Task.WhenAll(cluster.Nodes.Where(n => n.IsKilled).Select(n => cluster.RestartNodeAsync(n.Index)).ToArray());

            Stopwatch sinceRestart = Stopwatch.StartNew();

            ClusterHealthResponse recovered = await WaitForHealthAsync(
                survivor, h => h.Ready && h.LeaderlessPartitions is null, TimeSpan.FromSeconds(120),
                "the survivor to report ready after the peers started again");

            TestContext.Progress.WriteLine($"ready again {sinceRestart.Elapsed.TotalSeconds:F1} s after the restart");

            Assert.IsTrue(recovered.Ready);

            List<ShowPartitionsRow> after = await WaitForRowsAsync(
                survivor, r => r.All(row => row.Leader is not null), TimeSpan.FromSeconds(60),
                "SHOW PARTITIONS to name a leader for every partition");

            Assert.AreEqual(rows.Count, after.Count);
        }
        finally
        {
            try { Directory.Delete(root, recursive: true); } catch (IOException) { }
        }
    }

    /// <summary>The system partition, then every data partition <paramref name="raft"/> hosts.</summary>
    private static int[] HostedPartitionIds(IRaft raft)
    {
        List<int> ids = [RaftSystemConfig.SystemPartition];

        foreach (RaftPartitionRange range in raft.GetPartitionMap())
        {
            if (range.State != RaftPartitionState.Removed
                && range.PartitionId != RaftSystemConfig.SystemPartition
                && raft.HostsPartition(range.PartitionId))
                ids.Add(range.PartitionId);
        }

        return [.. ids];
    }

    /// <summary>Hands the leadership of each partition to <paramref name="target"/> from whichever node leads it.</summary>
    private static async Task MoveEveryLeadershipToAsync(InProcessSchemaCluster cluster, InProcessSchemaCluster.Node target, int[] partitionIds)
    {
        IRaft targetRaft = target.Kahuna.Raft;
        string targetEndpoint = targetRaft.GetLocalEndpoint();

        foreach (int partitionId in partitionIds)
        {
            Stopwatch waited = Stopwatch.StartNew();

            while (!await targetRaft.AmILeaderQuick(partitionId))
            {
                if (waited.Elapsed > TimeSpan.FromSeconds(30))
                    Assert.Fail($"partition {partitionId} did not move to {targetEndpoint} within 30 s");

                foreach (InProcessSchemaCluster.Node node in cluster.Nodes.Where(n => n.Index != target.Index))
                {
                    if (await node.Kahuna.Raft.AmILeaderQuick(partitionId))
                        await node.Kahuna.Raft.TransferLeadershipAsync(partitionId, targetEndpoint);
                }

                await Task.Delay(100);
            }
        }
    }

    private static async Task WaitForLeaderHintAsync(IRaft raft, int partitionId, string expected)
    {
        Stopwatch waited = Stopwatch.StartNew();
        string? hint;

        while ((hint = raft.GetPartitionLeaderHint(partitionId)) != expected)
        {
            if (waited.Elapsed > TimeSpan.FromSeconds(30))
                Assert.Fail($"the survivor's leader for partition {partitionId} is {hint ?? "unknown"}, not {expected}, after 30 s");

            await Task.Delay(100);
        }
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

    private static async Task<ClusterHealthResponse> WaitForHealthAsync(
        InProcessSchemaCluster.Node node, Func<ClusterHealthResponse, bool> condition, TimeSpan limit, string what)
    {
        Stopwatch waited = Stopwatch.StartNew();
        ClusterHealthResponse health;

        while (true)
        {
            health = ClusterController.BuildHealth(node.Kahuna.Raft, node.Kahuna.Kahuna);
            if (condition(health))
                return health;

            if (waited.Elapsed > limit)
                break;

            await Task.Delay(250);
        }

        string leaderless = health.LeaderlessPartitions is null
            ? "none"
            : string.Join(", ", health.LeaderlessPartitions.Select(p => $"#{p.PartitionId} {p.LeaderlessMs} ms"));

        Assert.Fail($"timed out after {limit.TotalSeconds:F0} s waiting for {what}: ready={health.Ready}, leaderless={leaderless}");
        return health;
    }

    private static async Task<List<ShowPartitionsRow>> WaitForRowsAsync(
        InProcessSchemaCluster.Node node, Func<List<ShowPartitionsRow>, bool> condition, TimeSpan limit, string what)
    {
        Stopwatch waited = Stopwatch.StartNew();
        List<ShowPartitionsRow> rows;

        while (true)
        {
            rows = await ShowPartitionsReader.ReadAsync(node.Kahuna);
            if (condition(rows))
                return rows;

            if (waited.Elapsed > limit)
                break;

            await Task.Delay(250);
        }

        string leaders = string.Join(", ", rows.Select(r => $"#{r.PartitionId}={r.Leader ?? "NULL"}"));
        Assert.Fail($"timed out after {limit.TotalSeconds:F0} s waiting for {what}: {leaders}");
        return rows;
    }
}
