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

using Kommander;
using Kommander.System;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Shutdown of the last node of a three-node cluster, after the other two stopped. A node that stops gracefully
/// hands the partitions it leads to a peer, so the last node ends up leading them, loses its majority, and
/// check-quorum steps it down. From then on no partition elects a leader, and a transaction start retries its
/// 10 s leader wait for about five minutes. The engine disposal awaits the background sweeps, so a sweep in
/// progress must see the stop through its token, or the node never finishes its graceful shutdown.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterShutdownWithoutQuorum
{
    /// <summary>
    /// A schema freshness sweep every 100 ms, so one starts soon after the peers stop. The fast probe of
    /// unhosted databases and the job sweep are off.
    /// </summary>
    private static readonly CamusDBOptions FreshnessSweepOnly = CamusDBOptions.Default with
    {
        SchemaFreshnessCheckIntervalMs = 100,
        UnhostedControlLogProbeIntervalMs = 0,
        CoordinatorJobSweepIntervalMs = 0,
    };

    /// <summary>Both sweeps that the engine disposal awaits, every 100 ms.</summary>
    private static readonly CamusDBOptions BothSweeps = FreshnessSweepOnly with { CoordinatorJobSweepIntervalMs = 100 };

    /// <summary>
    /// A sweep that waits for a leader that cannot be elected. Disposing the sweeper cancels its token, and the
    /// sweep in progress ends at once instead of after its transaction start runs out of retries.
    /// </summary>
    [Test]
    public async Task DisposingTheFreshnessSweeper_EndsASweepThatWaitsForALeader()
    {
        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, options: FreshnessSweepOnly);

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node last = cluster.Nodes[2];
        await StopEveryNodeButAsync(cluster, last);

        SchemaFreshnessSweeper sweeper = last.Executor.SchemaFreshnessSweeperForTests;
        await WaitForASweepThatWaitsForALeaderAsync(sweeper);

        Stopwatch elapsed = Stopwatch.StartNew();
        bool finished = await FinishesWithinAsync(sweeper.DisposeAsync().AsTask(), TimeSpan.FromSeconds(30));
        elapsed.Stop();

        TestContext.Progress.WriteLine($"sweeper disposed in {elapsed.ElapsedMilliseconds} ms");

        Assert.IsTrue(finished, "the sweeper's disposal waited for the sweep to run out of retries");
        Assert.Less(elapsed.Elapsed, TimeSpan.FromSeconds(3), "the sweep in progress did not see the cancellation");
        Assert.AreEqual(Volatile.Read(ref sweeper.SweepsStarted), Volatile.Read(ref sweeper.SweepsEnded), "the sweep in progress ended");
    }

    /// <summary>
    /// The shutdown of the whole engine on the last node, with a database open, both sweeps running, one of
    /// them waiting for a leader, and a transaction still open, whose rollback also waits for a leader. The
    /// disposal must end within the 10 s the server gives it to close the databases.
    /// </summary>
    [Test]
    public async Task DisposingTheEngineOfTheLastNode_FinishesWithAnOpenDatabaseAndTransaction()
    {
        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, options: BothSweeps);

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node last = cluster.Nodes[2];
        KvTransaction open = await last.Database!.Transactions.BeginAsync();

        await StopEveryNodeButAsync(cluster, last);
        await WaitForASweepThatWaitsForALeaderAsync(last.Executor.SchemaFreshnessSweeperForTests);

        Stopwatch elapsed = Stopwatch.StartNew();
        bool finished = await FinishesWithinAsync(last.Executor.DisposeAsync().AsTask(), TimeSpan.FromSeconds(60));
        elapsed.Stop();

        TestContext.Progress.WriteLine(
            $"engine disposed in {elapsed.ElapsedMilliseconds} ms, last step '{last.Executor.ShutdownStep}'; the open transaction ended as {open.Status}");

        Assert.IsTrue(finished, $"the engine disposal did not finish within 60 s; it was at '{last.Executor.ShutdownStep}'");
        Assert.Less(elapsed.Elapsed, TimeSpan.FromSeconds(10), "the engine disposal took longer than the server's limit for closing the databases");
        Assert.AreNotEqual(KvTransactionStatus.Active, open.Status, "the shutdown left the open transaction untouched");

        // The node stop comes next in the server's shutdown, with a limit of 5 s.
        Stopwatch nodeStop = Stopwatch.StartNew();
        bool stopped = await FinishesWithinAsync(last.Kahuna.DisposeAsync().AsTask(), TimeSpan.FromSeconds(30));
        TestContext.Progress.WriteLine($"node stopped: {stopped}, in {nodeStop.ElapsedMilliseconds} ms");
    }

    /// <summary>
    /// Leaves <paramref name="last"/> alone the way graceful stops of its peers do: each data partition is
    /// handed to it, then the other nodes go away. <paramref name="last"/> leads every data partition without a
    /// majority until check-quorum steps it down, and then no partition can elect a leader.
    /// </summary>
    private static async Task StopEveryNodeButAsync(InProcessSchemaCluster cluster, InProcessSchemaCluster.Node last)
    {
        IRaft raft = last.Kahuna.Raft;
        string target = raft.GetLocalEndpoint();

        foreach (RaftPartitionRange range in raft.GetPartitionMap())
        {
            int partitionId = range.PartitionId;
            if (partitionId == RaftSystemConfig.SystemPartition || !raft.HostsPartition(partitionId))
                continue;

            Stopwatch waited = Stopwatch.StartNew();
            while (!await raft.AmILeaderQuick(partitionId))
            {
                if (waited.Elapsed > TimeSpan.FromSeconds(30))
                    Assert.Fail($"partition {partitionId} did not move to the last node within 30 s");

                foreach (InProcessSchemaCluster.Node node in cluster.Nodes.Where(n => n.Index != last.Index))
                {
                    if (await node.Kahuna.Raft.AmILeaderQuick(partitionId))
                        await node.Kahuna.Raft.TransferLeadershipAsync(partitionId, target);
                }

                await Task.Delay(100);
            }
        }

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes.Where(n => n.Index != last.Index).ToArray())
            await cluster.KillNodeAsync(node.Index);

        // Until check-quorum steps it down, the last node still leads, and a read waits for a replication
        // that ends on its own when it steps down. The hang starts after that.
        Stopwatch stepDown = Stopwatch.StartNew();
        while (await LeadsADataPartitionAsync(raft))
        {
            if (stepDown.Elapsed > TimeSpan.FromSeconds(60))
                Assert.Fail("check-quorum did not step the last node down within 60 s");

            await Task.Delay(50);
        }

        TestContext.Progress.WriteLine($"the last node stepped down {stepDown.Elapsed.TotalSeconds:F1} s after the peers stopped");
    }

    private static async Task<bool> LeadsADataPartitionAsync(IRaft raft)
    {
        foreach (RaftPartitionRange range in raft.GetPartitionMap())
        {
            if (range.PartitionId != RaftSystemConfig.SystemPartition
                && raft.HostsPartition(range.PartitionId)
                && await raft.AmILeaderQuick(range.PartitionId))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Waits until one sweep has run for two seconds without ending. Called once no node can lead, so a sweep
    /// that runs this long is in the leader wait of its transaction start, which lasts about five minutes.
    /// </summary>
    private static async Task WaitForASweepThatWaitsForALeaderAsync(SchemaFreshnessSweeper sweeper)
    {
        TimeSpan stuckFor = TimeSpan.FromSeconds(2);
        Stopwatch waited = Stopwatch.StartNew();
        int watchedSweep = -1;
        TimeSpan watchedSince = TimeSpan.Zero;

        while (waited.Elapsed < TimeSpan.FromSeconds(60))
        {
            int started = Volatile.Read(ref sweeper.SweepsStarted);
            int ended = Volatile.Read(ref sweeper.SweepsEnded);

            if (started > ended)
            {
                if (started != watchedSweep)
                {
                    watchedSweep = started;
                    watchedSince = waited.Elapsed;
                }
                else if (waited.Elapsed - watchedSince >= stuckFor)
                {
                    TestContext.Progress.WriteLine($"sweep {started} has waited for a leader for {(waited.Elapsed - watchedSince).TotalSeconds:F1} s");
                    return;
                }
            }

            await Task.Delay(50);
        }

        Assert.Fail("no sweep waited for a leader within 60 s of the step-down");
    }

    private static async Task<bool> FinishesWithinAsync(Task task, TimeSpan limit)
    {
        try
        {
            await task.WaitAsync(limit);
            return true;
        }
        catch (TimeoutException) when (!task.IsCompleted)
        {
            return false;
        }
    }
}
