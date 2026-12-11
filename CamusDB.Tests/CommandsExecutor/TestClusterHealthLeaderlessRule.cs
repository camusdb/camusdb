/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using CamusDB.App.Controllers;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The readiness rule for hosted partitions without a reachable leader. The node is not ready when the
/// system partition is leaderless, or when more than half of the partitions it hosts are, the system
/// partition counted. Fewer leaderless partitions leave readiness alone, so one partition with no
/// leader anywhere does not take every replica of it out of a load balancer. The in-process cluster
/// test of a node whose two peers stopped covers how the probe reads the statuses from Kommander.
/// </summary>
[TestFixture]
internal sealed class TestClusterHealthLeaderlessRule
{
    [Test]
    public void NoLeaderlessPartition_KeepsTheNodeReady()
    {
        Assert.IsFalse(ClusterController.LeaderlessPartitionsBlockReadiness(false, 0, 5));
    }

    [Test]
    public void NoHostedPartition_KeepsTheNodeReady()
    {
        Assert.IsFalse(ClusterController.LeaderlessPartitionsBlockReadiness(false, 0, 0));
    }

    [Test]
    public void OneLeaderlessDataPartitionOutOfSeveral_KeepsTheNodeReady()
    {
        // The system partition plus four data partitions, one of which has no leader.
        Assert.IsFalse(ClusterController.LeaderlessPartitionsBlockReadiness(false, 1, 5));
    }

    [Test]
    public void ExactlyHalfLeaderless_KeepsTheNodeReady()
    {
        Assert.IsFalse(ClusterController.LeaderlessPartitionsBlockReadiness(false, 2, 4));
    }

    [Test]
    public void MoreThanHalfLeaderless_MakesTheNodeNotReady()
    {
        Assert.IsTrue(ClusterController.LeaderlessPartitionsBlockReadiness(false, 3, 5));
    }

    [Test]
    public void LeaderlessSystemPartitionAlone_MakesTheNodeNotReady()
    {
        // Only the system partition is leaderless; every data partition has a leader.
        Assert.IsTrue(ClusterController.LeaderlessPartitionsBlockReadiness(true, 1, 5));
    }

    [Test]
    public void OnlyTheSystemPartitionHostedAndLeaderless_MakesTheNodeNotReady()
    {
        Assert.IsTrue(ClusterController.LeaderlessPartitionsBlockReadiness(true, 1, 1));
    }
}
