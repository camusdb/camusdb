/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Linq;
using System.Net;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using Kommander.System;

using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// <c>POST /v1/cluster/leave</c> on a node of a three-node cluster. The route refuses a standalone
/// node before consensus is asked; this test shows that the refusal does not reach a cluster node,
/// which has other real voters and still leaves: the removal commits and the survivors drop the node
/// from their roster.
/// </summary>
[TestFixture]
public sealed class TestClusterLeaveRoute
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger =
        sharedLoggerFactory.CreateLogger<ICamusDB>();

    [Test]
    public async Task Leave_OnAClusterNodeWithOtherVoters_CommitsTheRemoval()
    {
        CamusDBOptions options = CamusDBOptions.Default;

        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 1, loggerFactory: sharedLoggerFactory, logger: logger, options: options);

        InProcessSchemaCluster.Node leaver = await NodeThatDoesNotLeadTheSystemPartitionAsync(cluster);
        string endpoint = leaver.Kahuna.Raft.GetLocalEndpoint();

        Assert.That(leaver.Kahuna.IsClusterMode, Is.True);

        JsonResult result = await Controller(leaver, options).Leave();
        ClusterLeaveResponse body = (ClusterLeaveResponse)result.Value!;

        Assert.That(result.StatusCode, Is.EqualTo(StatusCodes.Status200OK), $"{body.Outcome}: {body.Reason}");
        Assert.That(body.Left, Is.True);
        Assert.That(body.Outcome, Is.EqualTo("Committed"));
        Assert.That(body.Retryable, Is.False);

        foreach (InProcessSchemaCluster.Node survivor in cluster.Nodes.Where(node => node != leaver))
        {
            await EventuallyAsync(
                $"{survivor.Kahuna.Raft.GetLocalEndpoint()} to drop {endpoint} from its roster",
                () => survivor.Kahuna.Raft.GetMembership().Members.All(m => m.Endpoint != endpoint));
        }
    }

    /// <summary>A loopback caller with authentication off: the route's own guard lets it through.</summary>
    private static ClusterController Controller(InProcessSchemaCluster.Node node, CamusDBOptions options)
    {
        DefaultHttpContext http = new();
        http.Request.IsHttps = true;
        http.Connection.RemoteIpAddress = IPAddress.Loopback;

        return new ClusterController(node.Executor, new HttpTransactionCoordinator(node.Executor), logger, options, node.Kahuna)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    /// <summary>
    /// A node that does not lead the system partition, once the cluster has elected a leader. The removal of
    /// a follower commits without a leadership change, which keeps the test on the route's own behavior.
    /// </summary>
    private static async Task<InProcessSchemaCluster.Node> NodeThatDoesNotLeadTheSystemPartitionAsync(InProcessSchemaCluster cluster)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (Environment.TickCount64 < deadline)
        {
            InProcessSchemaCluster.Node? leader = null;

            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                if (await node.Kahuna.Raft.AmILeaderQuick(RaftSystemConfig.SystemPartition))
                    leader = node;
            }

            if (leader is not null)
                return cluster.Nodes.First(node => node != leader);

            await Task.Delay(100);
        }

        throw new AssertionException("no node leads the system partition");
    }

    private static async Task EventuallyAsync(string what, Func<bool> done)
    {
        long deadline = Environment.TickCount64 + 30_000;

        while (Environment.TickCount64 < deadline)
        {
            if (done())
                return;

            await Task.Delay(100);
        }

        throw new AssertionException($"Timed out waiting for {what}");
    }
}
