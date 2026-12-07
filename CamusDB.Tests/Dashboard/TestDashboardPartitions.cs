/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The dashboard's partitions endpoint on a standalone node, and the order, the counts and the cap of
/// its answer. An unknown value must stay null all the way to the page, because a 0 in its place reads as
/// a follower that has caught up. The follower columns on a real cluster are covered in
/// <c>TestQueryActivityCluster</c>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardPartitions : BaseTest
{
    private const int RowCap = 200;

    private DashboardController Dashboard(CommandExecutor executor, CamusDBOptions options, Principal? principal = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.Host = new HostString("localhost:5095");
        if (principal is not null)
            http.Items["camus.principal"] = principal;

        return new DashboardController(executor, new HttpTransactionCoordinator(executor), logger, options, TestNode!,
            new ForegroundRequestGauge(), new PreparedStatementRegistry(options), NodeStatsTestFactory.Create(executor, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private static DashboardPartitionRow Partition(
        long id, bool led = false, string? leader = "peer:1", long? lag = null, long? stalled = null) =>
        new(id, Kind: "data", State: "active", Routing: "hash_range", HashStart: 0, HashEnd: 1, Generation: 1,
            Leader: leader, LeaderSource: leader is null ? null : "local", LeaderIsLocal: led, HostedLocally: true,
            Term: 1, CommitIndex: 1, ReplicationFactor: 0, Voters: "", Learners: "", Removing: "", AwaitingPlacement: false,
            LogOpsPerSecond: 0, WalQueueDepth: 0, CommitWaitMs: 0, MaxFollowerLag: lag, StalledFollowers: stalled);

    /// <summary>
    /// A standalone node leads every partition and has no follower, so the lag is unknown and not 0.
    /// The rows are the ones of the SQL statement.
    /// </summary>
    [Test]
    public async Task AStandaloneNodeLeadsEveryPartitionAndReportsNoLag()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();

        JsonResult result = (JsonResult)await Dashboard(executor, Options).GetPartitions();
        Assert.IsNull(result.StatusCode, "200");
        DashboardPartitionsResponse body = (DashboardPartitionsResponse)result.Value!;

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: "SHOW PARTITIONS", parameters: null));

        List<long> expected = [];
        await foreach (QueryResultRow row in cursor)
            expected.Add(row.Row["partition_id"].LongValue);

        CollectionAssert.AreEqual(expected, body.Rows.Select(row => row.Id));
        Assert.AreEqual("system", body.Rows[0].Kind);

        Assert.IsFalse(body.ClusterMode);
        Assert.AreEqual(TestNode!.Raft.GetLocalEndpoint(), body.Node);
        Assert.AreEqual((expected.Count, expected.Count, 0, 0), (body.Partitions, body.Led, body.UnknownLeader, body.Omitted));

        foreach (DashboardPartitionRow row in body.Rows)
        {
            Assert.IsTrue(row.LeaderIsLocal, $"partition {row.Id}");
            Assert.IsNull(row.MaxFollowerLag, $"partition {row.Id}");
            Assert.AreEqual(0, row.StalledFollowers, $"partition {row.Id}");
        }
    }

    /// <summary>The system partition has no hash range, no generation and no term. Each stays null.</summary>
    [Test]
    public async Task ValuesThatDoNotApplyToTheSystemPartitionStayNull()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();

        DashboardPartitionsResponse body =
            (DashboardPartitionsResponse)((JsonResult)await Dashboard(executor, Options).GetPartitions()).Value!;
        DashboardPartitionRow system = body.Rows.Single(row => row.Id == 0);

        Assert.IsNull(system.Routing);
        Assert.IsNull(system.HashStart);
        Assert.IsNull(system.HashEnd);
        Assert.IsNull(system.Generation);
        Assert.IsNull(system.Term);
    }

    [Test]
    public void StalledFollowersComeFirstThenLagAndUnknownComesAfterZero()
    {
        DashboardPartitionsResponse body = DashboardController.PartitionsResponseOf(
        [
            Partition(1),
            Partition(2, led: true, lag: 0, stalled: 0),
            Partition(3, led: true, lag: null, stalled: 0),
            Partition(4, led: true, lag: 900, stalled: 0),
            Partition(5, led: true, lag: 5, stalled: 1),
            Partition(0, leader: null),
        ], "node:1", clusterMode: true);

        CollectionAssert.AreEqual(new long[] { 5, 4, 2, 3, 0, 1 }, body.Rows.Select(row => row.Id));
        Assert.AreEqual((6, 4, 1), (body.Partitions, body.Led, body.UnknownLeader));
    }

    [Test]
    public void TheCapKeepsTheWorstPartitionsAndTheCountsCoverTheRest()
    {
        List<DashboardPartitionRow> rows = Enumerable.Range(0, RowCap + 10)
            .Select(id => Partition(id, led: true, lag: id, stalled: 0))
            .Append(Partition(RowCap + 10, leader: null))
            .ToList();

        DashboardPartitionsResponse body = DashboardController.PartitionsResponseOf(rows, "node:1", clusterMode: true);

        Assert.AreEqual(RowCap, body.Rows.Count);
        Assert.AreEqual(11, body.Omitted);
        Assert.AreEqual(RowCap + 11, body.Partitions);
        Assert.AreEqual(RowCap + 10, body.Led);
        Assert.AreEqual(1, body.UnknownLeader, "the partition with no known leader is below the cap and still counted");
        Assert.AreEqual(RowCap + 9, body.Rows[0].MaxFollowerLag);
    }

    [Test]
    public async Task ANonSuperuserIsRefused()
    {
        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };
        (_, _, CommandExecutor executor) = await CreateDatabase(guarded);

        Principal reader = new("dash_reader", isSuperuser: false, grants: []);
        JsonResult refused = (JsonResult)await Dashboard(executor, guarded, reader).GetPartitions();

        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);
    }
}
