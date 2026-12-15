/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Net;
using System.Text.Json;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The dashboard's node resources endpoint under authentication. It serves the body of
/// <c>GET /v1/admin/stats</c> to the same accounts: a superuser, or an account with MONITOR, which
/// every other privileged dashboard panel refuses.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardNodeStats : BaseTest
{
    /// <summary>A watermark no physical volume satisfies, so the real probe always reports "below".</summary>
    private const long AboveAnyDisk = long.MaxValue;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "dashboard-node-stats-key-padded-to-the-32-byte-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    /// <summary>Root, an account with no grants (<c>plain</c>) and an account holding MONITOR (<c>mon</c>).</summary>
    private async Task<(CommandExecutor ex, string root, string plain, string mon)> SetupAsync()
    {
        CommandExecutor ex = CreateCommandExecutor(Options);

        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        string root = (await ex.LoginAsync("root", "root-pw")).Token;

        foreach (string sql in new[]
        {
            "CREATE USER plain IDENTIFIED BY 'plain-pw'",
            "CREATE USER mon IDENTIFIED BY 'mon-pw'",
            "GRANT MONITOR ON *.* TO mon",
        })
        {
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(
                txnState: null!, database: "", sql: sql, parameters: null, principal: await ex.ResolvePrincipalAsync(root)));
        }

        return (ex, root, (await ex.LoginAsync("plain", "plain-pw")).Token, (await ex.LoginAsync("mon", "mon-pw")).Token);
    }

    private static ControllerContext Request(string? bearer)
    {
        DefaultHttpContext http = new();
        http.Request.IsHttps = true;
        http.Request.Host = new HostString("localhost:5095");
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        if (bearer is not null)
            http.Request.Headers.Authorization = $"Bearer {bearer}";
        return new ControllerContext { HttpContext = http };
    }

    private DashboardController Dashboard(CommandExecutor ex, NodeStatsCollector collector, string? bearer, CamusDBOptions? options = null)
    {
        CamusDBOptions effective = options ?? Options;
        return new DashboardController(ex, new HttpTransactionCoordinator(ex), logger, effective, TestNode!,
            new ForegroundRequestGauge(), new PreparedStatementRegistry(effective), collector)
        {
            ControllerContext = Request(bearer),
        };
    }

    [Test]
    public async Task ASuperuserAndAMonitorAccountAreServed()
    {
        (CommandExecutor ex, string root, _, string mon) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);

        foreach (string token in new[] { root, mon })
        {
            JsonResult result = (JsonResult)await Dashboard(ex, collector, token).GetNodeStats();

            Assert.IsNull(result.StatusCode, "200");
            AdminStatsResponse body = (AdminStatsResponse)result.Value!;
            Assert.AreEqual("ok", body.Status);
            Assert.AreEqual(NodeStatsTestFactory.Version, body.Node!.Version);
            Assert.AreEqual(DiskVolumeStats.DataRole, body.Disks![0].Role);
            Assert.Greater(body.Disks[0].TotalBytes, 0);
            Assert.AreEqual(Environment.ProcessorCount, body.Cpu!.ProcessorCount);
            Assert.Greater(body.Memory!.ProcessWorkingSetBytes, 0);
            Assert.IsNotNull(body.Errors);
        }
    }

    [Test]
    public async Task AnAccountWithoutMonitorIsRefused()
    {
        (CommandExecutor ex, _, string plain, _) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);

        JsonResult refused = (JsonResult)await Dashboard(ex, collector, plain).GetNodeStats();

        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);
    }

    /// <summary>
    /// Cluster scope has the bar of node scope. The peers do not check the caller, so a refusal has to
    /// come from this node and before any peer is asked.
    /// </summary>
    [Test]
    public async Task ClusterScopeServesAMonitorAccountAndRefusesOthers()
    {
        (CommandExecutor ex, _, string plain, string mon) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);

        DashboardClusterNodeStatsResponse body = (DashboardClusterNodeStatsResponse)
            ((JsonResult)await Dashboard(ex, collector, mon).GetNodeStats("cluster")).Value!;

        Assert.AreEqual(TestNode!.Raft.GetLocalEndpoint(), body.Node);
        Assert.AreEqual(1, body.Members.Count, "a standalone node has no peers");
        Assert.AreEqual(body.Node, body.Members[0].Endpoint);
        Assert.IsNull(body.Members[0].Error);
        Assert.Greater(body.Members[0].Stats!.Disks[0].TotalBytes, 0);

        JsonResult refused = (JsonResult)await Dashboard(ex, collector, plain).GetNodeStats("cluster");
        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);

        JsonResult unknown = (JsonResult)await Dashboard(ex, collector, mon).GetNodeStats("rack");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)unknown.Value!).Code);
    }

    /// <summary>
    /// A MONITOR account reads the node stats, and the summary's flag tells the page so: the flag covers
    /// every holder of MONITOR, as the node stats route does.
    /// </summary>
    [Test]
    public async Task AMonitorAccountIsServed_AndTheSummaryFlagSaysSo()
    {
        (CommandExecutor ex, _, _, string mon) = await SetupAsync();
        DashboardController controller = Dashboard(ex, NodeStatsTestFactory.Create(ex, TestNode!), mon);

        DashboardSummaryResponse summary = (DashboardSummaryResponse)((JsonResult)await controller.GetSummary()).Value!;

        Assert.IsTrue(summary.CanReadPrivileged);
        Assert.IsInstanceOf<AdminStatsResponse>(((JsonResult)await controller.GetNodeStats()).Value);
    }

    /// <summary>
    /// The summary answers every signed-in account, because the page cannot start without it. An
    /// account that is not a superuser and holds no MONITOR gets its own name, the page's settings and
    /// the readiness bits the health probe gives anyone, and none of the node's own fields: the data
    /// directory names a filesystem path, the endpoint and role are the node's Raft identity, and the
    /// counters include other users' work.
    /// </summary>
    [Test]
    public async Task TheSummaryNamesTheNodeOnlyToASuperuserOrAMonitorAccount()
    {
        (CommandExecutor ex, string root, string plain, string mon) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);

        DashboardSummaryResponse narrow = (DashboardSummaryResponse)((JsonResult)await Dashboard(ex, collector, plain).GetSummary()).Value!;

        Assert.AreEqual("ok", narrow.Status);
        Assert.AreEqual("plain", narrow.SignedInAs);
        Assert.IsTrue(narrow.AuthenticationEnabled);
        Assert.IsFalse(narrow.CanReadPrivileged);
        Assert.Greater(narrow.RefreshSeconds, 0);
        Assert.IsTrue(narrow.Initialized, "the readiness bits are public through the health probe");

        Assert.IsNull(narrow.DataDirectory);
        Assert.IsNull(narrow.LocalEndpoint);
        Assert.IsNull(narrow.LocalRole);
        Assert.IsNull(narrow.HostedPartitions);
        Assert.IsNull(narrow.ClusterMode);
        Assert.IsNull(narrow.Version);
        Assert.IsNull(narrow.UptimeSeconds);
        Assert.IsNull(narrow.InFlightRequests);
        Assert.IsNull(narrow.ActiveTransactions);
        Assert.IsNull(narrow.PreparedStatements);
        Assert.IsNull(narrow.PreparedStatementBytes);

        foreach ((string name, string token) in new[] { ("root", root), ("mon", mon) })
        {
            DashboardSummaryResponse full = (DashboardSummaryResponse)((JsonResult)await Dashboard(ex, collector, token).GetSummary()).Value!;

            Assert.IsTrue(full.CanReadPrivileged, name);
            Assert.AreEqual(Options.DataDirectory ?? "", full.DataDirectory, name);
            Assert.IsNotNull(full.Version, name);
            Assert.IsNotNull(full.UptimeSeconds, name);
            Assert.IsNotNull(full.InFlightRequests, name);
            Assert.IsNotNull(full.ClusterMode, name);
        }
    }

    /// <summary>
    /// The slow-query view decides the privilege before it looks at whether the log is on. Otherwise an
    /// account the statement refuses learns that the log is off, and so that its heavy statements will
    /// not be recorded. The log is off in this fixture.
    /// </summary>
    [Test]
    public async Task TheSlowQueryViewRefusesAnAccountWithoutMonitor_WhileTheLogIsOff()
    {
        (CommandExecutor ex, string root, string plain, string mon) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);
        Assert.IsFalse(Options.SlowQueryLogEnabled, "the fixture runs with the log off");

        JsonResult refused = (JsonResult)await Dashboard(ex, collector, plain).GetSlowQueries();
        Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);

        foreach (string token in new[] { root, mon })
        {
            DashboardSlowQueriesResponse body = (DashboardSlowQueriesResponse)((JsonResult)await Dashboard(ex, collector, token).GetSlowQueries()).Value!;
            Assert.IsFalse(body.LogEnabled);
        }
    }

    /// <summary>
    /// Both routes return one set of fields. The values that move between two calls (time, working set,
    /// free space) are left out of the comparison.
    /// </summary>
    [Test]
    public async Task TheBodyHasTheFieldsOfTheAdminRoute()
    {
        (CommandExecutor ex, string root, _, _) = await SetupAsync();
        NodeStatsCollector collector = NodeStatsTestFactory.Create(ex, TestNode!);

        AdminStatsController admin = new(ex, new HttpTransactionCoordinator(ex), logger, Options, collector)
        {
            ControllerContext = Request(root),
        };

        JsonElement fromAdmin = Serialize((await admin.GetStats()).Value!);
        JsonElement fromDashboard = Serialize(((JsonResult)await Dashboard(ex, collector, root).GetNodeStats()).Value!);

        CollectionAssert.AreEqual(Paths(fromAdmin), Paths(fromDashboard));

        // The names the page's script reads.
        JsonElement disk = fromDashboard.GetProperty("disks")[0];
        foreach (string name in new[] { "role", "path", "totalBytes", "availableBytes", "usedBytes", "minFreeDiskBytes", "belowWatermark", "engineBytes" })
            Assert.IsTrue(disk.TryGetProperty(name, out _), name);

        JsonElement cpu = fromDashboard.GetProperty("cpu");
        foreach (string name in new[] { "processCpuPercent", "processCpuWindowMs", "processorCount", "loadAverage1m", "loadAverage5m", "loadAverage15m" })
            Assert.IsTrue(cpu.TryGetProperty(name, out _), name);

        JsonElement memory = fromDashboard.GetProperty("memory");
        foreach (string name in new[] { "processWorkingSetBytes", "gcHeapBytes", "gcMemoryLimitBytes", "hostTotalBytes" })
            Assert.IsTrue(memory.TryGetProperty(name, out _), name);
    }

    /// <summary>The blocked state on the page comes from this flag, which is the write gate's own answer.</summary>
    [Test]
    public async Task ANodeUnderItsWatermarkReportsIt()
    {
        CamusDBOptions open = Options with { AuthenticationEnabled = false, MinFreeDiskBytes = AboveAnyDisk };
        CommandExecutor ex = CreateCommandExecutor(open);

        JsonResult result = (JsonResult)await Dashboard(ex, NodeStatsTestFactory.Create(ex, TestNode!), bearer: null, open).GetNodeStats();
        DiskVolumeStats data = ((AdminStatsResponse)result.Value!).Disks![0];

        Assert.IsTrue(data.BelowWatermark);
        Assert.AreEqual(AboveAnyDisk, data.MinFreeDiskBytes);
    }

    private static JsonElement Serialize(object body) =>
        JsonSerializer.SerializeToElement(body, body.GetType(), new JsonSerializerOptions(JsonSerializerDefaults.Web));

    /// <summary>Every property path of an object, in order, without its values.</summary>
    private static System.Collections.Generic.List<string> Paths(JsonElement element, string prefix = "")
    {
        System.Collections.Generic.List<string> paths = new();

        if (element.ValueKind == JsonValueKind.Object)
        {
            foreach (JsonProperty property in element.EnumerateObject())
            {
                paths.Add(prefix + property.Name);
                paths.AddRange(Paths(property.Value, prefix + property.Name + "."));
            }
        }
        else if (element.ValueKind == JsonValueKind.Array)
        {
            foreach (JsonElement item in element.EnumerateArray())
                paths.AddRange(Paths(item, prefix + "[]."));
        }

        return paths;
    }
}
