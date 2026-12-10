/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Middleware;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The dashboard's connections endpoint: which connections it lists, the flag on the caller's own one,
/// the counts, the order and the cap. One test runs it behind a real web server, because the flag
/// comes from the host's connection tracking and a controller alone has none. The cluster scope is
/// covered in <c>TestQueryActivityCluster</c>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardConnections : BaseTest
{
    private const int RowCap = 200;

    private StatementOrigin? originBefore;

    [SetUp]
    public void KeepOrigin() => originBefore = StatementOrigin.Current;

    [TearDown]
    public void RestoreOrigin() => StatementOrigin.Current = originBefore;

    private DashboardController Dashboard(CommandExecutor executor, CamusDBOptions options, Principal? principal = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.Host = new HostString("localhost:5095");
        http.Request.IsHttps = principal is not null;
        if (principal is not null)
            http.Items["camus.principal"] = principal;

        return new DashboardController(executor, new HttpTransactionCoordinator(executor), logger, options, TestNode!,
            new ForegroundRequestGauge(), new PreparedStatementRegistry(options), NodeStatsTestFactory.Create(executor, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private static T Payload<T>(IActionResult result) where T : class => (T)((JsonResult)result).Value!;

    /// <summary>
    /// Reads the list as a request that arrived on <paramref name="connection"/>. The origin is set in
    /// this method, so it does not reach the caller.
    /// </summary>
    private async Task<DashboardConnectionsResponse> ReadOnAsync(
        ClientConnection connection, CommandExecutor executor, CamusDBOptions options, Principal? principal = null)
    {
        StatementOrigin.Current = connection.OriginFor("http");
        return Payload<DashboardConnectionsResponse>(await Dashboard(executor, options, principal).GetConnections());
    }

    /// <summary>Starts a SELECT on <paramref name="connection"/> and leaves it running until the cursor is disposed.</summary>
    private static async Task<IAsyncEnumerator<QueryResultRow>> HoldSelectOnAsync(ClientConnection connection, CommandExecutor executor, string db)
    {
        StatementOrigin.Current = connection.OriginFor("grpc");

        (_, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, "SELECT 1", null));

        IAsyncEnumerator<QueryResultRow> cursor = rows.GetAsyncEnumerator();
        Assert.IsTrue(await cursor.MoveNextAsync());
        return cursor;
    }

    /// <summary>
    /// The read of the list is a running statement on the caller's connection. It must not count, or
    /// the page's own connection would show one active statement forever and sort above idle clients.
    /// </summary>
    [Test]
    public async Task OwnConnection_IsFlagged_AndDoesNotCountItsOwnPoll()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        ClientConnectionRegistry registry = executor.QueryActivity.Connections;

        ClientConnection page = registry.Open("page", "127.0.0.1");
        ClientConnection busy = registry.Open("busy", "192.0.2.10");
        ClientConnection quiet = registry.Open("quiet", "192.0.2.11");
        IAsyncEnumerator<QueryResultRow> held = await HoldSelectOnAsync(busy, executor, db);

        DashboardConnectionsResponse response = await ReadOnAsync(page, executor, Options);

        Assert.AreEqual("node", response.Scope);
        Assert.AreEqual("all", response.Rows);
        Assert.IsTrue(response.StatementsCounted);
        Assert.AreEqual(3, response.Clients);
        Assert.AreEqual(0, response.Peers);

        List<DashboardConnectionRow> rows = response.Connections.Rows;
        CollectionAssert.AreEqual(new[] { busy.Id, quiet.Id, page.Id }, rows.Select(r => r.ConnectionId));
        Assert.AreEqual(1, rows[0].ActiveStatements);
        Assert.AreEqual("192.0.2.10", rows[0].ClientAddress);

        DashboardConnectionRow own = rows.Single(r => r.CarriedThisRequest);
        Assert.AreEqual(page.Id, own.ConnectionId);
        Assert.AreEqual(0, own.ActiveStatements);

        // The link between the two tabs: the statement names the connection by the same id.
        DashboardActivityResponse activity = Payload<DashboardActivityResponse>(await Dashboard(executor, Options).GetActivity());
        Assert.AreEqual(1, activity.Statements.Rows.Count(r => r.ConnectionId == busy.Id));

        await held.DisposeAsync();
    }

    /// <summary>A second statement on the page's own connection is real work and stays in its count.</summary>
    [Test]
    public async Task OwnConnection_StillCountsItsOtherStatements()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        ClientConnection shared = executor.QueryActivity.Connections.Open("shared", "127.0.0.1");
        IAsyncEnumerator<QueryResultRow> held = await HoldSelectOnAsync(shared, executor, db);

        DashboardConnectionRow own = (await ReadOnAsync(shared, executor, Options)).Connections.Rows.Single();

        Assert.IsTrue(own.CarriedThisRequest);
        Assert.AreEqual(1, own.ActiveStatements);

        await held.DisposeAsync();
    }

    /// <summary>
    /// The connections do not depend on the statement list. With that list off no statement is counted,
    /// and the response says so, because a plain 0 would read as "nothing runs here".
    /// </summary>
    [Test]
    public async Task StatementListOff_StillListsConnections_AndSaysStatementsAreNotCounted()
    {
        CamusDBOptions off = Options with { QueryActivityEnabled = false };
        (string db, _, CommandExecutor executor) = await CreateDatabase(off);
        ClientConnection page = executor.QueryActivity.Connections.Open("page", "127.0.0.1");
        ClientConnection busy = executor.QueryActivity.Connections.Open("busy", "192.0.2.10");
        IAsyncEnumerator<QueryResultRow> held = await HoldSelectOnAsync(busy, executor, db);

        DashboardConnectionsResponse response = await ReadOnAsync(page, executor, off);

        Assert.IsFalse(response.StatementsCounted);
        Assert.AreEqual(2, response.Clients);
        Assert.IsTrue(response.Connections.Rows.All(r => r.ActiveStatements == 0));
        Assert.AreEqual(page.Id, response.Connections.Rows.Single(r => r.CarriedThisRequest).ConnectionId);

        await held.DisposeAsync();
    }

    [Test]
    public async Task UnknownScope_IsRefused()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();

        JsonResult refused = (JsonResult)await Dashboard(executor, Options).GetConnections("everything");

        Assert.AreEqual(StatusCodes.Status400BadRequest, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)refused.Value!).Code);
    }

    /// <summary>
    /// The page hides the node-to-node connections by default, so they never take the place of a client
    /// under the cap, however long they are idle. The counts cover what the cap drops.
    /// </summary>
    [Test]
    public void Cap_KeepsClientsBeforeNodeToNodeConnections()
    {
        List<DashboardConnectionRow> rows = [];
        for (int i = 0; i < 150; i++)
            rows.Add(new DashboardConnectionRow { ConnectionId = "p" + i, Kind = "peer", IdleMs = 1_000_000 + i, ActiveStatements = 5 });
        for (int i = 0; i < 120; i++)
            rows.Add(new DashboardConnectionRow { ConnectionId = "c" + i, Kind = "client", IdleMs = i });
        rows.Add(new DashboardConnectionRow { ConnectionId = "busy", Kind = "client", IdleMs = 0, ActiveStatements = 2 });
        rows.Add(new DashboardConnectionRow { Node = "n3:1", Error = "No answer within 2000 ms" });

        DashboardConnectionsResponse response = new();
        DashboardController.FillConnections(response, rows);

        Assert.AreEqual(121, response.Clients);
        Assert.AreEqual(150, response.Peers);
        Assert.AreEqual(RowCap, response.Connections.Rows.Count);
        Assert.AreEqual(272 - RowCap, response.Connections.Omitted);

        List<DashboardConnectionRow> listed = response.Connections.Rows;
        Assert.AreEqual("n3:1", listed[0].Node, "the row that says a node did not answer comes first");
        Assert.AreEqual("busy", listed[1].ConnectionId);
        Assert.AreEqual("c119", listed[2].ConnectionId, "then the longest idle client");
        Assert.AreEqual(121, listed.Count(r => r.Kind == "client"), "every client is listed");
        Assert.AreEqual("p149", listed[122].ConnectionId, "the node-to-node connections fill the rest");
    }

    /// <summary>
    /// The endpoint behind a real web server with the host's connection tracking: clients that leave
    /// their connection open are listed by address with a growing idle time, a connection that called
    /// an internal route is a node-to-node one, and the connection that carried the request is flagged.
    /// </summary>
    [Test]
    public async Task BehindTheWebServer_IdleClientsAreListed_AndTheCallersConnectionIsFlagged()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();

        WebApplicationBuilder builder = WebApplication.CreateSlimBuilder();
        builder.Logging.ClearProviders();
        builder.WebHost.ConfigureKestrel(kestrel =>
            kestrel.Listen(IPAddress.Loopback, 0, listen => ClientActivityMiddleware.UseClientConnectionTracking(listen)));
        builder.Services.AddSingleton(executor);

        await using WebApplication app = builder.Build();
        app.UseMiddleware<ClientActivityMiddleware>();
        app.MapGet("/v1/dashboard/connections", async (HttpContext http) =>
        {
            DashboardController controller = Dashboard(executor, Options);
            controller.ControllerContext = new ControllerContext { HttpContext = http };
            return Results.Json(((JsonResult)await controller.GetConnections()).Value);
        });
        app.MapGet("/ping", () => "pong");
        app.MapGet("/internal/ping", () => "pong");
        await app.StartAsync();

        string address = app.Urls.Single();
        using HttpClient page = new() { BaseAddress = new Uri(address) };
        using HttpClient leaky = new() { BaseAddress = new Uri(address) };
        using HttpClient node = new() { BaseAddress = new Uri(address) };

        Assert.AreEqual("pong", await leaky.GetStringAsync("/ping"));
        Assert.AreEqual("pong", await node.GetStringAsync("/internal/ping"));

        DashboardConnectionsResponse first = (await page.GetFromJsonAsync<DashboardConnectionsResponse>("/v1/dashboard/connections"))!;
        await Task.Delay(60);
        DashboardConnectionsResponse second = (await page.GetFromJsonAsync<DashboardConnectionsResponse>("/v1/dashboard/connections"))!;

        Assert.AreEqual(2, second.Clients);
        Assert.AreEqual(1, second.Peers);

        DashboardConnectionRow own = second.Connections.Rows.Single(r => r.CarriedThisRequest);
        Assert.AreEqual(first.Connections.Rows.Single(r => r.CarriedThisRequest).ConnectionId, own.ConnectionId);
        Assert.AreEqual(0, own.ActiveStatements);
        Assert.AreEqual(2, own.Requests);

        DashboardConnectionRow idle = second.Connections.Rows.Single(r => r.Kind == "client" && !r.CarriedThisRequest);
        Assert.AreEqual("127.0.0.1", idle.ClientAddress);
        Assert.AreEqual("HTTP/1.1", idle.Protocol);
        Assert.AreEqual(1, idle.Requests);
        Assert.Greater(idle.IdleMs!.Value, first.Connections.Rows.Single(r => r.ConnectionId == idle.ConnectionId).IdleMs!.Value);

        await app.StopAsync();
    }
}

/// <summary>
/// The connections endpoint with authentication on: a user who is not a superuser sees the connections
/// whose last statement was theirs, and the response says the rows are their own.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDashboardConnectionsPrivileges : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = "test-key-padded-to-meet-the-32-byte-secret-floor",
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-pw",
    };

    private static async Task<Principal> Login(CommandExecutor ex, string user, string password)
        => await ex.ResolvePrincipalAsync((await ex.LoginAsync(user, password)).Token);

    private async Task<DashboardConnectionsResponse> ReadAsync(CommandExecutor ex, ClientConnection connection, Principal principal)
    {
        StatementOrigin.Current = connection.OriginFor("http");

        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.IsHttps = true;
        http.Items["camus.principal"] = principal;

        DashboardController controller = new(ex, new HttpTransactionCoordinator(ex), logger, Options, TestNode!,
            new ForegroundRequestGauge(), new PreparedStatementRegistry(Options), NodeStatsTestFactory.Create(ex, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };

        return (DashboardConnectionsResponse)((JsonResult)await controller.GetConnections()).Value!;
    }

    [Test]
    public async Task UsersSeeOnlyTheirOwnConnections()
    {
        CommandExecutor ex = CreateCommandExecutor();
        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        foreach (string user in new[] { "alice", "bob" })
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(null!, "", $"CREATE USER {user} IDENTIFIED BY '{user}-password-1'", null, root));

        Principal alice = await Login(ex, "alice", "alice-password-1");
        Principal bob = await Login(ex, "bob", "bob-password-1");

        ClientConnectionRegistry registry = ex.QueryActivity.Connections;
        ClientConnection ofAlice = registry.Open("alice", "192.0.2.1");
        ClientConnection ofBob = registry.Open("bob", "192.0.2.2");
        ClientConnection ofRoot = registry.Open("root", "192.0.2.3");
        ClientConnection noUser = registry.Open("nobody", "192.0.2.4");

        DashboardConnectionsResponse asAlice = await ReadAsync(ex, ofAlice, alice);
        Assert.AreEqual("own", asAlice.Rows);
        Assert.AreEqual(1, asAlice.Clients, "the counts cover only what the caller may see");
        Assert.AreEqual(ofAlice.Id, asAlice.Connections.Rows.Single().ConnectionId);
        Assert.AreEqual("alice", asAlice.Connections.Rows.Single().User);
        Assert.IsTrue(asAlice.Connections.Rows.Single().CarriedThisRequest);

        DashboardConnectionsResponse asBob = await ReadAsync(ex, ofBob, bob);
        Assert.AreEqual(ofBob.Id, asBob.Connections.Rows.Single().ConnectionId, "bob does not see alice's connection");

        DashboardConnectionsResponse asRoot = await ReadAsync(ex, ofRoot, root);
        Assert.AreEqual("all", asRoot.Rows);
        CollectionAssert.AreEquivalent(
            new[] { ofAlice.Id, ofBob.Id, ofRoot.Id, noUser.Id },
            asRoot.Connections.Rows.Select(r => r.ConnectionId));
    }

    /// <summary>A holder of MONITOR sees every connection, as <c>SHOW CONNECTIONS</c> gives it every row.</summary>
    [Test]
    public async Task AMonitorAccountSeesEveryConnection()
    {
        CommandExecutor ex = CreateCommandExecutor();
        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        foreach (string sql in new[] { "CREATE USER alice IDENTIFIED BY 'alice-password-1'", "CREATE USER mon IDENTIFIED BY 'mon-password-1'", "GRANT MONITOR ON *.* TO mon" })
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(null!, "", sql, null, root));

        Principal mon = await Login(ex, "mon", "mon-password-1");

        ClientConnectionRegistry registry = ex.QueryActivity.Connections;
        ClientConnection ofAlice = registry.Open("alice", "192.0.2.1");
        ClientConnection ofMon = registry.Open("mon", "192.0.2.2");

        DashboardConnectionsResponse asMon = await ReadAsync(ex, ofMon, mon);
        Assert.AreEqual("all", asMon.Rows);
        CollectionAssert.AreEquivalent(new[] { ofAlice.Id, ofMon.Id }, asMon.Connections.Rows.Select(r => r.ConnectionId));
    }
}
