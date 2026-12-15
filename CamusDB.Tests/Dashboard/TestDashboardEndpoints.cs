/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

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
using CamusDB.Core.Transactions;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The dashboard endpoints, driven as actions against a real engine.
///
/// <para>Two properties are worth more than the payload shapes. First, <b>no panel may have a side
/// effect</b>: the page polls on a timer and every open tab multiplies one poll, so an endpoint that
/// opens a transaction, or that loads a database descriptor to describe it, would change the very
/// node it reports on. Second, <b>a refused panel must degrade rather than fail the page</b>.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public class TestDashboardEndpoints : BaseTest
{
    /// <summary>
    /// Builds the controller with a remote address, so the loopback rule is exercised as written
    /// rather than bypassed by a null <c>HttpContext</c>.
    /// </summary>
    private DashboardController CreateController(
        CommandExecutor executor,
        CamusDBOptions options,
        IPAddress? remote = null,
        ForegroundRequestGauge? gauge = null,
        HttpTransactionCoordinator? coordinator = null,
        HostString? host = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = remote ?? IPAddress.Loopback;
        http.Request.Host = host ?? new HostString("localhost:5095");

        DashboardController controller = new(
            executor,
            coordinator ?? new HttpTransactionCoordinator(executor),
            logger,
            options,
            TestNode!,
            gauge ?? new ForegroundRequestGauge(),
            new PreparedStatementRegistry(options),
            NodeStatsTestFactory.Create(executor, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };

        return controller;
    }

    private static T Payload<T>(IActionResult result) where T : class
    {
        JsonResult json = (JsonResult)result;
        return (T)json.Value!;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Slow queries
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// A node with the log off must say so, rather than answering with an empty list. The two look
    /// identical to a reader, and "no slow statements" is the opposite conclusion from "not
    /// recording".
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SlowQueriesReportsTheLogAsDisabledRatherThanEmpty()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        DashboardController controller = CreateController(executor, Options);
        DashboardSlowQueriesResponse body =
            Payload<DashboardSlowQueriesResponse>(await controller.GetSlowQueries());

        Assert.AreEqual("ok", body.Status);
        Assert.IsFalse(body.LogEnabled);
        Assert.IsEmpty(body.Rows);
        Assert.AreEqual(0, body.NewestSequence);
    }

    /// <summary>
    /// With the log on, the panel reports the statements this node ran, newest first, and carries
    /// the execution facts that explain each duration — which is the panel's whole reason to exist.
    ///
    /// <para>The engine is built with the log enabled through <c>CreateDatabase(options)</c>. Setting
    /// the flag on an engine that already exists would be a no-op that still passes.</para>
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SlowQueriesReportsRecordedStatementsNewestFirst()
    {
        CamusDBOptions logging = Options with { SlowQueryLogEnabled = true, SlowQueryLogThresholdMs = 0 };

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(logging);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: ddl, database: dbname,
            sql: "CREATE TABLE dash_slow (id OID PRIMARY KEY, name STRING NOT NULL)", parameters: null));
        await database.Transactions.CommitAsync(ddl);

        await DrainAsync(executor, dbname, "SELECT * FROM dash_slow WHERE name = 'absent'");

        DashboardController controller = CreateController(executor, logging);
        DashboardSlowQueriesResponse body =
            Payload<DashboardSlowQueriesResponse>(await controller.GetSlowQueries());

        Assert.IsTrue(body.LogEnabled);
        Assert.AreEqual(0, body.ThresholdMs);
        Assert.AreEqual(logging.SlowQueryLogMaxEntries, body.Capacity);
        Assert.IsNotEmpty(body.Rows);

        DashboardSlowQueryRow? scan = body.Rows.Find(entry => entry.Sql.Contains("dash_slow"));
        Assert.IsNotNull(scan, "the SELECT should have been recorded");
        Assert.AreEqual("select", scan!.Kind);
        Assert.AreEqual(dbname, scan.Database);
        Assert.AreEqual("completed", scan.Outcome);
        Assert.IsNull(scan.ErrorCode);

        // Newest first, and the reported newest sequence is the highest one present.
        long[] sequences = body.Rows.ConvertAll(entry => entry.Seq).ToArray();
        for (int i = 1; i < sequences.Length; i++)
            Assert.Less(sequences[i], sequences[i - 1], "entries must come back newest first");

        Assert.AreEqual(sequences[0], body.NewestSequence);
    }

    /// <summary>
    /// The panel clips statement text. The log's own limit is an operator's choice and can be
    /// kilobytes, which is a payload the page would re-truncate on every poll for every entry.
    /// A clipped entry must say it was clipped.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SlowQueriesClipsLongStatementTextAndFlagsIt()
    {
        CamusDBOptions logging = Options with
        {
            SlowQueryLogEnabled = true,
            SlowQueryLogThresholdMs = 0,
            SlowQueryLogMaxSqlLength = 8192,
        };

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(logging);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: ddl, database: dbname,
            sql: "CREATE TABLE dash_long (id OID PRIMARY KEY, name STRING NOT NULL)", parameters: null));
        await database.Transactions.CommitAsync(ddl);

        // A predicate long enough to pass the log's own limit and still exceed the panel's.
        string wide = string.Join(" OR ", Enumerable.Range(0, 60).Select(i => $"name = 'padding value {i}'"));
        await DrainAsync(executor, dbname, $"SELECT * FROM dash_long WHERE {wide}");

        DashboardController controller = CreateController(executor, logging);
        DashboardSlowQueriesResponse body =
            Payload<DashboardSlowQueriesResponse>(await controller.GetSlowQueries());

        DashboardSlowQueryRow? entry = body.Rows.Find(row => row.Sql.Contains("dash_long"));
        Assert.IsNotNull(entry);
        Assert.LessOrEqual(entry!.Sql.Length, 300);
        Assert.IsTrue(entry.Truncated, "a clipped statement must say it was clipped");
    }

    /// <summary>
    /// The panel is unreachable without a superuser session.
    ///
    /// <para>The gate is not implemented in the controller — the panel runs <c>SHOW SLOW QUERIES</c>
    /// through the executor and inherits that statement's bar. This test drives the endpoint anyway,
    /// because "the statement is gated" and "the panel is gated" are two claims, and the second is
    /// the one an operator relies on. The rows carry other users' SQL text, so a panel that quietly
    /// stopped inheriting the gate would be a disclosure, not a cosmetic slip.</para>
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task SlowQueriesRefusesANonSuperuser()
    {
        CamusDBOptions guarded = Options with
        {
            SlowQueryLogEnabled = true,
            SlowQueryLogThresholdMs = 0,
            AuthenticationEnabled = true,
        };

        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(guarded);

        DashboardController controller = CreateController(executor, guarded);
        controller.HttpContext.Items["camus.principal"] =
            new Principal("dash_reader", isSuperuser: false, grants: []);

        JsonResult refusal = (JsonResult)await controller.GetSlowQueries();
        DashboardFailureResponse body = (DashboardFailureResponse)refusal.Value!;

        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, body.Code);
        Assert.AreEqual(StatusCodes.Status403Forbidden, refusal.StatusCode);
    }

    /// <summary>Runs a statement and drains its cursor, which is what ends the recorded duration.</summary>
    private static async Task DrainAsync(CommandExecutor executor, string dbname, string sql)
    {
        (_, System.Collections.Generic.IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), dbname, sql, null));

        await foreach (QueryResultRow _ in cursor) { }
    }

    [Test]
    [NonParallelizable]
    public async Task SummaryReportsIdentityAndLoad()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        ForegroundRequestGauge gauge = new();
        DashboardController controller = CreateController(executor, Options, gauge: gauge);

        DashboardSummaryResponse summary = Payload<DashboardSummaryResponse>(await controller.GetSummary());

        Assert.AreEqual("ok", summary.Status);
        Assert.IsTrue(summary.Initialized);
        Assert.AreEqual(0, summary.InFlightRequests);
        Assert.AreEqual(0, summary.ActiveTransactions);
        Assert.AreEqual(0, summary.PreparedStatements);

        // Authentication is off in this fixture, so there is no principal to fall short of the bar.
        Assert.IsTrue(summary.CanReadPrivileged);
    }

    /// <summary>
    /// The interval is served rather than hardcoded in the page, and it is clamped: a mistyped value
    /// must not turn every open browser tab into a hot loop against a production node.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task RefreshIntervalIsClamped()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        DashboardController tooFast = CreateController(executor, Options with { DashboardRefreshSeconds = 0 });
        Assert.AreEqual(1, Payload<DashboardSummaryResponse>(await tooFast.GetSummary()).RefreshSeconds);

        DashboardController tooSlow = CreateController(executor, Options with { DashboardRefreshSeconds = 99999 });
        Assert.AreEqual(300, Payload<DashboardSummaryResponse>(await tooSlow.GetSummary()).RefreshSeconds);
    }

    [Test]
    [NonParallelizable]
    public async Task DatabasesListsTheRegistryWithoutOpeningAnything()
    {
        (string dbname, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        int openBefore = executor.OpenDatabaseCount;

        DashboardController controller = CreateController(executor, Options);
        DashboardDatabasesResponse databases = Payload<DashboardDatabasesResponse>(await controller.GetDatabases());

        Assert.AreEqual("ok", databases.Status);
        DashboardDatabaseRow? row = databases.Databases.Find(d => d.Name == dbname);
        Assert.IsNotNull(row, "the created database should be listed");
        Assert.IsNotEmpty(row!.Id);
        Assert.IsNull(row.BranchedFrom, "a root database has no parent");

        // The listing reads the registry and the descriptor cache. If it opened anything, an idle
        // database would be pulled back into memory by nothing more than a page refresh, and idle
        // eviction would never reclaim a database anyone can see.
        Assert.AreEqual(openBefore, executor.OpenDatabaseCount);
    }

    /// <summary>
    /// A branch names its parent only to a caller who may see the parent. A caller with a grant on the
    /// branch alone gets no parent, as <c>SHOW DATABASES</c> does not list it and <c>SHOW ANCESTORS</c>
    /// returns no row for it: the name of a database is often the most descriptive thing about it.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task DatabasesNamesAParentOnlyToACallerWhoCanSeeIt()
    {
        CommandExecutor executor = CreateCommandExecutor(Options);

        string parentName = "db_" + System.Guid.NewGuid().ToString("n");
        DatabaseDescriptor parent = await executor.CreateDatabase(new CreateDatabaseTicket(parentName, ifNotExists: false));
        TrackDatabase(parentName, executor);

        string childName = "db_" + System.Guid.NewGuid().ToString("n");
        DatabaseDescriptor child = (await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: null!, database: parentName, sql: $"CREATE DATABASE {childName} BRANCH FROM {parentName}", parameters: null))).Database!;
        TrackDatabase(childName, executor);

        static GrantRecord SelectOn(string user, string databaseId) => new()
        {
            User = user,
            Scope = new GrantScope { Kind = GrantScopeKind.Database, DatabaseId = databaseId },
            Privileges = Privilege.Select,
        };

        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };

        async Task<DashboardDatabasesResponse> ListAs(Principal? principal, CamusDBOptions options)
        {
            DashboardController controller = CreateController(executor, options);
            if (principal is not null)
                controller.HttpContext.Items["camus.principal"] = principal;
            return Payload<DashboardDatabasesResponse>(await controller.GetDatabases());
        }

        Principal childOnly = new("appx", isSuperuser: false, grants: [SelectOn("appx", child.Id)]);
        DashboardDatabasesResponse narrow = await ListAs(childOnly, guarded);

        Assert.IsNull(narrow.Databases.Find(d => d.Name == parentName), "the parent is not listed");
        DashboardDatabaseRow? narrowChild = narrow.Databases.Find(d => d.Name == childName);
        Assert.IsNotNull(narrowChild);
        Assert.IsNull(narrowChild!.BranchedFrom, "nor named as the branch's parent");

        Principal both = new("appy", isSuperuser: false, grants: [SelectOn("appy", child.Id), SelectOn("appy", parent.Id)]);
        Assert.AreEqual(parentName, (await ListAs(both, guarded)).Databases.Find(d => d.Name == childName)!.BranchedFrom);

        // With authentication off there is no principal, and the list is served to loopback only.
        Assert.AreEqual(parentName, (await ListAs(null, Options)).Databases.Find(d => d.Name == childName)!.BranchedFrom);
    }

    /// <summary>
    /// The slow-query, statement and activity views cut SQL text to a fixed length. A cut between the
    /// two halves of a surrogate pair would put half a character in the JSON, which the page shows as
    /// U+FFFD, so the cut keeps one character less there.
    /// </summary>
    [Test]
    public void CutTextNeverSplitsASurrogatePair()
    {
        string acrossTheCut = new string('a', 299) + "\U0001F600" + "b";
        string cut = DashboardController.CutText(acrossTheCut, 300);

        Assert.AreEqual(299, cut.Length);
        Assert.IsFalse(cut.Any(char.IsSurrogate), cut);

        string beforeTheCut = new string('a', 298) + "\U0001F600" + "b";
        Assert.AreEqual(300, DashboardController.CutText(beforeTheCut, 300).Length, "a whole pair before the cut is kept");

        Assert.AreEqual(300, DashboardController.CutText(new string('a', 400), 300).Length);
        Assert.AreEqual("short", DashboardController.CutText("short", 300));
    }

    /// <summary>
    /// The drill-down is the one endpoint that opens a descriptor. It is called on an explicit
    /// selection, never on the timer — this test pins what it returns, and the test above pins that
    /// the timer-driven listing does not do the same thing.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task TableDrillDownListsRelations()
    {
        (string dbname, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            txnState: null!,
            database: dbname,
            sql: "CREATE TABLE dash_probe (id OID PRIMARY KEY, name STRING)",
            parameters: null));

        DashboardController controller = CreateController(executor, Options);
        DashboardTablesResponse tables = Payload<DashboardTablesResponse>(await controller.GetTables(dbname));

        Assert.AreEqual("ok", tables.Status);
        Assert.AreEqual(dbname, tables.Database);
        Assert.IsTrue(tables.Tables.Exists(t => t.Name == "dash_probe"), "the created table should be listed");
    }

    /// <summary>
    /// A caller who may not see a database must not be able to load it. The refusal is the answer of a
    /// name that does not exist, and the database stays out of memory. A caller with a grant still gets
    /// the list, and that request opens the database.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task TableDrillDownRefusesBeforeTheDatabaseOpens()
    {
        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(guarded);

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        Assert.IsFalse(executor.IsDatabaseResident(database.Id), "closed before the request");

        DashboardController As(Principal principal)
        {
            DashboardController controller = CreateController(executor, guarded);
            controller.HttpContext.Items["camus.principal"] = principal;
            return controller;
        }

        Principal stranger = new("dash_stranger", isSuperuser: false, grants: []);

        foreach (string name in new[] { dbname, "no_such_database" })
        {
            JsonResult hidden = (JsonResult)await As(stranger).GetTables(name);
            Assert.AreEqual(StatusCodes.Status404NotFound, hidden.StatusCode, name);
            Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, ((DashboardFailureResponse)hidden.Value!).Code, name);
        }

        Assert.IsFalse(executor.IsDatabaseResident(database.Id), "a refused request must not load the database");

        Principal reader = new("dash_reader", isSuperuser: false, grants:
        [
            new GrantRecord
            {
                User = "dash_reader",
                Scope = new GrantScope { Kind = GrantScopeKind.Database, DatabaseId = database.Id },
                Privileges = Privilege.Select,
            },
        ]);

        Assert.AreEqual(dbname, Payload<DashboardTablesResponse>(await As(reader).GetTables(dbname)).Database);
        Assert.IsTrue(executor.IsDatabaseResident(database.Id), "a granted request opens it");
    }

    /// <summary>
    /// A polling page must leave no trace. This drives every timer-driven endpoint and then asserts
    /// the two signals that would reveal one: the foreground gauge that makes auto-analyze back off,
    /// and the coordinator that tracks open transactions.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task PollingLeavesNoTransactionAndNoLoad()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        ForegroundRequestGauge gauge = new();
        HttpTransactionCoordinator coordinator = new(executor);
        DashboardController controller = CreateController(executor, Options, gauge: gauge, coordinator: coordinator);

        for (int round = 0; round < 3; round++)
        {
            await controller.GetSummary();
            await controller.GetNodeStats();
            await controller.GetStatementStats();
            await controller.GetPartitions();
            await controller.GetActivity();
            await controller.GetConnections();
            await controller.GetMetrics();
            await controller.GetDatabases();
            await controller.GetConfig();
        }

        Assert.AreEqual(0, gauge.InFlight, "the dashboard must not register as foreground load");
        Assert.AreEqual(0, coordinator.ActiveCount, "the dashboard must not leave a transaction open");
    }

    [Test]
    [NonParallelizable]
    public async Task MetricsReportInstrumentsWhenCollectionIsOn()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) =
            await CreateDatabase(Options with { EngineMetricsEnabled = true });

        DashboardController controller = CreateController(executor, Options with { EngineMetricsEnabled = true });
        DashboardMetricsResponse metrics = Payload<DashboardMetricsResponse>(await controller.GetMetrics());

        Assert.IsTrue(metrics.MetricsEnabled);
        Assert.AreEqual(0, metrics.Omitted, "the curated set should fit well inside the row cap");

        // Values are raw and cumulative; the browser computes rates from two samples. The monotonic
        // reading is what it divides by, because a wall clock can step.
        Assert.Greater(metrics.MonotonicMs, 0);
    }

    /// <summary>
    /// The disabled arm needs its own engine. A component fixes its configuration when it is
    /// constructed, so flipping the flag on an already-built executor would test nothing while still
    /// passing — which reads as coverage and is not.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task MetricsReportDisabledRatherThanFailing()
    {
        CamusDBOptions off = Options with { EngineMetricsEnabled = false };
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(off);

        DashboardController controller = CreateController(executor, off);
        IActionResult result = await controller.GetMetrics();

        DashboardMetricsResponse metrics = Payload<DashboardMetricsResponse>(result);

        // An error would blank the panel over a condition that is a deliberate choice, and an empty
        // list alone cannot be told apart from a node that has recorded nothing yet.
        Assert.AreEqual("ok", metrics.Status);
        Assert.IsFalse(metrics.MetricsEnabled);
        Assert.IsEmpty(metrics.Rows);
    }

    [Test]
    [NonParallelizable]
    public async Task ConfigReportsVariablesWithSecretsMasked()
    {
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase();

        DashboardController controller = CreateController(executor, Options);
        DashboardConfigResponse config = Payload<DashboardConfigResponse>(await controller.GetConfig());

        Assert.AreEqual("ok", config.Status);
        Assert.IsNotEmpty(config.Variables);

        DashboardVariableRow? dashboardEnabled = config.Variables.Find(v => v.Name == "dashboard_enabled");
        Assert.IsNotNull(dashboardEnabled, "the new setting must be reportable like any other");
        Assert.AreEqual("node", dashboardEnabled!.Scope);
        Assert.AreEqual("restart", dashboardEnabled.Mutability);

        DashboardVariableRow? refresh = config.Variables.Find(v => v.Name == "dashboard_refresh_seconds");
        Assert.IsNotNull(refresh);
        Assert.AreEqual("runtime", refresh!.Mutability);

        // Masking is the statement's job, and this endpoint must not become a second path that
        // reveals what SHOW VARIABLES hides.
        foreach (string secret in new[] { "node_secret", "access_token_server_key", "bootstrap_superuser_password" })
        {
            DashboardVariableRow? row = config.Variables.Find(v => v.Name == secret);
            if (row?.Value is { Length: > 0 } value)
                Assert.AreEqual("********", value, secret);
        }
    }

    /// <summary>
    /// The panel needs a superuser, because <c>SHOW CLUSTER SETTINGS</c> does. A MONITOR account may run
    /// <c>SHOW VARIABLES</c>, yet both it and a plain account must be refused with the superuser bar,
    /// so the refusal does not suggest that MONITOR opens the panel.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task ConfigRefusesEveryoneButASuperuser_WithTheSuperuserBar()
    {
        CamusDBOptions guarded = Options with { AuthenticationEnabled = true };
        (string _, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(guarded);

        Principal monitor = new("dash_monitor", isSuperuser: false, grants:
        [
            new GrantRecord
            {
                User = "dash_monitor",
                Scope = new GrantScope { Kind = GrantScopeKind.Global, DatabaseId = "" },
                Privileges = Privilege.Monitor,
            },
        ]);

        foreach (Principal principal in new[] { new Principal("dash_reader", isSuperuser: false, grants: []), monitor })
        {
            DashboardController controller = CreateController(executor, guarded);
            controller.HttpContext.Items["camus.principal"] = principal;

            JsonResult refusal = (JsonResult)await controller.GetConfig();
            DashboardFailureResponse body = (DashboardFailureResponse)refusal.Value!;

            Assert.AreEqual(StatusCodes.Status403Forbidden, refusal.StatusCode, principal.UserName);
            Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, body.Code, principal.UserName);
            Assert.AreEqual("Cluster settings require a superuser", body.Message, principal.UserName);
        }

        DashboardController asRoot = CreateController(executor, guarded);
        asRoot.HttpContext.Items["camus.principal"] = new Principal("root", isSuperuser: true, grants: []);
        Assert.IsNotEmpty(Payload<DashboardConfigResponse>(await asRoot.GetConfig()).Variables);
    }

    /// <summary>
    /// With the dashboard switched off the whole surface answers 404, matching its page. A 403 would
    /// advertise a surface the operator chose to remove.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task DisabledDashboardAnswersNotFoundEverywhere()
    {
        CamusDBOptions off = Options with { DashboardEnabled = false };
        (string dbname, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(off);

        DashboardController controller = CreateController(executor, off);

        Assert.IsInstanceOf<NotFoundResult>(await controller.GetSummary());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetNodeStats());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetStatementStats());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetPartitions());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetConnections());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetMetrics());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetDatabases());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetConfig());
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetTables(dbname));
        Assert.IsInstanceOf<NotFoundResult>(await controller.GetIndexUsage(dbname));
    }

    /// <summary>
    /// With authentication off there is no principal to gate any panel on, so a caller from the
    /// network is refused outright rather than served a page of empty panels.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task NetworkCallerIsRefusedWhenAuthenticationIsOff()
    {
        CamusDBOptions anonymous = Options with { AuthenticationEnabled = false };
        (string dbname, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(anonymous);

        DashboardController remote = CreateController(executor, anonymous, IPAddress.Parse("192.168.10.8"));
        JsonResult refused = (JsonResult)await remote.GetSummary();

        Assert.AreEqual(CamusDBErrorCodes.GetHttpStatus(CamusDBErrorCodes.InsufficientPrivilege), refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InsufficientPrivilege, ((DashboardFailureResponse)refused.Value!).Code);

        foreach (IActionResult result in new[] { await remote.GetNodeStats(), await remote.GetStatementStats(), await remote.GetIndexUsage(dbname), await remote.GetPartitions(), await remote.GetConnections() })
        {
            Assert.AreEqual(StatusCodes.Status403Forbidden, ((JsonResult)result).StatusCode);
            Assert.IsInstanceOf<DashboardFailureResponse>(((JsonResult)result).Value);
        }

        // The same engine serves loopback.
        DashboardController local = CreateController(executor, anonymous, IPAddress.Loopback);
        Assert.AreEqual("ok", Payload<DashboardSummaryResponse>(await local.GetSummary()).Status);
    }

    /// <summary>
    /// With authentication off, a loopback request addressed to another host name is refused on every
    /// endpoint: it is what a DNS-rebinding page in a browser on this machine sends, and the browser
    /// would let that page read the answer.
    /// </summary>
    [Test]
    [NonParallelizable]
    public async Task RebindingHostIsRefusedWhenAuthenticationIsOff()
    {
        CamusDBOptions anonymous = Options with { AuthenticationEnabled = false };
        (string dbname, DatabaseDescriptor _, CommandExecutor executor) = await CreateDatabase(anonymous);

        DashboardController rebound = CreateController(executor, anonymous, IPAddress.Loopback, host: new HostString("attacker.example:5095"));

        foreach ((string name, IActionResult result) in new (string, IActionResult)[]
        {
            ("summary", await rebound.GetSummary()),
            ("node stats", await rebound.GetNodeStats()),
            ("statement stats", await rebound.GetStatementStats()),
            ("metrics", await rebound.GetMetrics()),
            ("databases", await rebound.GetDatabases()),
            ("tables", await rebound.GetTables(dbname)),
            ("index usage", await rebound.GetIndexUsage(dbname)),
            ("config", await rebound.GetConfig()),
            ("slow queries", await rebound.GetSlowQueries()),
            ("cluster", await rebound.GetCluster()),
            ("partitions", await rebound.GetPartitions()),
            ("activity", await rebound.GetActivity(null)),
            ("connections", await rebound.GetConnections()),
        })
        {
            JsonResult refused = (JsonResult)result;
            Assert.AreEqual(StatusCodes.Status403Forbidden, refused.StatusCode, name);
            Assert.AreEqual(DashboardSession.HostRefusalMessage, ((DashboardFailureResponse)refused.Value!).Message, name);
        }

        // The same engine answers the dashboard's own address.
        DashboardController local = CreateController(executor, anonymous, IPAddress.Loopback, host: new HostString("127.0.0.1:5095"));
        Assert.AreEqual("ok", Payload<DashboardConfigResponse>(await local.GetConfig()).Status);
    }
}
