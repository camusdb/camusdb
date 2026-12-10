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
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.Dashboard;

/// <summary>
/// The Activity view's endpoints, driven as actions against a real engine: the list of open
/// transactions and running statements, and the cancel and kill routes.
///
/// <para>Transactions are begun and written through the REST controllers, as a client does, so the
/// kill is checked for what that client sees next. The action requests carry the headers a browser
/// sends from the dashboard's own page; the forgery rules themselves are tested in
/// <see cref="TestDashboardActionGuard"/>.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public class TestDashboardActivity : BaseTest
{
    private const string Host = "localhost:8081";

    private const string RowId = "000000000000000000000001";

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private string db = null!;
    private DatabaseDescriptor database = null!;
    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private CamusDBOptions engineOptions = null!;

    private async Task SetUpEngineAsync(CamusDBOptions? options = null)
    {
        engineOptions = options ?? Options;
        (db, database, executor) = await CreateDatabase(engineOptions);
        coordinator = new HttpTransactionCoordinator(executor);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE items (id oid PRIMARY KEY, v INT64)", null));
        await database.Transactions.RollbackIfNotCompletedAsync(ddl);

        KvTransaction write = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            write, db, $"INSERT INTO items (id, v) VALUES ('{RowId}', 10), (gen_id(), 20), (gen_id(), 30)", null));
        await database.Transactions.CommitAsync(write);
    }

    // ─── Harness ──────────────────────────────────────────────────────────────

    private DashboardController Dashboard(HttpContext? http = null) =>
        new(executor, coordinator, logger, engineOptions, TestNode!, new ForegroundRequestGauge(),
            new PreparedStatementRegistry(engineOptions), NodeStatsTestFactory.Create(executor, TestNode!))
        {
            ControllerContext = new ControllerContext
            {
                HttpContext = http ?? new DefaultHttpContext
                {
                    Connection = { RemoteIpAddress = IPAddress.Loopback },
                    Request = { Host = new HostString(Host) },
                },
            },
        };

    /// <summary>A request as the dashboard's own page sends it: a same-origin JSON POST to localhost.</summary>
    private static DefaultHttpContext ActionRequest(object body, string contentType = "application/json")
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.Method = "POST";
        http.Request.Scheme = "http";
        http.Request.Host = new HostString(Host);
        http.Request.ContentType = contentType;
        http.Request.Headers.Origin = "http://" + Host;
        http.Request.Headers["Sec-Fetch-Site"] = "same-origin";
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        return http;
    }

    private async Task<DashboardActivityResponse> ActivityAsync(string? scope = null) =>
        Payload<DashboardActivityResponse>(await Dashboard().GetActivity(scope));

    private static T Payload<T>(IActionResult result) where T : class => (T)((JsonResult)result).Value!;

    private static ControllerContext RestContext(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        return new ControllerContext { HttpContext = http };
    }

    /// <summary>Begins an explicit transaction over REST and runs one UPDATE in it, as a client does.</summary>
    private async Task<KvTransaction> BeginAndWriteOverRestAsync()
    {
        // As the host's middleware sets it for a REST request. It is undone when this method returns.
        Core.Diagnostics.StatementOrigin.Current = new Core.Diagnostics.StatementOrigin("http", null, "203.0.113.7");

        TransactionsController transactions = new(executor, coordinator, logger, engineOptions)
        {
            ControllerContext = RestContext(new { databaseName = db }),
        };

        StartTransactionResponse started = (StartTransactionResponse)((JsonResult)await transactions.StartTransaction()).Value!;
        KvTransaction tx = coordinator.GetState(started.TxnIdPT, started.TxnIdCounter);

        Assert.IsNull(await RestNonQueryAsync("UPDATE items SET v = 11 WHERE v = 10", tx));
        return tx;
    }

    /// <summary>A REST statement in <paramref name="tx"/>, answered with its error code, or null on success.</summary>
    private async Task<string?> RestNonQueryAsync(string statement, KvTransaction tx)
    {
        ExecuteSQLController sql = new(executor, coordinator, new PreparedStatementRegistry(engineOptions), logger, engineOptions)
        {
            ControllerContext = RestContext(new { databaseName = db, sql = statement, txnIdPT = tx.ClientId.L, txnIdCounter = tx.ClientId.C }),
        };

        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)((JsonResult)await sql.ExecuteNonSQLQuery()).Value!;
        return response.Status == "ok" ? null : response.Code;
    }

    /// <summary>
    /// Starts a SELECT and reads its first row, so the statement stays registered as running until the
    /// returned cursor is disposed.
    /// </summary>
    private async Task<IAsyncEnumerator<QueryResultRow>> HoldSelectAsync(KvTransaction? tx = null)
    {
        (_, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx ?? KvTransaction.CreateReadOnly(), db, "SELECT v FROM items", null));

        IAsyncEnumerator<QueryResultRow> cursor = rows.GetAsyncEnumerator();
        Assert.IsTrue(await cursor.MoveNextAsync());
        return cursor;
    }

    // ─── GET /v1/dashboard/activity ───────────────────────────────────────────

    /// <summary>
    /// An explicit transaction that wrote and then went quiet is the row an operator looks for: it is
    /// listed as idle with its modified keys.
    /// </summary>
    [Test]
    public async Task IdleTransactionWithAWrite_IsListedIdleWithItsModifiedKeys()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();

        DashboardActivityResponse activity = await ActivityAsync();

        Assert.AreEqual("ok", activity.Status);
        Assert.AreEqual("node", activity.Scope);
        Assert.AreEqual("all", activity.Rows, "authentication is off, so every row is visible");

        DashboardTransactionRow row = activity.Transactions.Rows.Single();
        StringAssert.EndsWith($"-t{tx.ClientId.L}.{tx.ClientId.C}", row.TransactionId);
        Assert.AreEqual("idle", row.State);
        Assert.Greater(row.ModifiedKeys, 0);
        Assert.AreEqual(db, row.Database);
        Assert.AreEqual("http", row.Transport);
        Assert.AreEqual("203.0.113.7", row.ClientAddress);
        StringAssert.Contains("UPDATE items", row.LastSql);
        Assert.IsNull(row.Error);
        Assert.IsNull(activity.Transactions.Failure);

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>
    /// <c>SHOW QUERIES</c> lists the statement that runs it. The endpoint drops that one row, or a page
    /// left open would always show its own poll as running activity.
    /// </summary>
    [Test]
    public async Task ThePoll_DoesNotListItself()
    {
        await SetUpEngineAsync();

        // The statement does list itself; this is what the endpoint must undo.
        (_, IAsyncEnumerable<QueryResultRow> direct) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(null!, "", "SHOW QUERIES", null));
        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in direct)
            rows.Add(row);
        Assert.IsTrue(rows.Any(r => r.Row["sql"].StrValue == "SHOW QUERIES"), "SHOW QUERIES is expected to list itself");

        DashboardActivityResponse activity = await ActivityAsync();

        Assert.IsTrue(activity.StatementsListed);
        Assert.IsEmpty(activity.Statements.Rows, "an idle node shows no running statement, not the dashboard's own poll");
        Assert.IsEmpty(activity.Transactions.Rows);
    }

    /// <summary>A running read is listed as cancellable, and a statement of an explicit transaction links to it.</summary>
    [Test]
    public async Task RunningSelectInATransaction_IsCancellable_AndLinksToItsTransaction()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);

        IAsyncEnumerator<QueryResultRow> cursor;
        using (coordinator.EnterStatement(tx.ClientId.L, (uint)tx.ClientId.C))
        {
            cursor = await HoldSelectAsync(tx);

            DashboardActivityResponse activity = await ActivityAsync();

            DashboardStatementRow statement = activity.Statements.Rows.Single();
            Assert.IsTrue(statement.Cancellable, "a read whose parse has ended can be cancelled");
            Assert.AreEqual("select", statement.Kind);
            StringAssert.Contains("SELECT v FROM items", statement.Sql);

            DashboardTransactionRow transaction = activity.Transactions.Rows.Single();
            Assert.AreEqual("running", transaction.State);
            Assert.AreEqual(statement.QueryId, transaction.QueryId, "the transaction names the statement it runs");
            Assert.AreEqual(transaction.TransactionId, statement.KillTransactionId, "the statement names the transaction a kill would end");
        }

        await cursor.DisposeAsync();
        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>An autocommit statement has no transaction a kill can name.</summary>
    [Test]
    public async Task AutocommitStatement_HasNoTransactionToKill()
    {
        await SetUpEngineAsync();
        IAsyncEnumerator<QueryResultRow> cursor = await HoldSelectAsync();

        DashboardStatementRow statement = (await ActivityAsync()).Statements.Rows.Single();
        Assert.IsNull(statement.KillTransactionId);

        await cursor.DisposeAsync();
    }

    [Test]
    public async Task UnknownScope_IsRefused()
    {
        await SetUpEngineAsync();

        JsonResult refused = (JsonResult)await Dashboard().GetActivity("everything");
        Assert.AreEqual(StatusCodes.Status400BadRequest, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)refused.Value!).Code);
    }

    /// <summary>
    /// With the statement list off, the statement half is empty and says so, and the transaction half
    /// still fills: the two lists come from different registries.
    /// </summary>
    [Test]
    public async Task StatementListOff_LeavesTheTransactionListWorking()
    {
        await SetUpEngineAsync(Options with { QueryActivityEnabled = false });
        KvTransaction tx = await BeginAndWriteOverRestAsync();
        IAsyncEnumerator<QueryResultRow> cursor = await HoldSelectAsync();

        DashboardActivityResponse activity = await ActivityAsync();

        Assert.IsFalse(activity.StatementsListed);
        Assert.IsEmpty(activity.Statements.Rows);
        Assert.AreEqual(1, activity.Transactions.Rows.Count);

        await cursor.DisposeAsync();
        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>The list is capped, and what the cap drops is counted, so a cut list never reads as complete.</summary>
    [Test]
    public async Task TransactionList_IsCappedAndCountsWhatItDrops()
    {
        await SetUpEngineAsync();

        List<KvTransaction> open = [];
        for (int i = 0; i < 205; i++)
            open.Add(await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true));

        DashboardActivityResponse activity = await ActivityAsync();

        Assert.AreEqual(200, activity.Transactions.Rows.Count);
        Assert.AreEqual(5, activity.Transactions.Omitted);

        // Most idle first, so the cap drops the transactions that went quiet last.
        for (int i = 1; i < activity.Transactions.Rows.Count; i++)
            Assert.GreaterOrEqual(activity.Transactions.Rows[i - 1].IdleMs, activity.Transactions.Rows[i].IdleMs);

        foreach (KvTransaction tx in open)
            await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>A long statement text is cut to the page's length and says it was cut.</summary>
    [Test]
    public async Task LongLastStatement_IsCutAndFlagged()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();

        string wide = string.Join(" OR ", Enumerable.Range(0, 40).Select(i => $"v = {1000 + i}"));
        Assert.IsNull(await RestNonQueryAsync($"UPDATE items SET v = 12 WHERE {wide}", tx));

        DashboardTransactionRow row = (await ActivityAsync()).Transactions.Rows.Single();
        Assert.LessOrEqual(row.LastSql!.Length, 300);
        Assert.IsTrue(row.LastSqlTruncated);

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    // ─── POST /v1/dashboard/transactions/kill ─────────────────────────────────

    /// <summary>
    /// The whole point of the view: an idle transaction holding a row write is killed from the page,
    /// its client's next statement gets the kill error, and a writer it blocked proceeds.
    /// </summary>
    [Test]
    public async Task KillFromTheDashboard_EndsAnIdleTransaction_AndItsClientGetsTheKillError()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();
        string id = (await ActivityAsync()).Transactions.Rows.Single().TransactionId;

        IActionResult result = await Dashboard(ActionRequest(new { transactionId = id })).KillTransaction();

        Assert.AreEqual("killed", Payload<DashboardActionResponse>(result).Outcome);
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
        Assert.AreEqual(0, coordinator.ActiveCount);
        Assert.IsEmpty((await ActivityAsync()).Transactions.Rows);

        Assert.AreEqual(CamusDBErrorCodes.TransactionKilled, await RestNonQueryAsync("UPDATE items SET v = 12 WHERE v = 20", tx));

        // The row it held is free.
        KvTransaction other = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(other, db, $"UPDATE items SET v = 99 WHERE id = '{RowId}'", null));
        await database.Transactions.CommitAsync(other);
    }

    [Test]
    public async Task KillOfAnUnknownId_AnswersNotFound()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();
        string id = (await ActivityAsync()).Transactions.Rows.Single().TransactionId;
        string unknown = id[..(id.LastIndexOf('.') + 1)] + "4294967294";

        JsonResult refused = (JsonResult)await Dashboard(ActionRequest(new { transactionId = unknown })).KillTransaction();

        Assert.AreEqual(StatusCodes.Status404NotFound, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.TransactionNotFound, ((DashboardFailureResponse)refused.Value!).Code);
        Assert.AreEqual(KvTransactionStatus.Active, tx.Status);

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>
    /// The id is bound as a parameter and never becomes SQL text. An id of any other shape, including
    /// one that would be SQL if spliced into the text, reaches the statement as an id and answers as
    /// an unknown one.
    /// </summary>
    [TestCase("x'; DROP TABLE items; --")]
    [TestCase("0123456789-t1.2' OR '1'='1")]
    [TestCase("0123456789-t1")]
    [TestCase("0123456789ABCDEF-t1.2")]
    [TestCase("line\nbreak")]
    public async Task KillWithAMalformedId_AnswersNotFound_AndRunsNothingElse(string id)
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();

        JsonResult refused = (JsonResult)await Dashboard(ActionRequest(new { transactionId = id })).KillTransaction();

        Assert.AreEqual(StatusCodes.Status404NotFound, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.TransactionNotFound, ((DashboardFailureResponse)refused.Value!).Code);
        Assert.AreEqual(KvTransactionStatus.Active, tx.Status);

        (_, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, "SELECT v FROM items", null));
        int count = 0;
        await foreach (QueryResultRow _ in rows)
            count++;
        Assert.AreEqual(3, count, "the table is untouched");

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>A missing id, or one longer than any id the node mints, is refused before any statement runs.</summary>
    [Test]
    public async Task KillWithAMissingOrOverlongId_IsRefused()
    {
        await SetUpEngineAsync();

        foreach (object body in new object[] { new { transactionId = "" }, new { }, new { transactionId = new string('7', 65) } })
        {
            JsonResult refused = (JsonResult)await Dashboard(ActionRequest(body)).KillTransaction();
            Assert.AreEqual(StatusCodes.Status400BadRequest, refused.StatusCode);
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)refused.Value!).Code);
        }
    }

    /// <summary>
    /// The action checks the forgery rules itself as well, so a request that reached it by a path the
    /// middleware did not match is still refused, and the transaction stays open.
    /// </summary>
    [Test]
    public async Task KillWithAPlainTextBody_IsRefusedByTheActionItself()
    {
        await SetUpEngineAsync();
        KvTransaction tx = await BeginAndWriteOverRestAsync();
        string id = (await ActivityAsync()).Transactions.Rows.Single().TransactionId;

        JsonResult refused = (JsonResult)await Dashboard(ActionRequest(new { transactionId = id }, "text/plain")).KillTransaction();

        Assert.AreEqual(StatusCodes.Status415UnsupportedMediaType, refused.StatusCode);
        Assert.AreEqual(KvTransactionStatus.Active, tx.Status);

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    // ─── POST /v1/dashboard/queries/cancel ────────────────────────────────────

    [Test]
    public async Task CancelFromTheDashboard_StopsARunningRead()
    {
        await SetUpEngineAsync();
        IAsyncEnumerator<QueryResultRow> cursor = await HoldSelectAsync();
        string id = (await ActivityAsync()).Statements.Rows.Single().QueryId;

        IActionResult result = await Dashboard(ActionRequest(new { queryId = id })).CancelQuery();
        Assert.AreEqual("cancelled", Payload<DashboardActionResponse>(result).Outcome);

        CamusDBException? stopped = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            while (await cursor.MoveNextAsync()) { }
        });
        Assert.AreEqual(CamusDBErrorCodes.QueryCancelled, stopped!.Code);

        await cursor.DisposeAsync();
    }

    [Test]
    public async Task CancelOfAnUnknownId_AnswersNotFound()
    {
        await SetUpEngineAsync();

        JsonResult refused = (JsonResult)await Dashboard(ActionRequest(new { queryId = "0123456789-424242" })).CancelQuery();

        Assert.AreEqual(StatusCodes.Status404NotFound, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.QueryNotFound, ((DashboardFailureResponse)refused.Value!).Code);
    }

    [TestCase("0123456789-")]
    [TestCase("0123456789-12a")]
    [TestCase("x'; DROP TABLE items; --")]
    public async Task CancelWithAMalformedId_AnswersNotFound(string id)
    {
        await SetUpEngineAsync();

        JsonResult refused = (JsonResult)await Dashboard(ActionRequest(new { queryId = id })).CancelQuery();

        Assert.AreEqual(StatusCodes.Status404NotFound, refused.StatusCode);
        Assert.AreEqual(CamusDBErrorCodes.QueryNotFound, ((DashboardFailureResponse)refused.Value!).Code);
    }

    [Test]
    public async Task CancelWithAMissingOrOverlongId_IsRefused()
    {
        await SetUpEngineAsync();

        foreach (object body in new object[] { new { queryId = "" }, new { }, new { queryId = new string('7', 65) } })
        {
            JsonResult refused = (JsonResult)await Dashboard(ActionRequest(body)).CancelQuery();
            Assert.AreEqual(StatusCodes.Status400BadRequest, refused.StatusCode);
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ((DashboardFailureResponse)refused.Value!).Code);
        }
    }

    [Test]
    public async Task DisabledDashboard_AnswersNotFoundOnTheActivityRoutes()
    {
        await SetUpEngineAsync(Options with { DashboardEnabled = false });

        Assert.IsInstanceOf<NotFoundResult>(await Dashboard().GetActivity(null));
        Assert.IsInstanceOf<NotFoundResult>(await Dashboard(ActionRequest(new { queryId = "0123456789-1" })).CancelQuery());
        Assert.IsInstanceOf<NotFoundResult>(await Dashboard(ActionRequest(new { transactionId = "0123456789-t1.2" })).KillTransaction());
    }
}

/// <summary>
/// The Activity view with authentication on: a user who is not a superuser sees and acts on their
/// own rows only, and the response says the rows are their own.
/// </summary>
[TestFixture]
[NonParallelizable]
public class TestDashboardActivityPrivileges : BaseTest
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

    private DashboardController Dashboard(CommandExecutor ex, HttpTransactionCoordinator coordinator, Principal principal, object? body = null)
    {
        DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Request.IsHttps = true;
        http.Items["camus.principal"] = principal;

        if (body is not null)
        {
            byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body));
            http.Request.Method = "POST";
            http.Request.Scheme = "https";
            http.Request.Host = new HostString("db.example.test");
            http.Request.ContentType = "application/json";
            http.Request.Headers.Origin = "https://db.example.test";
            http.Request.Body = new MemoryStream(bytes);
            http.Request.ContentLength = bytes.Length;
        }

        return new DashboardController(ex, coordinator, logger, Options, TestNode!, new ForegroundRequestGauge(), new PreparedStatementRegistry(Options),
            NodeStatsTestFactory.Create(ex, TestNode!))
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    [Test]
    public async Task UsersSeeAndKillOnlyTheirOwnTransactions()
    {
        CommandExecutor ex = CreateCommandExecutor();
        string db = "d" + Guid.NewGuid().ToString("n");
        await ex.CreateDatabase(new CreateDatabaseTicket(db, ifNotExists: false));
        TrackDatabase(db, ex);

        HttpTransactionCoordinator coordinator = new(ex);
        await ex.EnsureBootstrapSuperuserAsync(Options.BootstrapSuperuser, Options.BootstrapSuperuserPassword);
        Principal root = await Login(ex, "root", "root-pw");

        foreach (string user in new[] { "alice", "bob" })
        {
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(null!, "", $"CREATE USER {user} IDENTIFIED BY '{user}-password-1'", null, root));
            await ex.ExecuteDDLSQL(new ExecuteSQLTicket(null!, "", $"GRANT SELECT ON {db}.* TO {user}", null, root));
        }

        Principal alice = await Login(ex, "alice", "alice-password-1");
        Principal bob = await Login(ex, "bob", "bob-password-1");

        KvTransaction tx;
        AuthorizationContext.Current = new AuthorizationScope(alice, null);
        try
        {
            tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);
        }
        finally
        {
            AuthorizationContext.Current = default;
        }

        DashboardActivityResponse asBob = (DashboardActivityResponse)((JsonResult)await Dashboard(ex, coordinator, bob).GetActivity(null)).Value!;
        Assert.AreEqual("own", asBob.Rows);
        Assert.IsEmpty(asBob.Transactions.Rows, "bob does not see alice's transaction");

        DashboardActivityResponse asRoot = (DashboardActivityResponse)((JsonResult)await Dashboard(ex, coordinator, root).GetActivity(null)).Value!;
        Assert.AreEqual("all", asRoot.Rows);
        string id = asRoot.Transactions.Rows.Single().TransactionId;

        DashboardActivityResponse asAlice = (DashboardActivityResponse)((JsonResult)await Dashboard(ex, coordinator, alice).GetActivity(null)).Value!;
        Assert.AreEqual("own", asAlice.Rows);
        Assert.AreEqual("alice", asAlice.Transactions.Rows.Single().User);

        // Bob's kill of alice's id answers as an unknown id would.
        JsonResult refused = (JsonResult)await Dashboard(ex, coordinator, bob, new { transactionId = id }).KillTransaction();
        Assert.AreEqual(CamusDBErrorCodes.TransactionNotFound, ((DashboardFailureResponse)refused.Value!).Code);
        Assert.AreEqual(KvTransactionStatus.Active, tx.Status);

        // Alice can kill her own.
        IActionResult killed = await Dashboard(ex, coordinator, alice, new { transactionId = id }).KillTransaction();
        Assert.AreEqual("killed", ((DashboardActionResponse)((JsonResult)killed).Value!).Outcome);
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
        StringAssert.Contains("user 'alice'", tx.KillReason);
    }
}
