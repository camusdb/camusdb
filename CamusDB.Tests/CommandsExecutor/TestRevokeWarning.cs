/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;
using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Auth;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.Grpc;

using CamusDB.Grpc;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A <c>REVOKE</c> subtracts from the grant at its own scope only. When that grant does not hold a
/// privilege that the statement names, the statement still succeeds and its result carries a warning.
/// The warning names the broader grants that still give the privilege.
///
/// <para>Before the warning, a table-scope <c>REVOKE</c> under a database-scope grant answered a plain
/// success. The user kept the privilege through the database grant, and the operator believed that the
/// access was removed. The transport tests check that the warning reaches a remote client on every
/// route that a client can send a <c>REVOKE</c> through.</para>
/// </summary>
[TestFixture]
internal sealed class TestRevokeWarning : BaseTest
{
    private const string TokenKey = "test-server-key-padded-to-meet-the-32-byte-secret-floor";

    private ILogger<ICamusDB> Logger => logger;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;

    [SetUp]
    public void SetUpTransports()
    {
        CommandValidator validator = new(Options);
        CatalogsManager catalogs = new(logger);
        executor = new(validator, catalogs, logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance,
            new ForegroundRequestGauge(), Options);
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    // ─── Fixture helpers ──────────────────────────────────────────────────────

    /// <summary>Creates a database with one table, <c>orders</c>, and returns the database name.</summary>
    private async Task<string> CreateShopAsync(CommandExecutor engine, Principal? principal = null)
    {
        // Prefixed with a letter so the name lexes as an identifier rather than a number.
        string db = "shop" + Guid.NewGuid().ToString("n")[..8];
        await engine.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, engine);

        DatabaseDescriptor database = await engine.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        await engine.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db,
            "CREATE TABLE orders (id int64 PRIMARY KEY NOT NULL, amount int64 NOT NULL)", null, principal));
        await database.Transactions.CommitAsync(tx);

        return db;
    }

    private static string NewUser() => "u" + Guid.NewGuid().ToString("n")[..8];

    /// <summary>Runs a server-level statement through the DDL entry point and returns its warning.</summary>
    private static async Task<string?> ServerDdlAsync(CommandExecutor engine, string sql, Principal? principal = null)
    {
        ExecuteDDLSQLResult result = await engine.ExecuteDDLSQL(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: sql, parameters: null, principal: principal));
        Assert.IsTrue(result.Success, sql);
        return result.Warning;
    }

    private async Task<List<(string Object, string Privileges)>> ShowGrantsAsync(string user)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: $"SHOW GRANTS FOR {user}", parameters: null));

        List<(string, string)> grants = [];
        await foreach (QueryResultRow row in cursor)
            grants.Add((row.Row["object"].StrValue!, row.Row["privileges"].StrValue!));

        return grants;
    }

    // ─── The warning, through the engine ──────────────────────────────────────

    [Test]
    public async Task TableRevokeUnderADatabaseGrantWarnsAndNamesTheDatabaseGrant()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}");

        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders. The grant on {db}.* still gives SELECT.",
            warning);

        // The warning tells the truth: the database grant is still there.
        CollectionAssert.AreEqual(new[] { ($"{db}.*", "SELECT") }, await ShowGrantsAsync(user));
    }

    [Test]
    public async Task DatabaseRevokeUnderAGlobalGrantNamesTheGlobalGrant()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT, INSERT ON *.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE INSERT ON {db}.* FROM {user}");

        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no INSERT grant on {db}.*. The grant on *.* still gives INSERT.",
            warning);
    }

    [Test]
    public async Task TableRevokeNamesTheDatabaseGrantBeforeTheGlobalGrant()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON *.* TO {user}");
        await ServerDdlAsync(executor, $"GRANT SELECT, UPDATE ON {db}.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT, UPDATE ON {db}.orders FROM {user}");

        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no SELECT, UPDATE grant on {db}.orders. " +
            $"The grant on {db}.* still gives SELECT, UPDATE. The grant on *.* still gives SELECT.",
            warning);
    }

    [Test]
    public async Task RevokeOfAPrivilegeTheUserDoesNotHaveWarnsAndNamesNoGrant()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}");

        Assert.AreEqual($"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders.", warning);
        Assert.IsEmpty(await ShowGrantsAsync(user));
    }

    [Test]
    public async Task ABroaderGrantThatGivesOtherPrivilegesIsNotNamed()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT INSERT ON {db}.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}");

        Assert.AreEqual($"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders.", warning);
    }

    [Test]
    public async Task RevokeThatRemovesThePrivilegeReturnsNoWarning()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT, INSERT ON {db}.orders TO {user}");

        Assert.IsNull(await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}"));
        CollectionAssert.AreEqual(new[] { ($"{db}.orders", "INSERT") }, await ShowGrantsAsync(user));

        Assert.IsNull(await ServerDdlAsync(executor, $"REVOKE INSERT ON {db}.orders FROM {user}"));
        Assert.IsEmpty(await ShowGrantsAsync(user));
    }

    [Test]
    public async Task AGrantReturnsNoWarning()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");

        Assert.IsNull(await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.* TO {user}"));

        // A repeated GRANT changes nothing, and that is the expected result of a GRANT.
        Assert.IsNull(await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.* TO {user}"));
    }

    [Test]
    public async Task ARepeatedRevokeStillSucceedsAndWarns()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.orders TO {user}");

        Assert.IsNull(await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}"));
        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders.",
            await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}"));
    }

    [Test]
    public async Task APartialRevokeNamesOnlyThePrivilegesItDidNotRemove()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.orders TO {user}");
        await ServerDdlAsync(executor, $"GRANT INSERT ON {db}.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT, INSERT ON {db}.orders FROM {user}");

        Assert.AreEqual(
            $"REVOKE removed SELECT only: {user} has no INSERT grant on {db}.orders. The grant on {db}.* still gives INSERT.",
            warning);
        CollectionAssert.AreEqual(new[] { ($"{db}.*", "INSERT") }, await ShowGrantsAsync(user));
    }

    [Test]
    public async Task RevokeAllOnAPartialGrantReturnsNoWarning()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.orders TO {user}");

        // ALL PRIVILEGES names the privileges that the grant holds, so this removes all it named.
        Assert.IsNull(await ServerDdlAsync(executor, $"REVOKE ALL PRIVILEGES ON {db}.orders FROM {user}"));
        Assert.IsEmpty(await ShowGrantsAsync(user));
    }

    [Test]
    public async Task RevokeAllWithNoGrantAtTheScopeWarns()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT, DELETE ON {db}.* TO {user}");

        string? warning = await ServerDdlAsync(executor, $"REVOKE ALL PRIVILEGES ON {db}.orders FROM {user}");

        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no grant on {db}.orders. The grant on {db}.* still gives SELECT, DELETE.",
            warning);
    }

    [Test]
    public async Task TheNonQueryEntryPointCarriesTheWarning()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
        await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.* TO {user}");

        ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            txnState: null!, database: "", sql: $"REVOKE SELECT ON {db}.orders FROM {user}", parameters: null));

        Assert.AreEqual(
            $"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders. The grant on {db}.* still gives SELECT.",
            result.Warning);
    }

    /// <summary>
    /// A grant that names the id of an earlier account with the same name gives the current account
    /// nothing, so the warning must not name it as a grant that still gives the privilege.
    /// </summary>
    [Test]
    public async Task AGrantLeftByAnEarlierAccountOfTheSameNameIsNotNamed()
    {
        string db = await CreateShopAsync(executor);
        string user = NewUser();
        DatabaseDescriptor database = await executor.OpenDatabase(db);

        await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");

        AuthCatalog raw = await AuthCatalog.OpenAsync(TestNode!, Options, isClusterMode: false);
        await raw.WriteRawGrantForTestingAsync(new GrantRecord
        {
            User = user,
            UserId = "id-of-a-dropped-account",
            Scope = new GrantScope { Kind = GrantScopeKind.Database, DatabaseId = database.Id, DatabaseName = db },
            Privileges = Privilege.Select,
        });

        string? warning = await ServerDdlAsync(executor, $"REVOKE SELECT ON {db}.orders FROM {user}");

        Assert.AreEqual($"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders.", warning);
    }

    // ─── The reported case, with authentication on ────────────────────────────

    private CamusDBOptions AuthOptions => Options with
    {
        AuthenticationEnabled = true,
        AccessTokenServerKey = TokenKey,
        BootstrapSuperuser = "root",
        BootstrapSuperuserPassword = "root-password",
    };

    private static async Task<Principal> LoginAsync(CommandExecutor engine, string user, string password)
    {
        string token = (await engine.LoginAsync(user, password)).Token;
        return await engine.ResolvePrincipalAsync(token);
    }

    /// <summary>
    /// The reported sequence: the <c>REVOKE</c> warns, and the user can still read the table through
    /// the database grant, which is what the warning says.
    /// </summary>
    [Test]
    public async Task TheReportedSequenceWarnsAndTheUserStillReadsTheTable()
    {
        CommandExecutor engine = CreateCommandExecutor(AuthOptions);
        await engine.EnsureBootstrapSuperuserAsync("root", "root-password");
        Principal root = await LoginAsync(engine, "root", "root-password");

        string db = await CreateShopAsync(engine, root);
        await ServerDdlAsync(engine, "CREATE USER reader_u IDENTIFIED BY 'reader-password'", root);
        await ServerDdlAsync(engine, $"GRANT SELECT ON {db}.* TO reader_u", root);

        string? warning = await ServerDdlAsync(engine, $"REVOKE SELECT ON {db}.orders FROM reader_u", root);

        Assert.AreEqual(
            $"REVOKE removed nothing: reader_u has no SELECT grant on {db}.orders. The grant on {db}.* still gives SELECT.",
            warning);

        Principal reader = await LoginAsync(engine, "reader_u", "reader-password");
        DatabaseDescriptor database = await engine.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await engine.ExecuteSQLQuery(
            new ExecuteSQLTicket(tx, db, "SELECT id, amount FROM orders", null, reader));
        await foreach (QueryResultRow _ in cursor) { }
        await database.Transactions.CommitAsync(tx);
    }

    [Test]
    public async Task ASuperuserIsNamedAsKeepingEveryPrivilege()
    {
        CommandExecutor engine = CreateCommandExecutor(AuthOptions);
        await engine.EnsureBootstrapSuperuserAsync("root", "root-password");
        Principal root = await LoginAsync(engine, "root", "root-password");

        string db = await CreateShopAsync(engine, root);

        string? warning = await ServerDdlAsync(engine, $"REVOKE SELECT ON {db}.* FROM root", root);

        Assert.AreEqual(
            $"REVOKE removed nothing: root has no SELECT grant on {db}.*. root is a superuser and keeps every privilege.",
            warning);
    }

    // ─── The warning, through each transport ──────────────────────────────────

    /// <summary>One way a client can send a <c>REVOKE</c>; returns the warning, or null for none.</summary>
    private delegate Task<string?> RunRevoke(string sql);

    private (string Name, RunRevoke Run)[] Transports() =>
    [
        ("REST /execute-sql-non-query", RestNonQueryAsync),
        ("REST /execute-sql-ddl",       RestDdlAsync),
        ("gRPC ExecuteNonQuery",        GrpcUnaryNonQueryAsync),
        ("gRPC ExecuteDdl",             GrpcUnaryDdlAsync),
        ("gRPC BatchExecute",           GrpcBatchNonQueryAsync),
    ];

    private static readonly JsonSerializerOptions WireJson = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private ExecuteSQLController Controller(string sql) =>
        new(executor, coordinator, registry, Logger, Options)
        {
            ControllerContext = Context(new { databaseName = "", sql }),
        };

    private async Task<string?> RestNonQueryAsync(string sql)
    {
        JsonResult result = await Controller(sql).ExecuteNonSQLQuery();
        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, $"{sql} failed over REST: {response.Message}");
        return response.Warning;
    }

    private async Task<string?> RestDdlAsync(string sql)
    {
        JsonResult result = await Controller(sql).ExecuteSQLDDL();
        ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, $"{sql} failed over REST: {response.Message}");
        return response.Warning;
    }

    private static string? NullIfEmpty(string warning) => warning.Length == 0 ? null : warning;

    private async Task<string?> GrpcUnaryNonQueryAsync(string sql)
    {
        NonQueryReply reply = await grpc.ExecuteNonQuery(new SqlRequest { Database = "", Sql = sql }, new TestServerCallContext());
        return NullIfEmpty(reply.Warning);
    }

    private async Task<string?> GrpcUnaryDdlAsync(string sql)
    {
        DdlReply reply = await grpc.ExecuteDdl(new SqlRequest { Database = "", Sql = sql }, new TestServerCallContext());
        return NullIfEmpty(reply.Warning);
    }

    private static bool IsTerminal(BatchExecuteResponse m) => m.PayloadCase is
        BatchExecuteResponse.PayloadOneofCase.NonQuery or
        BatchExecuteResponse.PayloadOneofCase.QueryComplete or
        BatchExecuteResponse.PayloadOneofCase.Error or
        BatchExecuteResponse.PayloadOneofCase.StartReply or
        BatchExecuteResponse.PayloadOneofCase.CommitReply or
        BatchExecuteResponse.PayloadOneofCase.RollbackReply;

    private async Task<string?> GrpcBatchNonQueryAsync(string sql)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = grpc.BatchExecute(reader, writer, new TestServerCallContext());

        reader.Push(new BatchExecuteRequest
        {
            RequestId = 1,
            Kind = BatchStatementKind.NonQuery,
            Request = new SqlRequest { Database = "", Sql = sql },
        });

        BatchExecuteResponse response = await writer.WaitFor(m => m.RequestId == 1 && IsTerminal(m));
        reader.Complete();
        await server;

        Assert.AreEqual(
            BatchExecuteResponse.PayloadOneofCase.NonQuery, response.PayloadCase,
            $"{sql} failed over BatchExecute: {response.Error?.Code} {response.Error?.Message}");
        return NullIfEmpty(response.NonQuery.Warning);
    }

    [Test]
    public async Task EveryTransportReturnsTheWarning()
    {
        string db = await CreateShopAsync(executor);

        foreach ((string name, RunRevoke run) in Transports())
        {
            string user = NewUser();
            await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
            await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.* TO {user}");

            string? warning = await run($"REVOKE SELECT ON {db}.orders FROM {user}");

            Assert.AreEqual(
                $"REVOKE removed nothing: {user} has no SELECT grant on {db}.orders. The grant on {db}.* still gives SELECT.",
                warning, name);
        }
    }

    [Test]
    public async Task EveryTransportReturnsNoWarningForARevokeThatRemoves()
    {
        string db = await CreateShopAsync(executor);

        foreach ((string name, RunRevoke run) in Transports())
        {
            string user = NewUser();
            await ServerDdlAsync(executor, $"CREATE USER {user} IDENTIFIED BY 'x'");
            await ServerDdlAsync(executor, $"GRANT SELECT ON {db}.orders TO {user}");

            Assert.IsNull(await run($"REVOKE SELECT ON {db}.orders FROM {user}"), name);
            Assert.IsEmpty(await ShowGrantsAsync(user), name);
        }
    }
}
