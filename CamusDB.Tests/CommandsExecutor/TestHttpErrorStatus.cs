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
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Grpc.Core;
using Kahuna.Shared.KeyValue;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The HTTP status of each error code. Load balancers, proxies and HTTP retry middleware read only the
/// status, so a client error or a retryable conflict must not return 500, which tells them that the
/// node failed. The map is a pure function, so these tests need no engine.
/// </summary>
[TestFixture]
public sealed class TestHttpErrorStatusMap
{
    [TestCase(CamusDBErrorCodes.TransactionConflict, 409)]
    [TestCase(CamusDBErrorCodes.TransactionMustRetry, 409)]
    [TestCase(CamusDBErrorCodes.TransactionLifetimeExceeded, 409)]
    [TestCase(CamusDBErrorCodes.TableDoesntExist, 404)]
    [TestCase(CamusDBErrorCodes.IndexDoesntExist, 404)]
    [TestCase(CamusDBErrorCodes.UnknownKey, 404)]
    [TestCase(CamusDBErrorCodes.SqlSyntaxError, 400)]
    [TestCase(CamusDBErrorCodes.UnknownColumn, 400)]
    [TestCase(CamusDBErrorCodes.NotNullViolation, 400)]
    [TestCase(CamusDBErrorCodes.ValueTooLong, 400)]
    [TestCase(CamusDBErrorCodes.SchemaLimitExceeded, 400)]
    [TestCase(CamusDBErrorCodes.InvalidIndexExpression, 400)]
    [TestCase(CamusDBErrorCodes.DuplicateUniqueKeyValue, 409)]
    [TestCase(CamusDBErrorCodes.DuplicatePrimaryKey, 409)]
    [TestCase(CamusDBErrorCodes.DatabaseHasLiveDescendants, 409)]
    [TestCase(CamusDBErrorCodes.DatabaseNameReserved, 400)]
    [TestCase(CamusDBErrorCodes.InvalidConfig, 400)]
    public void ClientErrorsAndRetryableConflicts_HaveAClientStatus(string code, int status)
        => Assert.AreEqual(status, CamusDBErrorCodes.GetHttpStatus(code), code);

    [TestCase(CamusDBErrorCodes.DatabaseNameReserved, StatusCode.InvalidArgument)]
    [TestCase(CamusDBErrorCodes.InvalidConfig, StatusCode.FailedPrecondition)]
    public void ClientErrors_HaveAClientStatusOverGrpc(string code, StatusCode status)
        => Assert.AreEqual(status, GrpcErrorMapper.GetGrpcStatus(code), code);

    /// <summary>A fault of the server keeps 500, and so does a code with no entry.</summary>
    [TestCase(CamusDBErrorCodes.SystemSpaceCorrupt)]
    [TestCase(CamusDBErrorCodes.InvalidInternalOperation)]
    [TestCase(CamusDBErrorCodes.StorageCorrupted)]
    [TestCase(CamusDBErrorCodes.TransactionKillRollbackFailed)]
    [TestCase(CamusDBErrorCodes.TransactionFinalizeUnresolved)]
    [TestCase("CADB9999")]
    public void ServerFaults_Keep500(string code)
        => Assert.AreEqual(500, CamusDBErrorCodes.GetHttpStatus(code), code);

    /// <summary>
    /// The codes that gRPC reports as a caller error but HTTP reports as 500, each with the reason.
    /// </summary>
    private static readonly Dictionary<string, string> ServerFaultOverHttp = new(StringComparer.Ordinal)
    {
        // The row codecs raise it for a stored type tag they do not know, which is a fault of the server.
        [CamusDBErrorCodes.UnknownType] = "also raised by the row codecs for an unknown stored type",

        // The dispatchers raise it for a syntax tree the parser should not produce.
        [CamusDBErrorCodes.InvalidAstStmt] = "also raised for a syntax tree the parser should not produce",

        // The commit path raises it when the coordinator session is gone and the outcome is not known.
        [CamusDBErrorCodes.TransactionAlreadyCompleted] = "also raised when the outcome of a commit is not known",

        // The outcome of the commit is not known yet; the same commit must be sent again.
        [CamusDBErrorCodes.TransactionFinalizeUnresolved] = "the server does not know the outcome of the commit yet",
    };

    private static readonly HashSet<StatusCode> GrpcCallerStatuses =
    [
        StatusCode.InvalidArgument,
        StatusCode.OutOfRange,
        StatusCode.NotFound,
        StatusCode.AlreadyExists,
        StatusCode.FailedPrecondition,
        StatusCode.Aborted,
        StatusCode.PermissionDenied,
        StatusCode.Unauthenticated,
        StatusCode.Cancelled,
    ];

    /// <summary>
    /// Each code that the gRPC map reports as a caller error gets a 4xx status over HTTP, except the
    /// codes in <see cref="ServerFaultOverHttp"/>. This test fails when a new code gets a gRPC entry
    /// but no HTTP entry, which is how the client errors of this fixture fell through to 500.
    /// </summary>
    [Test]
    public void EveryCodeThatGrpcReportsAsACallerError_HasA4xxStatus()
    {
        List<string> codes = typeof(CamusDBErrorCodes)
            .GetFields(BindingFlags.Public | BindingFlags.Static)
            .Where(f => f.IsLiteral && f.FieldType == typeof(string))
            .Select(f => (string)f.GetRawConstantValue()!)
            .ToList();

        Assert.That(codes, Has.Count.GreaterThan(100), "the reflection found the error codes");

        List<string> mismatches = [];

        foreach (string code in codes)
        {
            if (!GrpcCallerStatuses.Contains(GrpcErrorMapper.GetGrpcStatus(code)))
                continue;

            int status = CamusDBErrorCodes.GetHttpStatus(code);
            bool clientStatus = status is >= 400 and < 500;

            if (ServerFaultOverHttp.ContainsKey(code))
            {
                if (clientStatus)
                    mismatches.Add($"{code}: HTTP {status}, but the list of server faults names it");
            }
            else if (!clientStatus)
            {
                mismatches.Add($"{code}: gRPC {GrpcErrorMapper.GetGrpcStatus(code)}, HTTP {status}");
            }
        }

        Assert.That(mismatches, Is.Empty, string.Join(Environment.NewLine, mismatches));
    }
}

/// <summary>
/// The status of a client error and of a retryable conflict on the SQL endpoints that a client uses:
/// <c>/execute-sql-query</c>, <c>/execute-sql-query-stream</c>, <c>/execute-sql-non-query</c> and
/// <c>/execute-sql-ddl</c>. The controllers are driven in-process with no HTTP pipeline, so the
/// assertions read the response objects that the controllers return.
/// </summary>
internal sealed class HttpErrorStatusScenarios
{
    private static readonly JsonSerializerOptions CamelCase = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private readonly CommandExecutor executor;
    private readonly ILogger<ICamusDB> logger;
    private readonly CamusDBOptions options;
    private readonly HttpTransactionCoordinator coordinator;
    private readonly PreparedStatementRegistry registry;

    public HttpErrorStatusScenarios(CommandExecutor executor, ILogger<ICamusDB> logger, CamusDBOptions options)
    {
        this.executor = executor;
        this.logger = logger;
        this.options = options;
        coordinator = new(executor);
        registry = new(options);
    }

    /// <summary>Creates <c>robots (id INT64 PRIMARY KEY, name STRING NOT NULL)</c> with the row (1, 'alpha').</summary>
    public async Task SeedAsync(string db)
    {
        JsonResult create = await Sql(new { databaseName = db, sql = "CREATE TABLE robots (id INT64 PRIMARY KEY NOT NULL, name STRING NOT NULL)" }).ExecuteSQLDDL();
        Assert.IsNull(create.StatusCode, Describe(create));

        JsonResult insert = await Sql(new { databaseName = db, sql = "INSERT INTO robots (id, name) VALUES (1, 'alpha')" }).ExecuteNonSQLQuery();
        Assert.IsNull(insert.StatusCode, Describe(insert));
    }

    public async Task QueryEndpoint(string db)
    {
        AssertFailed(await Sql(new { databaseName = db, sql = "SELECT * FROM no_such_table" }).ExecuteSQLQuery(),
            404, CamusDBErrorCodes.TableDoesntExist);
        AssertFailed(await Sql(new { databaseName = db, sql = "SELEC 1" }).ExecuteSQLQuery(),
            400, CamusDBErrorCodes.SqlSyntaxError);
        AssertFailed(await Sql(new { databaseName = db, sql = "SELECT missing_column FROM robots" }).ExecuteSQLQuery(),
            400, CamusDBErrorCodes.UnknownColumn);
    }

    /// <summary>A stream that fails before its first byte answers with the status of the code.</summary>
    public async Task QueryStreamEndpoint(string db)
    {
        foreach ((string sql, int status, string code) in new[]
                 {
                     ("SELECT * FROM no_such_table", 404, CamusDBErrorCodes.TableDoesntExist),
                     ("SELEC 1", 400, CamusDBErrorCodes.SqlSyntaxError),
                 })
        {
            ExecuteSQLController controller = Sql(new { databaseName = db, sql });
            await controller.ExecuteSQLQueryStream();

            string body = ReadBody(controller);
            Assert.AreEqual(status, controller.Response.StatusCode, body);
            StringAssert.Contains($"\"code\":\"{code}\"", body);
        }
    }

    public async Task NonQueryEndpoint(string db)
    {
        AssertFailed(await Sql(new { databaseName = db, sql = "INSERT INTO no_such_table (id) VALUES (1)" }).ExecuteNonSQLQuery(),
            404, CamusDBErrorCodes.TableDoesntExist);
        AssertFailed(await Sql(new { databaseName = db, sql = "INSERT INTO robots (id, name) VALUE (2, 'beta')" }).ExecuteNonSQLQuery(),
            400, CamusDBErrorCodes.SqlSyntaxError);
        AssertFailed(await Sql(new { databaseName = db, sql = "INSERT INTO robots (id, name) VALUES (1, 'again')" }).ExecuteNonSQLQuery(),
            409, CamusDBErrorCodes.DuplicateUniqueKeyValue);
        AssertFailed(await Sql(new { databaseName = db, sql = "INSERT INTO robots (id, name) VALUES (3, NULL)" }).ExecuteNonSQLQuery(),
            400, CamusDBErrorCodes.NotNullViolation);
    }

    public async Task DdlEndpoint(string db)
    {
        AssertFailed(await Sql(new { databaseName = db, sql = "DROP TABLE no_such_table" }).ExecuteSQLDDL(),
            404, CamusDBErrorCodes.TableDoesntExist);
        AssertFailed(await Sql(new { databaseName = db, sql = "CREATE TABL gadgets (id INT64 PRIMARY KEY NOT NULL)" }).ExecuteSQLDDL(),
            400, CamusDBErrorCodes.SqlSyntaxError);
    }

    /// <summary>
    /// An autocommit write that meets a row lock held by an older transaction fails with the retryable
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/> and HTTP 409. Read Committed, because the
    /// endpoint replays a Serializable autocommit statement on a conflict.
    /// </summary>
    public async Task HeldRowLock_IsA409Conflict(string db)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction holder = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite, locking: KeyValueTransactionLocking.Pessimistic);

        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(holder, db, "SELECT id FROM robots WHERE id = 1 FOR UPDATE", null));
            Assert.AreEqual(1, (await cursor.ToListAsync()).Count);

            JsonResult result = await Sql(new
            {
                databaseName = db,
                sql = "UPDATE robots SET name = 'beta' WHERE id = 1",
                isolationLevel = "ReadCommitted",
                locking = "Pessimistic",
            }).ExecuteNonSQLQuery();

            AssertFailed(result, 409, CamusDBErrorCodes.TransactionConflict);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(holder);
        }
    }

    /// <summary>
    /// <c>/create-db</c>, <c>/drop-db</c> and <c>/close-db</c> answer with the status of the code, as the
    /// SQL endpoints do.
    /// </summary>
    public async Task AdminDatabaseEndpoints(string db)
    {
        string missing = "nodb" + Guid.NewGuid().ToString("n")[..12];

        AssertFailed(await CreateDb(new { databaseName = db }), 409, CamusDBErrorCodes.DatabaseAlreadyExists);
        AssertFailed(await CreateDb(new { databaseName = "_system" }), 400, CamusDBErrorCodes.DatabaseNameReserved);
        AssertFailed(await CreateDb(new { databaseName = "" }), 400, CamusDBErrorCodes.InvalidInput);
        AssertFailed(await DropDb(new { databaseName = missing }), 404, CamusDBErrorCodes.DatabaseDoesntExist);
        AssertFailed(await CloseDb(new { databaseName = missing }), 404, CamusDBErrorCodes.DatabaseDoesntExist);
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private ExecuteSQLController Sql(object body) =>
        new(executor, coordinator, registry, logger, options) { ControllerContext = Context(body) };

    private Task<JsonResult> CreateDb(object body) =>
        new CreateDatabaseController(executor, coordinator, logger, options) { ControllerContext = Context(body) }.CreateDatabase();

    private Task<JsonResult> DropDb(object body) =>
        new DropDatabaseController(executor, coordinator, logger, options) { ControllerContext = Context(body) }.DropDatabase();

    private Task<JsonResult> CloseDb(object body) =>
        new CloseDatabaseController(executor, coordinator, logger, options) { ControllerContext = Context(body) }.CloseDatabase();

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, CamelCase));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private static string ReadBody(ControllerBase controller)
    {
        Stream body = controller.Response.Body;
        body.Seek(0, SeekOrigin.Begin);
        using StreamReader reader = new(body, Encoding.UTF8, leaveOpen: true);
        return reader.ReadToEnd();
    }

    private static (string? Status, string? Code, string? Message) Read(JsonResult result)
    {
        object value = result.Value!;
        Type type = value.GetType();
        return ((string?)type.GetProperty("Status")!.GetValue(value),
                (string?)type.GetProperty("Code")!.GetValue(value),
                (string?)type.GetProperty("Message")!.GetValue(value));
    }

    private static string Describe(JsonResult result)
    {
        (string? status, string? code, string? message) = Read(result);
        return $"{result.StatusCode} {status} {code}: {message}";
    }

    /// <summary>Reads Status, Code and Message from any of the response DTOs, which share those names.</summary>
    private static void AssertFailed(JsonResult result, int status, string code)
    {
        (string? responseStatus, string? responseCode, string? message) = Read(result);

        Assert.AreEqual("failed", responseStatus, message);
        Assert.AreEqual(code, responseCode, message);
        Assert.AreEqual(status, result.StatusCode, message);
    }
}

/// <summary>The status of client errors and conflicts on the SQL endpoints, on a standalone engine.</summary>
[TestFixture]
public sealed class TestHttpErrorStatus : BaseTest
{
    [Test] public Task QueryEndpoint() => Run((s, db) => s.QueryEndpoint(db));
    [Test] public Task QueryStreamEndpoint() => Run((s, db) => s.QueryStreamEndpoint(db));
    [Test] public Task NonQueryEndpoint() => Run((s, db) => s.NonQueryEndpoint(db));
    [Test] public Task DdlEndpoint() => Run((s, db) => s.DdlEndpoint(db));
    [Test] public Task HeldRowLock_IsA409Conflict() => Run((s, db) => s.HeldRowLock_IsA409Conflict(db));
    [Test] public Task AdminDatabaseEndpoints() => Run((s, db) => s.AdminDatabaseEndpoints(db));

    private async Task Run(Func<HttpErrorStatusScenarios, string, Task> scenario)
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        HttpErrorStatusScenarios scenarios = new(executor, logger, Options);
        await scenarios.SeedAsync(db);
        await scenario(scenarios, db);
    }

    /// <summary>
    /// A login on a node with no token key fails with a server fault and HTTP 500. The configuration of
    /// the node is wrong, and the caller of the login cannot fix it.
    /// </summary>
    [Test]
    public void LoginOnANodeWithoutATokenKey_IsAServerFault()
    {
        CommandExecutor executor = CreateCommandExecutor(Options with { AccessTokenServerKey = "" });

        CamusDBException e = Assert.ThrowsAsync<CamusDBException>(() => executor.LoginAsync("someone", "secret"))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInternalOperation, e.Code, e.Message);
        Assert.AreEqual(500, CamusDBErrorCodes.GetHttpStatus(e.Code));
    }
}

/// <summary>The status of client errors and conflicts on the SQL endpoints, on a cluster-mode engine.</summary>
[TestFixture]
public sealed class TestHttpErrorStatusCluster : SharedNodeBaseTest
{
    [Test] public Task QueryEndpoint() => Run((s, db) => s.QueryEndpoint(db));
    [Test] public Task QueryStreamEndpoint() => Run((s, db) => s.QueryStreamEndpoint(db));
    [Test] public Task NonQueryEndpoint() => Run((s, db) => s.NonQueryEndpoint(db));
    [Test] public Task DdlEndpoint() => Run((s, db) => s.DdlEndpoint(db));
    [Test] public Task HeldRowLock_IsA409Conflict() => Run((s, db) => s.HeldRowLock_IsA409Conflict(db));
    [Test] public Task AdminDatabaseEndpoints() => Run((s, db) => s.AdminDatabaseEndpoints(db));

    private async Task Run(Func<HttpErrorStatusScenarios, string, Task> scenario)
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        HttpErrorStatusScenarios scenarios = new(executor, logger, Options);
        await scenarios.SeedAsync(db);
        await scenario(scenarios, db);
    }
}
