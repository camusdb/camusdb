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
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A statement that returns no rows, sent to a query entry point: the two REST query endpoints, the gRPC call
/// and the gRPC batch op. The refusal names the statement and the entry point that runs it, with or without a
/// database in the request, and it is an error of the client.
///
/// <para>Before, the answer depended on the request: "DatabaseName is required" without a database, also for
/// <c>CANCEL QUERY</c>, which needs none, and "Unknown query AST stmt" with HTTP 500 with one.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestQueryEndpointRefusals : BaseTest
{
    /// <summary>Each entry point that answers with rows.</summary>
    public enum Transport { RestQuery, RestQueryStream, GrpcQuery, GrpcBatchQuery }

    /// <summary>One statement that the query entry points refuse, and the name its refusal gives it.</summary>
    private sealed record Refused(string Command, string Sql);

    /// <summary>
    /// A statement of each family. The refusal comes before the statement runs, so the objects they name need
    /// not exist.
    /// </summary>
    private static IEnumerable<Refused> RefusedStatements() =>
    [
        new("CANCEL QUERY", "CANCEL QUERY '1-999999'"),
        new("KILL TRANSACTION", "KILL TRANSACTION '1-999999'"),
        new("FLUSH PRIVILEGES", "FLUSH PRIVILEGES"),
        new("FLUSH SESSIONS", "FLUSH SESSIONS"),
        new("SET CLUSTER SETTING", "SET CLUSTER SETTING query_result_cache_max_entries = 1"),
        new("CREATE USER", "CREATE USER qe_user IDENTIFIED BY 'qe-password-1'"),
        new("GRANT", "GRANT SELECT ON d.* TO qe_user"),
        new("CREATE DATABASE", "CREATE DATABASE qe_never_made"),
        new("ALTER DATABASE ... DROP ALIAS", "ALTER DATABASE d DROP ALIAS old_name"),
        new("BEGIN EDITION", "BEGIN EDITION 'v1'"),
        new("INSERT without RETURNING", "INSERT INTO t (id, n) VALUES (9, 9)"),
        new("INSERT without RETURNING", "INSERT INTO t (id, n) SELECT id + 10, n FROM t"),
        new("UPSERT without RETURNING", "UPSERT INTO t (id, n) VALUES (1, 9)"),
        new("UPDATE without RETURNING", "UPDATE t SET n = 9 WHERE id = 1"),
        new("DELETE without RETURNING", "DELETE FROM t WHERE id = 1"),
        new("DELETE without RETURNING", "WITH old AS (SELECT id FROM t) DELETE FROM t WHERE id IN (SELECT id FROM old)"),
        new("CREATE TABLE", "CREATE TABLE never_made (id INT64 PRIMARY KEY)"),
        new("CREATE TABLE", "CREATE TABLE never_made AS SELECT id FROM t"),
        new("TRUNCATE TABLE", "TRUNCATE TABLE t"),
        new("CREATE INDEX", "CREATE INDEX never_made ON t (n)"),
        new("CREATE VIEW", "CREATE OR REPLACE VIEW never_made AS SELECT id FROM t"),
        new("REFRESH MATERIALIZED VIEW", "REFRESH MATERIALIZED VIEW never_made"),
        new("COMMENT", "COMMENT ON TABLE t IS 'note'"),
        new("CALL", "CALL never_made()"),
        new("EVICT CACHE", "EVICT CACHE ALL"),
    ];

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private ILogger<ICamusDB> Logger => logger;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;

    /// <summary>A database whose table <c>t</c> holds one row, id 1 with n 5.</summary>
    private string database = "";

    [SetUp]
    public async Task SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);

        database = "qeref" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: database, ifNotExists: false));
        TrackDatabase(database, executor);

        await grpc.ExecuteDdl(new SqlRequest { Database = database, Sql = "CREATE TABLE t (id INT64 PRIMARY KEY, n INT64)" }, new TestServerCallContext());
        await RunNonQuery("INSERT INTO t (id, n) VALUES (1, 5)");
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    // ─── Transport helpers ────────────────────────────────────────────────────

    /// <summary>
    /// The answer of one statement: a null code when it ran. <c>ClientError</c> is true when the transport
    /// reports the failure as a mistake of the client: HTTP 400, or gRPC INVALID_ARGUMENT. A batch op has no
    /// status of its own, so it is null there.
    /// </summary>
    private readonly record struct Answer(string? Code, string? Message, bool? ClientError);

    private static bool IsRest(Transport transport) => transport <= Transport.RestQueryStream;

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

    private async Task<Answer> SendRest(Transport transport, object body)
    {
        ExecuteSQLController controller = new(executor, coordinator, registry, Logger, Options) { ControllerContext = Context(body) };

        if (transport == Transport.RestQuery)
        {
            JsonResult result = await controller.ExecuteSQLQuery();
            ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)result.Value!;
            return response.Status == "ok" ? default : new Answer(response.Code, response.Message, result.StatusCode == 400);
        }

        await controller.ExecuteSQLQueryStream();
        controller.Response.Body.Position = 0;
        using StreamReader reader = new(controller.Response.Body);

        // The last line is the trailer of a stream, or the whole error body.
        string last = (await reader.ReadToEndAsync()).Split('\n', StringSplitOptions.RemoveEmptyEntries)[^1];
        using JsonDocument json = JsonDocument.Parse(last);
        JsonElement root = json.RootElement;

        return root.GetProperty("status").GetString() == "ok"
            ? default
            : new Answer(root.GetProperty("code").GetString(), root.GetProperty("message").GetString(), controller.Response.StatusCode == 400);
    }

    private async Task<Answer> SendGrpc(Transport transport, SqlRequest request)
    {
        if (transport == Transport.GrpcBatchQuery)
            return (await SendBatch((BatchStatementKind.Query, request)))[0];

        try
        {
            await grpc.ExecuteQuery(request, new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext());
            return default;
        }
        catch (global::Grpc.Core.RpcException error)
        {
            return new Answer(
                error.Trailers.GetValue("camus-error-code"), error.Status.Detail,
                error.StatusCode == global::Grpc.Core.StatusCode.InvalidArgument);
        }
    }

    /// <summary>Sends the ops on one batch stream, each after the answer of the one before, and returns the answers in order.</summary>
    private async Task<Answer[]> SendBatch(params (BatchStatementKind Kind, SqlRequest Request)[] ops)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = grpc.BatchExecute(reader, writer, new TestServerCallContext());
        Answer[] answers = new Answer[ops.Length];

        for (int i = 0; i < ops.Length; i++)
        {
            int id = i + 1;
            reader.Push(new BatchExecuteRequest { RequestId = id, Kind = ops[i].Kind, Request = ops[i].Request });

            BatchExecuteResponse response = await writer.WaitFor(m => m.RequestId == id && m.PayloadCase is
                BatchExecuteResponse.PayloadOneofCase.QueryComplete or BatchExecuteResponse.PayloadOneofCase.PrepareReply or
                BatchExecuteResponse.PayloadOneofCase.Error);

            if (response.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Error)
                answers[i] = new Answer(response.Error.Code, response.Error.Message, null);
        }

        reader.Complete();
        await server;
        return answers;
    }

    /// <summary>Sends <paramref name="sql"/>, in the transaction of <paramref name="handle"/> when given.</summary>
    private Task<Answer> Send(Transport transport, string sql, string db, TxnHandle? handle = null)
    {
        if (IsRest(transport))
            return SendRest(transport, new { databaseName = db, sql, txnIdPT = handle?.TxnIdPt ?? 0, txnIdCounter = handle?.TxnIdCounter ?? 0 });

        SqlRequest request = new() { Database = db, Sql = sql };
        if (handle is not null)
            request.TxnHandle = handle;

        return SendGrpc(transport, request);
    }

    private async Task RunNonQuery(string sql, TxnHandle? handle = null)
    {
        SqlRequest request = new() { Database = database, Sql = sql };
        if (handle is not null)
            request.TxnHandle = handle;

        await grpc.ExecuteNonQuery(request, new TestServerCallContext());
    }

    private async Task<TxnHandle> Begin() =>
        await grpc.StartTransaction(new StartTxnRequest { Database = database }, new TestServerCallContext());

    /// <summary>The committed (id, n) pairs of <c>t</c>, by id.</summary>
    private async Task<(long, long)[]> Rows()
    {
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await grpc.ExecuteQuery(new SqlRequest { Database = database, Sql = "SELECT id, n FROM t ORDER BY id" }, writer, new TestServerCallContext());
        return writer.Written
            .Where(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Row)
            .Select(m => (m.Row.Values[0].Int64Value, m.Row.Values[1].Int64Value))
            .ToArray();
    }

    /// <summary>The entry point that a refusal names for a statement that is not a transaction command.</summary>
    private static string NonQueryEndpoint(Transport transport) => transport switch
    {
        Transport.GrpcQuery => "ExecuteNonQuery",
        Transport.GrpcBatchQuery => "a NON_QUERY op",
        _ => "/execute-sql-non-query",
    };

    private static void AssertRefused(Answer answer, string statement, string alternative, string sql = "")
    {
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, answer.Code, $"{sql}: {answer.Message}");
        Assert.AreEqual($"{statement} returns no rows, so a query endpoint cannot run it. Use {alternative} instead.", answer.Message, sql);
        Assert.AreNotEqual(false, answer.ClientError, $"{sql}: the failure is a mistake of the client");
    }

    // ─── Refused statements ───────────────────────────────────────────────────

    /// <summary>One test for all the statements of a transport, because each test creates a database.</summary>
    [Test]
    public async Task AStatementWithoutRows_IsRefusedByName_WithAndWithoutADatabase([Values] Transport transport)
    {
        foreach (Refused refused in RefusedStatements())
        {
            AssertRefused(await Send(transport, refused.Sql, database), refused.Command, NonQueryEndpoint(transport), refused.Sql);
            AssertRefused(await Send(transport, refused.Sql, ""), refused.Command, NonQueryEndpoint(transport), refused.Sql + " (no database)");
        }

        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows(), "the refused statements changed nothing");
    }

    /// <summary>No SQL endpoint runs these three, so the refusal names the call that does their work.</summary>
    [TestCase(Transport.RestQuery, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.RestQueryStream, "/start-transaction", "/commit-transaction", "/rollback-transaction")]
    [TestCase(Transport.GrpcQuery, "StartTransaction", "CommitTransaction", "RollbackTransaction")]
    [TestCase(Transport.GrpcBatchQuery, "a START op", "a COMMIT op", "a ROLLBACK op")]
    public async Task ATransactionCommand_NamesTheCallThatDoesIt(Transport transport, string begin, string commit, string rollback)
    {
        AssertRefused(await Send(transport, "BEGIN", database), "BEGIN", begin);
        AssertRefused(await Send(transport, "COMMIT", database), "COMMIT", commit);
        AssertRefused(await Send(transport, "ROLLBACK", ""), "ROLLBACK", rollback);
    }

    /// <summary>An execution of a prepared statement has no syntax tree, so the answer comes from the stored statement.</summary>
    [TestCase("CANCEL QUERY @id", "CANCEL QUERY")]
    [TestCase("UPSERT INTO t (id, n) VALUES (1, @id)", "UPSERT without RETURNING")]
    public async Task APreparedStatementWithoutRows_IsRefusedByName(string sql, string statement)
    {
        PreparedStatementsController prepare = new(executor, coordinator, registry, Logger, Options)
        {
            ControllerContext = Context(new { databaseName = database, sql }),
        };
        string? id = ((PrepareStatementResponse)(await prepare.PrepareSQLStatement()).Value!).StatementId;
        object execution = new { statementId = id, positionalParameters = new object[] { new { type = (int)ColumnType.Integer64, longValue = 9L } } };

        AssertRefused(await SendRest(Transport.RestQuery, execution), statement, "/execute-sql-non-query");
        AssertRefused(await SendRest(Transport.RestQueryStream, execution), statement, "/execute-sql-non-query");

        SqlRequest byId = new() { StatementId = 1 };
        byId.PositionalParameters.Add(new Value { Int64Value = 9 });
        Answer[] batch = await SendBatch(
            (BatchStatementKind.Prepare, new SqlRequest { Database = database, Sql = sql }), (BatchStatementKind.Query, byId));

        Assert.IsNull(batch[0].Code, batch[0].Message);
        AssertRefused(batch[1], statement, "a NON_QUERY op");
        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
    }

    // ─── In an open transaction ───────────────────────────────────────────────

    /// <summary>A refused statement is a failed statement of the transaction, so the write before it is not stored.</summary>
    [Test]
    public async Task ARefusedWrite_EndsTheOpenTransaction([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);

        AssertRefused(await Send(transport, "UPDATE t SET n = 0 WHERE id = 1", database, handle), "UPDATE without RETURNING", NonQueryEndpoint(transport));

        Assert.ThrowsAsync<global::Grpc.Core.RpcException>(() => grpc.CommitTransaction(handle, new TestServerCallContext()));
        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
        Assert.AreEqual(0, coordinator.OpenExplicitCount, "the transaction gave its slot back");
    }

    /// <summary>
    /// A cancel, a kill and a flush run beside the transaction, so their failure does not end it on the
    /// endpoints that run them. Sending one to the wrong endpoint does not end it either.
    /// </summary>
    [Test]
    public async Task ARefusedStatementThatRunsBesideTheTransaction_LeavesItOpen([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);

        AssertRefused(await Send(transport, "CANCEL QUERY '1-999999'", database, handle), "CANCEL QUERY", NonQueryEndpoint(transport));
        AssertRefused(await Send(transport, "KILL TRANSACTION '1-999999'", database, handle), "KILL TRANSACTION", NonQueryEndpoint(transport));
        AssertRefused(await Send(transport, "FLUSH SESSIONS", database, handle), "FLUSH SESSIONS", NonQueryEndpoint(transport));

        await grpc.CommitTransaction(handle, new TestServerCallContext());
        CollectionAssert.AreEqual(new[] { (1L, 15L) }, await Rows());
    }

    // ─── Statements that the query entry points run ───────────────────────────

    /// <summary>
    /// The refusal must not catch a statement that these entry points run: a write with a RETURNING list, and
    /// SET TRANSACTION, which returns no rows and which a client can send to either kind of entry point.
    /// </summary>
    [Test]
    public async Task AStatementThatTheQueryEntryPointsRun_StillRuns([Values] Transport transport)
    {
        string[] statements =
        [
            "SELECT id FROM t", "SELECT id FROM t FOR UPDATE", "EXPLAIN SELECT id FROM t", "SHOW TABLES", "SHOW GRANTS FOR PUBLIC", "ANALYZE t",
            "UPDATE t SET n = 5 WHERE id = 1 RETURNING id", "WITH a AS (SELECT 1 AS x) UPDATE t SET n = 5 WHERE id = 1 RETURNING id",
            "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        ];

        foreach (string sql in statements)
        {
            Answer answer = await Send(transport, sql, database);
            Assert.IsNull(answer.Code, $"{sql}: {answer.Message}");
        }
    }

    [Test]
    public async Task SetTransaction_RunsInAnOpenTransaction([Values] Transport transport)
    {
        TxnHandle handle = await Begin();

        Answer answer = await Send(transport, "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", database, handle);
        Assert.IsNull(answer.Code, answer.Message);

        await RunNonQuery("UPDATE t SET n = 6 WHERE id = 1", handle);
        await grpc.CommitTransaction(handle, new TestServerCallContext());
        CollectionAssert.AreEqual(new[] { (1L, 6L) }, await Rows());
    }

    /// <summary>A server-level query needs no database, and a database query without one still says so.</summary>
    [Test]
    public async Task AQueryWithoutADatabase_KeepsItsAnswer([Values] Transport transport)
    {
        Answer serverLevel = await Send(transport, "SHOW QUERIES", "");
        Assert.IsNull(serverLevel.Code, serverLevel.Message);

        Answer select = await Send(transport, "SELECT id FROM t", "");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, select.Code);
        StringAssert.Contains("DatabaseName is required", select.Message);
    }

    // ─── The list against the engine ──────────────────────────────────────────

    /// <summary>
    /// The query dispatch of the engine has no branch for a statement that the transports refuse. If it gains
    /// one, <see cref="StatementScope.RunsOnQueryPath"/> must list the statement, or no client can reach it.
    /// </summary>
    [Test]
    public async Task TheEngineHasNoQueryBranch_ForARefusedStatement()
    {
        foreach (Refused refused in RefusedStatements())
        {
            KvTransaction tx = await coordinator.StartAsync(database);
            try
            {
                CamusDBException unknown = Assert.ThrowsAsync<CamusDBException>(
                    () => executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, database, refused.Sql, parameters: null)), refused.Sql)!;
                Assert.AreEqual(CamusDBErrorCodes.InvalidAstStmt, unknown.Code, $"{refused.Sql}: {unknown.Message}");
            }
            finally
            {
                await coordinator.RollbackIfNotCompletedAsync(tx);
            }
        }
    }
}
