/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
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
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Sends one statement to any SQL entry point of a host: the REST endpoints, the gRPC calls and the gRPC batch
/// ops. The answer has one shape for all of them, so a test can state one rule for every transport.
/// </summary>
internal abstract class SqlEndpointFixture : BaseTest
{
    /// <summary>Each SQL entry point.</summary>
    public enum Transport
    {
        RestQuery, RestQueryStream, GrpcQuery, GrpcBatchQuery,
        RestNonQuery, GrpcNonQuery, GrpcBatchNonQuery,
        RestDdl, GrpcDdl,
    }

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private protected ILogger<ICamusDB> Logger => logger;

    private protected CommandExecutor executor = null!;
    private protected HttpTransactionCoordinator coordinator = null!;
    private protected PreparedStatementRegistry registry = null!;
    private protected CamusSqlService grpc = null!;

    /// <summary>A database whose table <c>t</c> holds one row, id 1 with n 5.</summary>
    private protected string database = "";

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
    private protected readonly record struct Answer(string? Code, string? Message, bool? ClientError);

    private protected static bool IsRest(Transport transport) =>
        transport is Transport.RestQuery or Transport.RestQueryStream or Transport.RestNonQuery or Transport.RestDdl;

    private protected static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private protected async Task<Answer> SendRest(Transport transport, object body)
    {
        ExecuteSQLController controller = new(executor, coordinator, registry, Logger, Options) { ControllerContext = Context(body) };

        if (transport == Transport.RestQuery)
        {
            JsonResult result = await controller.ExecuteSQLQuery();
            ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)result.Value!;
            return response.Status == "ok" ? default : new Answer(response.Code, response.Message, result.StatusCode == 400);
        }

        if (transport == Transport.RestNonQuery)
        {
            JsonResult result = await controller.ExecuteNonSQLQuery();
            ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)result.Value!;
            return response.Status == "ok" ? default : new Answer(response.Code, response.Message, result.StatusCode == 400);
        }

        if (transport == Transport.RestDdl)
        {
            JsonResult result = await controller.ExecuteSQLDDL();
            ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)result.Value!;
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

    private protected async Task<Answer> SendGrpc(Transport transport, SqlRequest request)
    {
        if (transport == Transport.GrpcBatchQuery)
            return (await SendBatch((BatchStatementKind.Query, request)))[0];

        if (transport == Transport.GrpcBatchNonQuery)
            return (await SendBatch((BatchStatementKind.NonQuery, request)))[0];

        try
        {
            if (transport == Transport.GrpcNonQuery)
                await grpc.ExecuteNonQuery(request, new TestServerCallContext());
            else if (transport == Transport.GrpcDdl)
                await grpc.ExecuteDdl(request, new TestServerCallContext());
            else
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
    private protected async Task<Answer[]> SendBatch(params (BatchStatementKind Kind, SqlRequest Request)[] ops)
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
                BatchExecuteResponse.PayloadOneofCase.QueryComplete or BatchExecuteResponse.PayloadOneofCase.NonQuery or
                BatchExecuteResponse.PayloadOneofCase.PrepareReply or
                BatchExecuteResponse.PayloadOneofCase.Error);

            if (response.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Error)
                answers[i] = new Answer(response.Error.Code, response.Error.Message, null);
        }

        reader.Complete();
        await server;
        return answers;
    }

    /// <summary>Sends <paramref name="sql"/>, in the transaction of <paramref name="handle"/> when given.</summary>
    private protected Task<Answer> Send(Transport transport, string sql, string db, TxnHandle? handle = null)
    {
        if (IsRest(transport))
            return SendRest(transport, new { databaseName = db, sql, txnIdPT = handle?.TxnIdPt ?? 0, txnIdCounter = handle?.TxnIdCounter ?? 0 });

        SqlRequest request = new() { Database = db, Sql = sql };
        if (handle is not null)
            request.TxnHandle = handle;

        return SendGrpc(transport, request);
    }

    private protected async Task RunNonQuery(string sql, TxnHandle? handle = null)
    {
        SqlRequest request = new() { Database = database, Sql = sql };
        if (handle is not null)
            request.TxnHandle = handle;

        await grpc.ExecuteNonQuery(request, new TestServerCallContext());
    }

    private protected async Task<TxnHandle> Begin() =>
        await grpc.StartTransaction(new StartTxnRequest { Database = database }, new TestServerCallContext());

    /// <summary>The committed (id, n) pairs of <c>t</c>, by id.</summary>
    private protected async Task<(long, long)[]> Rows()
    {
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await grpc.ExecuteQuery(new SqlRequest { Database = database, Sql = "SELECT id, n FROM t ORDER BY id" }, writer, new TestServerCallContext());
        return writer.Written
            .Where(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Row)
            .Select(m => (m.Row.Values[0].Int64Value, m.Row.Values[1].Int64Value))
            .ToArray();
    }

    /// <summary>
    /// Prepares <paramref name="sql"/>, which has one placeholder, and runs it by its handle with the value 9 on
    /// the given REST endpoint.
    /// </summary>
    private protected async Task<Answer> SendRestPrepared(Transport transport, string sql)
    {
        PreparedStatementsController prepare = new(executor, coordinator, registry, Logger, Options)
        {
            ControllerContext = Context(new { databaseName = database, sql }),
        };
        PrepareStatementResponse prepared = (PrepareStatementResponse)(await prepare.PrepareSQLStatement()).Value!;
        Assert.AreEqual("ok", prepared.Status, prepared.Message);

        return await SendRest(transport, new
        {
            statementId = prepared.StatementId,
            positionalParameters = new object[] { new { type = (int)ColumnType.Integer64, longValue = 9L } },
        });
    }

    /// <summary>Prepares <paramref name="sql"/> on a batch stream, and runs it by its handle with the value 9 as an op of the given kind.</summary>
    private protected async Task<Answer> SendBatchPrepared(BatchStatementKind kind, string sql)
    {
        SqlRequest byId = new() { StatementId = 1 };
        byId.PositionalParameters.Add(new Value { Int64Value = 9 });
        Answer[] answers = await SendBatch((BatchStatementKind.Prepare, new SqlRequest { Database = database, Sql = sql }), (kind, byId));

        Assert.IsNull(answers[0].Code, answers[0].Message);
        return answers[1];
    }

    /// <summary>
    /// Sends <paramref name="sql"/>, which this entry point refuses, on a transaction that takes no more statements.
    /// The answer is the error of the transaction: a client whose transaction was killed must learn that its writes
    /// are gone.
    /// </summary>
    private protected async Task AssertTheErrorOfTheTransactionComesFirst(Transport transport, string sql)
    {
        TxnHandle handle = await Begin();
        await RunNonQuery("UPDATE t SET n = n + 10 WHERE id = 1", handle);
        await RunNonQuery($"KILL TRANSACTION '{await OnlyOpenTransaction()}'");

        Answer killed = await Send(transport, sql, database, handle);
        Assert.AreEqual(CamusDBErrorCodes.TransactionKilled, killed.Code, killed.Message);

        Answer unknown = await Send(transport, sql, database, new TxnHandle { TxnIdPt = 1, TxnIdCounter = 1 });
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, unknown.Code);
        Assert.AreEqual("Unknown transaction", unknown.Message);

        CollectionAssert.AreEqual(new[] { (1L, 5L) }, await Rows());
    }

    /// <summary>The id that SHOW TRANSACTIONS gives to the one transaction that is open.</summary>
    private async Task<string> OnlyOpenTransaction()
    {
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await grpc.ExecuteQuery(new SqlRequest { Sql = "SHOW TRANSACTIONS" }, writer, new TestServerCallContext());

        QueryStreamMessage schema = writer.Written.Single(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Schema);
        QueryStreamMessage row = writer.Written.Single(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Row);
        int column = schema.Schema.Columns.Select(c => c.Name).ToList().IndexOf("transaction_id");
        return row.Row.Values[column].StringValue;
    }

    /// <summary>The failure is <c>CADB0400</c> with this message, and the transport reports it as a mistake of the client.</summary>
    private protected static void AssertInvalidInput(Answer answer, string message, string sql)
    {
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, answer.Code, $"{sql}: {answer.Message}");
        Assert.AreEqual(message, answer.Message, sql);
        Assert.AreNotEqual(false, answer.ClientError, $"{sql}: the failure is a mistake of the client");
    }
}
