/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Grpc.Core;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;
using Kommander;
using SqlRequest = CamusDB.Grpc.SqlRequest;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A causal token from the future at each REST and gRPC entry point that takes one. The token comes from
/// the client, and the node folds it into the clock that the TTL sweep and the retention of dropped objects
/// use. So the request must fail before the clock moves, and rows that did not expire must stay.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestCausalTokenTransports : BaseTest
{
    private const long DayMs = 24L * 60 * 60 * 1000;

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private CamusDBOptions options = null!;
    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;
    private CamusRowsService rows = null!;
    private string db = null!;

    [SetUp]
    public async Task SetUpTransportsAsync()
    {
        options = Options with
        {
            TtlEnabled = true, TtlSpansPerTable = 1, TtlMaxConcurrentSpansPerNode = 1,
            TtlDefaultSelectRateLimit = 0, TtlDefaultDeleteRateLimit = 0, TtlLoadPauseThreshold = 0,
        };

        (db, _, executor) = await CreateDatabase(options);
        coordinator = new(executor);
        registry = new(options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), options);
        rows = new(executor, coordinator, logger, options);

        // Two rows that expire one day from now.
        await Sql(new { databaseName = db, sql = "CREATE TABLE sessions (id INT64 PRIMARY KEY, expires_at INT64)" }).ExecuteSQLDDL();
        await Sql(new { databaseName = db, sql = $"INSERT INTO sessions (id, expires_at) VALUES (1, {Wall() + DayMs}), (2, {Wall() + DayMs})" }).ExecuteNonSQLQuery();
        await Sql(new { databaseName = db, sql = "ALTER TABLE sessions SET (ttl_expiration_expression = 'expires_at')" }).ExecuteSQLDDL();
    }

    // ─── Helpers ──────────────────────────────────────────────────────────────

    private static long Wall() => DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();

    private long ClockLead()
    {
        IRaft raft = TestNode!.Raft;
        return raft.HybridLogicalClock.SendOrLocalEvent(raft.GetLocalNodeId()).L - Wall();
    }

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private ExecuteSQLController Sql(object body) =>
        new(executor, coordinator, registry, logger, options) { ControllerContext = Context(body) };

    private static object RestToken(long aheadMs) => new { n = 1, l = Wall() + aheadMs, c = 0 };

    private async Task AssertNothingMovedAsync()
    {
        Assert.That(ClockLead(), Is.LessThan(1_000), "a refused token must not move the clock of the node");
        Assert.That(await executor.RunTtlSweepForTestsAsync(), Is.EqualTo(0), "no row expired");

        ExecuteSQLQueryResponse left = (ExecuteSQLQueryResponse)(await Sql(
            new { databaseName = db, sql = "SELECT id FROM sessions" }).ExecuteSQLQuery()).Value!;
        Assert.That(left.Total, Is.EqualTo(2), left.Message);
    }

    // ─── REST ─────────────────────────────────────────────────────────────────

    [Test]
    public async Task RestSqlQuery_RefusesAFutureToken()
    {
        JsonResult result = await Sql(new
        {
            databaseName = db, sql = "SELECT id FROM sessions", causalToken = RestToken(30 * DayMs),
        }).ExecuteSQLQuery();
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)result.Value!;

        Assert.That(response.Status, Is.EqualTo("failed"));
        Assert.That(response.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), response.Message);
        Assert.That(result.StatusCode, Is.EqualTo(409));
        await AssertNothingMovedAsync();
    }

    [Test]
    public async Task RestSqlQueryStream_RefusesAFutureToken()
    {
        ExecuteSQLController stream = Sql(new
        {
            databaseName = db, sql = "SELECT id FROM sessions", causalToken = RestToken(30 * DayMs),
        });
        await stream.ExecuteSQLQueryStream();
        Stream body = stream.Response.Body;
        body.Seek(0, SeekOrigin.Begin);

        Assert.That(await new StreamReader(body, Encoding.UTF8).ReadToEndAsync(), Does.Contain(CamusDBErrorCodes.TransactionMustRetry));
        await AssertNothingMovedAsync();
    }

    [Test]
    public async Task RestTableQuery_RefusesAFutureToken()
    {
        QueryController controller = new(executor, coordinator, logger, options)
        {
            ControllerContext = Context(new { databaseName = db, tableName = "sessions", causalToken = RestToken(30 * DayMs) }),
        };
        QueryResponse response = (QueryResponse)(await controller.Query()).Value!;

        Assert.That(response.Status, Is.EqualTo("failed"));
        Assert.That(response.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), response.Message);
        await AssertNothingMovedAsync();
    }

    [TestCase("ReadCommitted", "ReadWrite")]
    [TestCase("Serializable", "ReadWrite")]
    [TestCase("Serializable", "ReadOnly")]
    public async Task RestStartTransaction_RefusesAFutureToken(string isolationLevel, string transactionMode)
    {
        JsonResult result = await StartAsync(isolationLevel, transactionMode, RestToken(30 * DayMs));
        StartTransactionResponse response = (StartTransactionResponse)result.Value!;

        Assert.That(response.Status, Is.EqualTo("failed"));
        Assert.That(response.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), response.Message);
        Assert.That(result.StatusCode, Is.EqualTo(409));
        await AssertNothingMovedAsync();
    }

    /// <summary>
    /// A token three seconds ahead is the token of a commit on a node whose clock is fast. An explicit
    /// Serializable read-only transaction then reads later than the token, and its queries run.
    /// </summary>
    [Test]
    public async Task RestSerializableReadOnlyTransaction_ReadsAfterItsToken()
    {
        long token = Wall() + 3_000;
        StartTransactionResponse started = (StartTransactionResponse)(await StartAsync(
            "Serializable", "ReadOnly", new { n = 1, l = token, c = 0 })).Value!;
        Assert.That(started.Status, Is.EqualTo("ok"), started.Message);

        KvTransaction tx = coordinator.GetState(started.TxnIdPT, started.TxnIdCounter);
        Assert.That(tx.ReadTimestamp.L, Is.GreaterThanOrEqualTo(token));

        ExecuteSQLQueryResponse read = (ExecuteSQLQueryResponse)(await Sql(new
        {
            databaseName = db, txnIdPT = started.TxnIdPT, txnIdCounter = started.TxnIdCounter, sql = "SELECT id FROM sessions",
        }).ExecuteSQLQuery()).Value!;
        Assert.That(read.Total, Is.EqualTo(2), read.Message);
    }

    private async Task<JsonResult> StartAsync(string isolationLevel, string transactionMode, object causalToken)
    {
        TransactionsController controller = new(executor, coordinator, logger, options)
        {
            ControllerContext = Context(new { databaseName = db, isolationLevel, transactionMode, causalToken }),
        };
        return await controller.StartTransaction();
    }

    // ─── gRPC ─────────────────────────────────────────────────────────────────

    private async Task AssertRefusedAsync(AsyncTestDelegate call)
    {
        RpcException error = Assert.ThrowsAsync<RpcException>(call)!;

        Assert.That(error.StatusCode, Is.EqualTo(StatusCode.Aborted), error.Status.Detail);
        Assert.That(error.Trailers.GetValue("camus-error-code"), Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry));
        await AssertNothingMovedAsync();
    }

    [Test]
    public Task GrpcQuery_RefusesAFutureToken() => AssertRefusedAsync(() => grpc.ExecuteQuery(
        new SqlRequest { Database = db, Sql = "SELECT id FROM sessions", CausalTokenN = 1, CausalTokenL = Wall() + 30 * DayMs },
        new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext()));

    [Test]
    public Task GrpcStartTransaction_RefusesAFutureToken() => AssertRefusedAsync(() => grpc.StartTransaction(
        new StartTxnRequest { Database = db, CausalTokenN = 1, CausalTokenL = Wall() + 30 * DayMs },
        new TestServerCallContext()));

    [Test]
    public Task GrpcRowQuery_RefusesAFutureToken() => AssertRefusedAsync(() => rows.Query(
        new RowQueryRequest { Database = db, Table = "sessions", CausalTokenN = 1, CausalTokenL = Wall() + 30 * DayMs },
        new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext()));

    [TestCase(BatchStatementKind.Query)]
    [TestCase(BatchStatementKind.Start)]
    public async Task GrpcBatch_RefusesAFutureToken(BatchStatementKind kind)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = grpc.BatchExecute(reader, writer, new TestServerCallContext());

        reader.Push(new BatchExecuteRequest
        {
            RequestId = 1,
            Kind = kind,
            Request = new SqlRequest { Database = db, Sql = "SELECT id FROM sessions", CausalTokenN = 1, CausalTokenL = Wall() + 30 * DayMs },
        });
        BatchExecuteResponse last = await writer.WaitFor(m => m.RequestId == 1 && m.PayloadCase is
            BatchExecuteResponse.PayloadOneofCase.Error or
            BatchExecuteResponse.PayloadOneofCase.QueryComplete or
            BatchExecuteResponse.PayloadOneofCase.StartReply).WaitAsync(TimeSpan.FromSeconds(30));
        reader.Complete();
        await server.WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(last.PayloadCase, Is.EqualTo(BatchExecuteResponse.PayloadOneofCase.Error));
        Assert.That(last.Error.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry), last.Error.Message);
        await AssertNothingMovedAsync();
    }
}
