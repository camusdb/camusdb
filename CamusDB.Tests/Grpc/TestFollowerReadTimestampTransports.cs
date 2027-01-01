/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using Kahuna;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Catalogs;
using CamusDB.Grpc;
using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.CommandsExecutor;

namespace CamusDB.Tests.Grpc;

/// <summary>
/// <c>AS OF SYSTEM TIME follower_read_timestamp()</c> through the REST controllers and the gRPC service,
/// with inline SQL and with a prepared statement. Each form reads the clock again at every execution, also
/// when the statement was parsed and prepared long before.
///
/// <para>The node runs with a commit admission window of 3 seconds, so the function reads 5 seconds back.
/// The checks at 2.5 seconds after a change fail if the window is left out of that age.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestFollowerReadTimestampTransports : BaseTest
{
    private const int AdmissionLagMs = 3_000;
    private const int ReadAgeMs = AdmissionLagMs + 2_000;

    private const string Sql = "SELECT score FROM leaderboard AS OF SYSTEM TIME follower_read_timestamp() WHERE id = 1";

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;

    protected override void ConfigureNodeOptions(EmbeddedKahunaOptions options) => options.CommitAdmissionLagMs = AdmissionLagMs;

    [SetUp]
    public void SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    [Test]
    public async Task EveryTransport_ReadsThePastOfEachExecution()
    {
        string db = "db" + Guid.NewGuid().ToString("n");
        await Rest(new { sql = $"CREATE DATABASE {db}" }).ExecuteSQLDDL();
        await Rest(new { databaseName = db, sql = "CREATE TABLE leaderboard (id int64 PRIMARY KEY NOT NULL, score int64)" }).ExecuteSQLDDL();
        await WriteAsync(db, "INSERT INTO leaderboard (id, score) VALUES (1, 10)");

        string restHandle = await PrepareRestAsync(db);
        ChannelAsyncStreamReader<BatchExecuteRequest> requests = new();
        ObservingStreamWriter<BatchExecuteResponse> responses = new();
        Task stream = grpc.BatchExecute(requests, responses, new TestServerCallContext());
        int grpcHandle = await PrepareGrpcAsync(requests, responses, db);
        int requestId = 1;

        (string Name, Func<Task<long>> Read)[] forms =
        [
            ("REST, inline", () => ReadRestAsync(new { databaseName = db, sql = Sql })),
            ("REST, prepared", () => ReadRestAsync(new { statementId = restHandle })),
            ("gRPC, inline", () => ReadGrpcAsync(db)),
            ("gRPC, prepared", () => ReadGrpcPreparedAsync(requests, responses, grpcHandle, ++requestId)),
        ];

        // The row must exist at the time that the first reads ask for.
        await Task.Delay(ReadAgeMs + 500);

        Stopwatch sinceUpdate = Stopwatch.StartNew();
        await WriteAsync(db, "UPDATE leaderboard SET score = 20 WHERE id = 1");

        foreach ((string name, Func<Task<long>> read) in forms)
            Assert.That(await read(), Is.EqualTo(10), $"{name}, just after the change");

        // Older than the margin alone, and more recent than the window plus the margin.
        await WaitUntilAsync(sinceUpdate, ReadAgeMs - 2_500);

        foreach ((string name, Func<Task<long>> read) in forms)
            Assert.That(await read(), Is.EqualTo(10), $"{name}, {sinceUpdate.ElapsedMilliseconds} ms after the change");

        await WaitUntilAsync(sinceUpdate, ReadAgeMs + 1_000);

        foreach ((string name, Func<Task<long>> read) in forms)
            Assert.That(await read(), Is.EqualTo(20), $"{name}, {sinceUpdate.ElapsedMilliseconds} ms after the change");

        requests.Complete();
        await stream;
    }

    [Test]
    public async Task AnyOtherFunction_IsRefusedWithTheCodeOfTheClause()
    {
        string db = "db" + Guid.NewGuid().ToString("n");
        await Rest(new { sql = $"CREATE DATABASE {db}" }).ExecuteSQLDDL();
        await Rest(new { databaseName = db, sql = "CREATE TABLE leaderboard (id int64 PRIMARY KEY NOT NULL, score int64)" }).ExecuteSQLDDL();

        const string sql = "SELECT score FROM leaderboard AS OF SYSTEM TIME now()";

        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)(await Rest(new { databaseName = db, sql }).ExecuteSQLQuery()).Value!;
        Assert.That(response.Status, Is.EqualTo("failed"));
        Assert.That(response.Code, Is.EqualTo(CamusDBErrorCodes.InvalidAsOfSystemTime));

        PrepareStatementResponse prepared = (PrepareStatementResponse)(await Statements(new { databaseName = db, sql }).PrepareSQLStatement()).Value!;
        Assert.That(prepared.Status, Is.EqualTo("failed"));
        Assert.That(prepared.Code, Is.EqualTo(CamusDBErrorCodes.InvalidAsOfSystemTime));
    }

    private static async Task WaitUntilAsync(Stopwatch since, int elapsedMs)
    {
        TimeSpan left = TimeSpan.FromMilliseconds(elapsedMs) - since.Elapsed;

        if (left > TimeSpan.Zero)
            await Task.Delay(left);
    }

    // ─── REST ─────────────────────────────────────────────────────────────────

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private ExecuteSQLController Rest(object body) =>
        new(executor, coordinator, registry, logger, Options) { ControllerContext = Context(body) };

    private PreparedStatementsController Statements(object body) =>
        new(executor, coordinator, registry, logger, Options) { ControllerContext = Context(body) };

    private async Task WriteAsync(string db, string sql)
    {
        ExecuteNonSQLQueryResponse response =
            (ExecuteNonSQLQueryResponse)(await Rest(new { databaseName = db, sql }).ExecuteNonSQLQuery()).Value!;
        Assert.That(response.Status, Is.EqualTo("ok"), response.Message);
    }

    private async Task<string> PrepareRestAsync(string db)
    {
        PrepareStatementResponse response =
            (PrepareStatementResponse)(await Statements(new { databaseName = db, sql = Sql }).PrepareSQLStatement()).Value!;
        Assert.That(response.Status, Is.EqualTo("ok"), response.Message);
        return response.StatementId!;
    }

    private async Task<long> ReadRestAsync(object body)
    {
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)(await Rest(body).ExecuteSQLQuery()).Value!;
        Assert.That(response.Status, Is.EqualTo("ok"), response.Message);
        Assert.That(response.Total, Is.EqualTo(1));
        return response.Rows.Rows[0].Row["score"].LongValue;
    }

    // ─── gRPC ─────────────────────────────────────────────────────────────────

    private async Task<long> ReadGrpcAsync(string db)
    {
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await grpc.ExecuteQuery(new SqlRequest { Database = db, Sql = Sql }, writer, new TestServerCallContext());

        return writer.Written.Single(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Row).Row.Values[0].Int64Value;
    }

    private static async Task<int> PrepareGrpcAsync(
        ChannelAsyncStreamReader<BatchExecuteRequest> requests, ObservingStreamWriter<BatchExecuteResponse> responses, string db)
    {
        requests.Push(new BatchExecuteRequest
        {
            RequestId = 1,
            Kind = BatchStatementKind.Prepare,
            Request = new SqlRequest { Database = db, Sql = Sql },
        });

        return (await responses.WaitFor(m => m.RequestId == 1 && m.PayloadCase == BatchExecuteResponse.PayloadOneofCase.PrepareReply))
            .PrepareReply.StatementId;
    }

    private static async Task<long> ReadGrpcPreparedAsync(
        ChannelAsyncStreamReader<BatchExecuteRequest> requests, ObservingStreamWriter<BatchExecuteResponse> responses,
        int statementId, int requestId)
    {
        requests.Push(new BatchExecuteRequest
        {
            RequestId = requestId,
            Kind = BatchStatementKind.Query,
            Request = new SqlRequest { StatementId = statementId },
        });

        BatchExecuteResponse last = await responses.WaitFor(m => m.RequestId == requestId && m.PayloadCase is
            BatchExecuteResponse.PayloadOneofCase.QueryComplete or BatchExecuteResponse.PayloadOneofCase.Error);
        Assert.That(last.PayloadCase, Is.EqualTo(BatchExecuteResponse.PayloadOneofCase.QueryComplete), last.Error?.Message);

        return responses.Written
            .Single(m => m.RequestId == requestId && m.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Row)
            .Row.Values[0].Int64Value;
    }
}
