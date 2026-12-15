/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A request body that is not valid JSON is a client error on every REST endpoint that reads a body:
/// <see cref="CamusDBErrorCodes.InvalidInput"/>, HTTP 400, and no error-level log line. A raw
/// <see cref="JsonException"/> that reaches a generic catch answers HTTP 500 and logs a stack trace,
/// so a load balancer counts a typo in a client request as a fault of the node.
///
/// <para>The controllers are driven in-process with no HTTP pipeline. Each body fails in the parse
/// step, before the engine sees the request, so no database is needed. The peer is loopback over
/// HTTPS with authentication off, which lets the backup and cluster admin gates pass to the parse.</para>
/// </summary>
[TestFixture]
public sealed class TestHttpMalformedBody : BaseTest
{
    private const string NotValidJson = "The request body is not valid JSON";

    private static readonly JsonSerializerOptions CamelCase = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>
    /// A truncated object, a bare word, and a property with no value. Each one is malformed for every
    /// request type. A value of the wrong type is not in the list, because a request type without that
    /// property skips it.
    /// </summary>
    private static readonly string[] MalformedBodies = ["{", "not json", "{\"databaseName\":"];

    [TestCaseSource(nameof(MalformedBodies))]
    public async Task EveryEndpoint_AnswersAMalformedBodyWithCADB0400(string body)
    {
        CommandExecutor executor = CreateCommandExecutor(Options);
        HttpTransactionCoordinator coordinator = new(executor);
        PreparedStatementRegistry registry = new(Options);
        LevelRecordingLogger log = new();

        // The dashboard sign-in reads its body only when the dashboard and authentication are on. The
        // options of the controller change, and the engine keeps its own.
        CamusDBOptions dashboardOptions = Options with { DashboardEnabled = true, AuthenticationEnabled = true };

        List<(string Route, Func<Task<IActionResult>> Call, bool HasCode)> endpoints =
        [
            ("/login", async () => await new AuthController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Login(), true),
            ("/v1/dashboard/login", () => new DashboardAuthController(executor, coordinator, log, dashboardOptions) { ControllerContext = Context(body) }.SignIn(), true),
            ("/v1/backups/incremental", async () => await new BackupController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.TakeIncrementalBackup(), true),
            ("/v1/restore", async () => await new BackupController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Restore(), true),
            ("/v1/cluster/replication-factor", async () => await Cluster(executor, coordinator, log, body).SetReplicationFactor(), false),
            ("/v1/cluster/transfer-leadership", async () => await Cluster(executor, coordinator, log, body).TransferLeadership(), false),
            ("/v1/cluster/split-range", async () => await Cluster(executor, coordinator, log, body).SplitRange(), false),
            ("/create-db", async () => await new CreateDatabaseController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.CreateDatabase(), true),
            ("/drop-db", async () => await new DropDatabaseController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.DropDatabase(), true),
            ("/close-db", async () => await new CloseDatabaseController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.CloseDatabase(), true),
            ("/create-table", async () => await new CreateTableController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.CreateTable(), true),
            ("/insert", async () => await new InsertController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Insert(), true),
            ("/update", async () => await new UpdateController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Update(), true),
            ("/delete", async () => await new DeleteController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Delete(), true),
            ("/query", async () => await new QueryController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.Query(), true),
            ("/query-by-id", async () => await new QueryController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.QueryById(), true),
            ("/prepare-sql-statement", async () => await new PreparedStatementsController(executor, coordinator, registry, log, Options) { ControllerContext = Context(body) }.PrepareSQLStatement(), true),
            ("/close-sql-statement", async () => await new PreparedStatementsController(executor, coordinator, registry, log, Options) { ControllerContext = Context(body) }.CloseSQLStatement(), true),
            ("/start-transaction", async () => await new TransactionsController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.StartTransaction(), true),
            ("/commit-transaction", async () => await new TransactionsController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.CommitTransaction(), true),
            ("/rollback-transaction", async () => await new TransactionsController(executor, coordinator, log, Options) { ControllerContext = Context(body) }.RollbackTransaction(), true),
            ("/execute-sql-query", async () => await Sql(executor, coordinator, registry, log, body).ExecuteSQLQuery(), true),
            ("/execute-sql-non-query", async () => await Sql(executor, coordinator, registry, log, body).ExecuteNonSQLQuery(), true),
            ("/execute-sql-ddl", async () => await Sql(executor, coordinator, registry, log, body).ExecuteSQLDDL(), true),
        ];

        foreach ((string route, Func<Task<IActionResult>> call, bool hasCode) in endpoints)
        {
            int errorsBefore = log.ErrorCount;

            IActionResult action = await call();

            JsonResult result = action as JsonResult
                ?? throw new AssertionException($"{route}: expected a JsonResult, got {action.GetType().Name}");

            string response = JsonSerializer.Serialize(result.Value, CamelCase);

            Assert.AreEqual(400, result.StatusCode, $"{route}: {response}");
            StringAssert.Contains(NotValidJson, response, route);
            if (hasCode)
                StringAssert.Contains($"\"code\":\"{CamusDBErrorCodes.InvalidInput}\"", response, route);

            Assert.AreEqual(errorsBefore, log.ErrorCount, $"{route} logged at error level: {log.LastError}");
        }

        // The stream endpoint fails before its first byte, so it writes the error with the status.
        ExecuteSQLController stream = Sql(executor, coordinator, registry, log, body);
        await stream.ExecuteSQLQueryStream();

        string streamed = ReadResponse(stream);
        Assert.AreEqual(400, stream.Response.StatusCode, streamed);
        StringAssert.Contains(NotValidJson, streamed);
        StringAssert.Contains($"\"code\":\"{CamusDBErrorCodes.InvalidInput}\"", streamed);

        Assert.AreEqual(0, log.ErrorCount, log.LastError);
    }

    private ClusterController Cluster(CommandExecutor executor, HttpTransactionCoordinator coordinator, ILogger<ICamusDB> log, string body) =>
        new(executor, coordinator, log, Options, TestNode!) { ControllerContext = Context(body) };

    private ExecuteSQLController Sql(CommandExecutor executor, HttpTransactionCoordinator coordinator, PreparedStatementRegistry registry, ILogger<ICamusDB> log, string body) =>
        new(executor, coordinator, registry, log, Options) { ControllerContext = Context(body) };

    private static ControllerContext Context(string body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(body);
        DefaultHttpContext http = new();
        http.Request.Method = "POST";
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.ContentType = "application/json";
        http.Request.Host = new HostString("localhost:5095");
        http.Request.Headers["Sec-Fetch-Site"] = "same-origin";
        http.Request.IsHttps = true;
        http.Connection.RemoteIpAddress = IPAddress.Loopback;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private static string ReadResponse(ControllerBase controller)
    {
        Stream body = controller.Response.Body;
        body.Seek(0, SeekOrigin.Begin);
        using StreamReader reader = new(body, Encoding.UTF8, leaveOpen: true);
        return reader.ReadToEnd();
    }

    /// <summary>Counts the entries at error level or above and keeps the last one.</summary>
    private sealed class LevelRecordingLogger : ILogger<ICamusDB>
    {
        private readonly object sync = new();

        private int errorCount;

        private string lastError = "";

        public int ErrorCount
        {
            get { lock (sync) return errorCount; }
        }

        public string LastError
        {
            get { lock (sync) return lastError; }
        }

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (logLevel < LogLevel.Error)
                return;

            lock (sync)
            {
                errorCount++;
                lastError = formatter(state, exception);
            }
        }
    }
}
