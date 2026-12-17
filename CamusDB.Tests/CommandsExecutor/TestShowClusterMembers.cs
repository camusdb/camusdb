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
using System.Linq;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.SQLParser;
using CamusDB.Tests.Grpc;
using ProtoQueryStreamMessage = CamusDB.Grpc.QueryStreamMessage;
using SqlRequest = CamusDB.Grpc.SqlRequest;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>SHOW CLUSTER MEMBERS</c> on a standalone node, through the engine and through each transport.
///
/// <para>The Raft roster of a standalone node also names the two quorum witnesses, which are not
/// nodes, so the statement must list the local node only.</para>
///
/// <para>The statement is server-level: it opens no database and runs with no transaction. Each
/// transport makes its own routing decision for such a statement, and a statement missing from that
/// decision fails on the empty database name. Engine tests cannot see that failure, so these tests
/// drive the transports too. The rows of a real cluster are in <c>TestClusterShowClusterMembers</c>.</para>
/// </summary>
[TestFixture]
internal sealed class TestShowClusterMembers : BaseTest
{
    private const string Statement = "SHOW CLUSTER MEMBERS";

    private static readonly string[] ExpectedColumns = ["node_id", "endpoint", "role", "joined_version"];

    private ILogger<ICamusDB> Logger => logger;
    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;

    private string LocalEndpoint => TestNode!.Raft.GetLocalEndpoint();

    [SetUp]
    public async Task SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);

        // The node commits its first roster after the start, so a read can come before it.
        long deadline = Environment.TickCount64 + 30_000;
        while (TestNode!.Raft.GetMembership().Members.Count == 0 && Environment.TickCount64 < deadline)
            await Task.Delay(20);
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private ExecuteSQLController Sql(object body) =>
        new(executor, coordinator, registry, Logger, Options) { ControllerContext = Context(body) };

    private void AssertLocalNodeOnly(ExecuteSQLQueryResponse response)
    {
        Assert.AreEqual("ok", response.Status, response.Message);
        Assert.AreEqual(ExpectedColumns, response.Columns.Select(c => c.Name).ToArray());
        Assert.AreEqual(1, response.Total);
        Assert.AreEqual(LocalEndpoint, response.Rows.Rows[0].Row["endpoint"].StrValue);
    }

    [Test]
    public async Task StandaloneNodeListsItselfAndNoWitness()
    {
        Assert.Greater(TestNode!.Raft.GetMembership().Members.Count, 1,
            "the roster of a standalone node names the witnesses, or this test proves nothing");

        QuerySchemaHolder schema = new();
        (DatabaseDescriptor? descriptor, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: null!, database: "", sql: Statement, parameters: null), schemaOut: schema);

        List<QueryResultRow> rows = await cursor.ToListAsync();

        Assert.IsNull(descriptor, "the statement opens no database");
        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(LocalEndpoint, rows[0].Row["endpoint"].StrValue);
        Assert.AreEqual("voter", rows[0].Row["role"].StrValue);
        Assert.AreEqual(TestNode.Raft.GetLocalNodeId(), rows[0].Row["node_id"].LongValue);
        Assert.AreEqual(1, rows[0].Row["joined_version"].LongValue);

        // A client decodes by position, so the declared schema is the contract.
        Assert.AreEqual(ExpectedColumns, schema.Schema!.Select(c => c.Name).ToArray());
        CollectionAssert.AreEquivalent(ExpectedColumns, rows[0].Row.Keys);

        foreach (DerivedColumnSchema column in schema.Schema!)
            Assert.AreEqual(column.Type, rows[0].Row[column.Name].Type, column.Name);
    }

    /// <summary>A database in scope plays no part, also one that does not exist.</summary>
    [Test]
    public async Task RestQueryEndpointAnswersWithAndWithoutADatabase()
    {
        string db = "cm" + Guid.NewGuid().ToString("n")[..8];
        await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        foreach (object body in new object[]
        {
            new { sql = Statement },
            new { databaseName = db, sql = Statement },
            new { databaseName = "nosuchdatabase", sql = Statement },
        })
        {
            JsonResult result = await Sql(body).ExecuteSQLQuery();
            AssertLocalNodeOnly((ExecuteSQLQueryResponse)result.Value!);
        }
    }

    [Test]
    public async Task RestStreamingEndpointStreamsTheMember()
    {
        ExecuteSQLController controller = Sql(new { sql = Statement });
        await controller.ExecuteSQLQueryStream();

        Stream stream = controller.Response.Body;
        stream.Seek(0, SeekOrigin.Begin);
        string body = await new StreamReader(stream, Encoding.UTF8).ReadToEndAsync();

        Assert.AreEqual(200, controller.Response.StatusCode, body);
        StringAssert.Contains("\"joined_version\"", body, "the schema header must precede the rows");
        StringAssert.Contains(LocalEndpoint, body);
        StringAssert.Contains("\"status\":\"ok\"", body, "the trailer reports the terminal status");
    }

    [Test]
    public async Task PreparedStatementRunsWithoutADatabase()
    {
        Assert.IsTrue(PreparedStatementBinder.IsPreparable(NodeType.ShowClusterMembers));

        PreparedStatementsController statements =
            new(executor, coordinator, registry, Logger, Options) { ControllerContext = Context(new { databaseName = "", sql = Statement }) };

        PrepareStatementResponse prepared = (PrepareStatementResponse)(await statements.PrepareSQLStatement()).Value!;
        Assert.AreEqual("ok", prepared.Status, prepared.Message);

        JsonResult result = await Sql(new { statementId = prepared.StatementId }).ExecuteSQLQuery();
        AssertLocalNodeOnly((ExecuteSQLQueryResponse)result.Value!);
    }

    [Test]
    public async Task GrpcQueryStreamsSchemaAndRow()
    {
        CamusSqlService grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance,
            new ForegroundRequestGauge(), Options);

        CapturingStreamWriter<ProtoQueryStreamMessage> writer = new();
        await grpc.ExecuteQuery(
            new SqlRequest { Database = "", Sql = Statement }, writer, new TestServerCallContext(CancellationToken.None));

        ProtoQueryStreamMessage schema = writer.Written.Single(m => m.Schema is not null);
        Assert.AreEqual(ExpectedColumns, schema.Schema.Columns.Select(c => c.Name).ToArray());

        ProtoQueryStreamMessage row = writer.Written.Single(m => m.Row is not null);
        Assert.AreEqual(LocalEndpoint, row.Row.Values[Array.IndexOf(ExpectedColumns, "endpoint")].StringValue);
        Assert.AreEqual("voter", row.Row.Values[Array.IndexOf(ExpectedColumns, "role")].StringValue);
    }
}
