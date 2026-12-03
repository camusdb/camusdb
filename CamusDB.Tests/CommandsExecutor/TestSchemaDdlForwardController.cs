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
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Services;
using CamusConfig = CamusDB.Core.CamusDBConfig;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Exercises <see cref="SchemaDdlForwardController"/> directly (no HTTP pipeline).
/// Covers four C2 gaps: leader gate (503 when not leader), DTO→ticket reconstruction,
/// execute-as-leader, and CamusDBException → failed response mapping.
///
/// One shared in-memory <see cref="EmbeddedKahuna"/> node elects itself leader so
/// every "leader" test exercises the real path: IsSchemaLeaderAsync → executor →
/// response body.
/// </summary>
[TestFixture]
public sealed class TestSchemaDdlForwardController
{
    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
    };

    private EmbeddedKahuna? node;
    private CommandExecutor? executor;

    [OneTimeSetUp]
    public async Task OneTimeSetUp()
    {
        node = new EmbeddedKahuna(new EmbeddedKahunaOptions
        {
            ReadIOThreads = 1,
            WriteIOThreads = 1,
            NodeName = $"ctrl-test-{Guid.NewGuid():N}",
            Storage = "memory",
            WalStorage = "memory",
            InitialPartitions = 1,
        }.WithTestNodeDefaults());

        await node.StartAsync(CancellationToken.None);
        await node.WaitForLeaderAsync("warmup", CancellationToken.None);

        executor = new CommandExecutor(
            new CommandValidator(CamusDBOptions.Default),
            new CatalogsManager(NullLogger<ICamusDB>.Instance),
            NullLogger<ICamusDB>.Instance, CamusDBOptions.Default,
            sharedNode: node,
            isClusterMode: true
        );
    }

    [OneTimeTearDown]
    public async Task OneTimeTearDown()
    {
        if (executor is not null) await executor.DisposeAsync();
        if (node is not null) await node.DisposeAsync();
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    /// <summary>
    /// Builds a controller wired to <paramref name="executor"/> with
    /// <paramref name="clusterNode"/> exposed through HttpContext.RequestServices.
    /// Pass <c>null</c> for <paramref name="clusterNode"/> to simulate a
    /// standalone / non-leader node.  Optionally supply a
    /// <paramref name="opCache"/> to enable operationId dedup.
    /// </summary>
    private SchemaDdlForwardController BuildController(
        string jsonBody,
        EmbeddedKahuna? clusterNode = null,
        DdlOperationIdCache? opCache = null)
    {
        HttpTransactionCoordinator txCoord = new(executor!);

        SchemaDdlForwardController controller = new(
            executor!,
            txCoord,
            NullLogger<ICamusDB>.Instance
        , CamusDBOptions.Default);

        byte[] bodyBytes = Encoding.UTF8.GetBytes(jsonBody);
        DefaultHttpContext httpContext = new()
        {
            RequestServices = new SingleServiceProvider(clusterNode, opCache)
        };
        httpContext.Request.Body = new MemoryStream(bodyBytes);
        httpContext.Request.ContentLength = bodyBytes.Length;

        controller.ControllerContext = new ControllerContext { HttpContext = httpContext };
        return controller;
    }

    private static SchemaDdlForwardResponse? ExtractResponse(JsonResult result)
        => result.Value as SchemaDdlForwardResponse;

    private async Task<string> CreateTestDatabaseAsync()
    {
        string dbname = Guid.NewGuid().ToString("n");
        await executor!.CreateDatabase(new CreateDatabaseTicket(dbname, ifNotExists: false));
        return dbname;
    }

    private async Task DropTestDatabaseAsync(string dbname)
    {
        try
        {
            await executor!.CloseDatabase(new CloseDatabaseTicket(dbname));
            string dataPath = System.IO.Path.Combine(CamusConfig.DataDirectory, dbname);
            if (System.IO.Directory.Exists(dataPath))
                System.IO.Directory.Delete(dataPath, recursive: true);
        }
        catch { }
    }

    // ── Schema ack endpoint ───────────────────────────────────────────────────

    [Test]
    public async Task ForwardSchemaAck_OnTheSchemaLeader_RecordsTheAckAndAnswersOk()
    {
        string dbname = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor database = await executor!.OpenDatabase(dbname);
            string body = JsonSerializer.Serialize(new SchemaAckRequest
            {
                Database = database.Id,
                NodeEndpoint = "peer:1",
                AppliedSchemaVersion = 3,
            }, JsonOpts);

            JsonResult result = await BuildController(body, clusterNode: node).ForwardSchemaAck();

            Assert.AreEqual("ok", ExtractResponse(result)!.Status);
            Assert.AreEqual(3, node!.GetRecordedSchemaAck(database.Id, "peer:1"),
                "The leader must record the follower's applied version");
        }
        finally
        {
            await DropTestDatabaseAsync(dbname);
        }
    }

    /// <summary>
    /// An ack that names a write-shape fence records the applied version in full, and the fence beside
    /// it. The old field carries the lower, settled version for a receiver that predates the fence.
    /// </summary>
    [Test]
    public async Task ForwardSchemaAck_WithAFenceThatWaits_RecordsTheAppliedVersionAndTheFence()
    {
        string dbname = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor database = await executor!.OpenDatabase(dbname);
            string body = JsonSerializer.Serialize(new SchemaAckRequest
            {
                Database = database.Id,
                NodeEndpoint = "peer:1",
                AppliedSchemaVersion = 2,
                AppliedVersion = 3,
                UnsettledFences = [new SchemaWriteFenceMessage { Version = 3, TableIds = ["t1"] }],
            }, JsonOpts);

            JsonResult result = await BuildController(body, clusterNode: node).ForwardSchemaAck();

            Assert.AreEqual("ok", ExtractResponse(result)!.Status);

            SchemaAckReport? recorded = node!.GetRecordedSchemaReport(database.Id, "peer:1");
            Assert.IsNotNull(recorded);
            Assert.AreEqual(3, recorded!.Value.AppliedVersion, "The applied version is not held back by the fence");
            Assert.IsTrue(recorded.Value.Satisfies(3, SchemaAckScope.Applied));
            Assert.IsFalse(recorded.Value.Satisfies(3, SchemaAckScope.ForTables(["t1"])), "The fence must reach the leader's gate");
            Assert.IsTrue(recorded.Value.Satisfies(3, SchemaAckScope.ForTables(["t2"])));
        }
        finally
        {
            await DropTestDatabaseAsync(dbname);
        }
    }

    /// <summary>
    /// A node that is not the schema leader answers not-leader so the sender walks on to the leader:
    /// an ack recorded in silence on the wrong node never reaches the leader's gate. Without a cluster
    /// node the endpoint cannot be the leader of anything.
    /// </summary>
    [Test]
    public async Task ForwardSchemaAck_WithoutAClusterNode_AnswersNotLeader()
    {
        string body = JsonSerializer.Serialize(new SchemaAckRequest
        {
            Database = "1",
            NodeEndpoint = "peer:1",
            AppliedSchemaVersion = 3,
        }, JsonOpts);

        JsonResult result = await BuildController(body, clusterNode: null).ForwardSchemaAck();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        Assert.AreEqual("not-leader", ExtractResponse(result)!.Status);
    }

    // ── Applied-version probe endpoint ───────────────────────────────────────

    /// <summary>
    /// A node that holds the database open answers with the version it has applied, read from its own
    /// tracker record, which registration for schema apply writes at open.
    /// </summary>
    [Test]
    public async Task ProbeSchemaApplied_ForAnOpenDatabase_AnswersTheAppliedVersion()
    {
        string dbname = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor database = await executor!.OpenDatabase(dbname);
            string body = JsonSerializer.Serialize(new SchemaAppliedProbeRequest { Database = database.Id }, JsonOpts);

            JsonResult result = await BuildController(body, clusterNode: node).ProbeSchemaApplied();
            SchemaAppliedProbeResponse answer = (SchemaAppliedProbeResponse)result.Value!;

            Assert.AreEqual("ok", answer.Status);
            Assert.IsTrue(answer.Open, "An open database must be reported as open");
            Assert.AreEqual(database.Schema.SchemaVersion, answer.AppliedSchemaVersion);
        }
        finally
        {
            await DropTestDatabaseAsync(dbname);
        }
    }

    /// <summary>
    /// A node with a commit in flight that was planned before a version reports that version as applied
    /// at once, and names the commit's tables as a fence that waits. When the client of the commit left it
    /// without an outcome, the answer marks the fence as stalled. When the commit has an outcome the fence
    /// leaves the answer.
    /// </summary>
    [Test]
    public async Task ProbeSchemaApplied_WithACommitInFlight_AnswersTheAppliedVersionAndTheFence()
    {
        string dbname = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor database = await executor!.OpenDatabase(dbname);
            string body = JsonSerializer.Serialize(new SchemaAppliedProbeRequest { Database = database.Id }, JsonOpts);

            long applied = database.Schema.SchemaVersion + 1;
            TaskCompletionSource commitEnded = new(TaskCreationOptions.RunContinuationsAsynchronously);
            TaskCompletionSource commitLeft = new(TaskCreationOptions.RunContinuationsAsynchronously);

            database.PublishSchemaApplied(applied, new PendingWriteFence(commitEnded.Task, ["t1"], commitLeft.Task));

            SchemaAppliedProbeResponse answer = (SchemaAppliedProbeResponse)(await BuildController(body, clusterNode: node).ProbeSchemaApplied()).Value!;

            Assert.IsTrue(answer.Open);
            Assert.AreEqual(applied, answer.AppliedVersion, "The applied version must not wait for the commit");
            Assert.AreEqual(applied - 1, answer.AppliedSchemaVersion, "A receiver that reads only the old field must keep waiting");
            Assert.AreEqual(1, answer.UnsettledFences!.Count);
            Assert.AreEqual(applied, answer.UnsettledFences[0].Version);
            CollectionAssert.AreEqual(new[] { "t1" }, answer.UnsettledFences[0].TableIds);
            Assert.IsFalse(answer.UnsettledFences[0].Stalled, "The commit still runs");

            // A later version is reported while the fence of the earlier one still waits.
            database.PublishSchemaApplied(applied + 1);
            answer = (SchemaAppliedProbeResponse)(await BuildController(body, clusterNode: node).ProbeSchemaApplied()).Value!;

            Assert.AreEqual(applied + 1, answer.AppliedVersion);
            Assert.AreEqual(1, answer.UnsettledFences!.Count);

            // The attempt returned to its client with no outcome, and the client does not ask again.
            commitLeft.SetResult();

            for (int attempt = 0; attempt < 200 && !database.UnsettledWriteFences[0].Stalled; attempt++)
                await Task.Delay(10);

            answer = (SchemaAppliedProbeResponse)(await BuildController(body, clusterNode: node).ProbeSchemaApplied()).Value!;

            Assert.AreEqual(1, answer.UnsettledFences!.Count);
            Assert.IsTrue(answer.UnsettledFences[0].Stalled, "A gate must learn that waiting for this fence is of no use");
            Assert.AreEqual(applied - 1, answer.AppliedSchemaVersion, "A stalled fence is no acknowledgement");

            commitEnded.SetResult();

            for (int attempt = 0; attempt < 200 && database.UnsettledWriteFences.Count != 0; attempt++)
                await Task.Delay(10);

            answer = (SchemaAppliedProbeResponse)(await BuildController(body, clusterNode: node).ProbeSchemaApplied()).Value!;

            Assert.AreEqual(applied + 1, answer.AppliedVersion);
            Assert.AreEqual(applied + 1, answer.AppliedSchemaVersion);
            Assert.IsNull(answer.UnsettledFences, "The fence must leave the answer when its commit ended");
        }
        finally
        {
            await DropTestDatabaseAsync(dbname);
        }
    }

    /// <summary>
    /// A database this node does not hold open is reported as not open, so the asking gate stops
    /// waiting for this node; the same answer after a close, because closing drops the record.
    /// </summary>
    [Test]
    public async Task ProbeSchemaApplied_ForADatabaseNotOpenHere_AnswersNotOpen()
    {
        string body = JsonSerializer.Serialize(new SchemaAppliedProbeRequest { Database = "never-opened" }, JsonOpts);

        JsonResult result = await BuildController(body, clusterNode: node).ProbeSchemaApplied();
        SchemaAppliedProbeResponse answer = (SchemaAppliedProbeResponse)result.Value!;

        Assert.AreEqual("ok", answer.Status);
        Assert.IsFalse(answer.Open);

        string dbname = await CreateTestDatabaseAsync();
        DatabaseDescriptor database = await executor!.OpenDatabase(dbname);
        Assert.IsNotNull(node!.GetLocalSchemaApplied(database.Id), "Opening must write the local record the probe reads");

        await DropTestDatabaseAsync(dbname);

        body = JsonSerializer.Serialize(new SchemaAppliedProbeRequest { Database = database.Id }, JsonOpts);
        answer = (SchemaAppliedProbeResponse)(await BuildController(body, clusterNode: node).ProbeSchemaApplied()).Value!;

        Assert.IsFalse(answer.Open, "Closing the database must drop the record, so a later probe answers not open");
    }

    /// <summary>Without a cluster node the endpoint cannot answer for itself; the asker treats it as unreachable.</summary>
    [Test]
    public async Task ProbeSchemaApplied_WithoutAClusterNode_AnswersFailed()
    {
        string body = JsonSerializer.Serialize(new SchemaAppliedProbeRequest { Database = "1" }, JsonOpts);

        JsonResult result = await BuildController(body, clusterNode: null).ProbeSchemaApplied();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        Assert.AreEqual("failed", ((SchemaAppliedProbeResponse)result.Value!).Status);
    }

    // ── Leader gate ───────────────────────────────────────────────────────────

    [Test]
    public async Task ForwardCreateTable_NotLeader_Returns503()
    {
        string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
        {
            OperationId = "op1",
            DatabaseName = "any",
            TableName = "robots",
            Columns = [],
            Constraints = [],
            IfNotExists = true,
        }, JsonOpts);

        // No EmbeddedKahuna in service provider → IsSchemaLeaderAsync returns false.
        SchemaDdlForwardController ctrl = BuildController(body, clusterNode: null);
        JsonResult result = await ctrl.ForwardCreateTable();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        SchemaDdlForwardResponse? resp = ExtractResponse(result);
        Assert.IsNotNull(resp);
        Assert.AreEqual("not-leader", resp!.Status);
    }

    [Test]
    public async Task ForwardAlterTable_NotLeader_Returns503()
    {
        string body = JsonSerializer.Serialize(new ForwardAlterTableRequest
        {
            OperationId = "op1",
            DatabaseName = "any",
            TableName = "robots",
            Operation = AlterTableOperation.AddColumn,
            Column = new ColumnInfoRequest { Name = "year", Type = CamusDB.Core.Catalogs.Models.ColumnType.Integer64 },
        }, JsonOpts);

        SchemaDdlForwardController ctrl = BuildController(body, clusterNode: null);
        JsonResult result = await ctrl.ForwardAlterTable();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        Assert.AreEqual("not-leader", ExtractResponse(result)!.Status);
    }

    [Test]
    public async Task ForwardAlterIndex_NotLeader_Returns503()
    {
        string body = JsonSerializer.Serialize(new ForwardAlterIndexRequest
        {
            OperationId = "op1",
            DatabaseName = "any",
            TableName = "robots",
            IndexName = "idx",
            Columns = [],
            Operation = AlterIndexOperation.DropIndex,
        }, JsonOpts);

        SchemaDdlForwardController ctrl = BuildController(body, clusterNode: null);
        JsonResult result = await ctrl.ForwardAlterIndex();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        Assert.AreEqual("not-leader", ExtractResponse(result)!.Status);
    }

    [Test]
    public async Task ForwardDropTable_NotLeader_Returns503()
    {
        string body = JsonSerializer.Serialize(new ForwardDropTableRequest
        {
            OperationId = "op1",
            DatabaseName = "any",
            TableName = "robots",
            IfExists = true,
        }, JsonOpts);

        SchemaDdlForwardController ctrl = BuildController(body, clusterNode: null);
        JsonResult result = await ctrl.ForwardDropTable();

        Assert.AreEqual((int)System.Net.HttpStatusCode.ServiceUnavailable, result.StatusCode);
        Assert.AreEqual("not-leader", ExtractResponse(result)!.Status);
    }

    // ── Execute-as-leader + DTO reconstruction ────────────────────────────────

    [Test]
    public async Task ForwardCreateTable_AsLeader_CreatesTable_ReturnsOkApplied()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                Columns =
                [
                    new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id },
                    new ColumnInfoRequest { Name = "name", Type = CamusDB.Core.Catalogs.Models.ColumnType.String, NotNull = true },
                ],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardCreateTable();

            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("ok", resp!.Status);
            Assert.IsTrue(resp.Applied, "table creation must report applied:true");
            Assert.IsNull(result.StatusCode, "ok result must use default 200");

            // Verify the table actually exists on the leader.
            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            Assert.IsTrue(descriptor.Schema.Tables.ContainsKey("robots"), "table must be in schema after create");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A CREATE TABLE with narrow integer columns, forwarded the real way: the follower's forwarder
    /// serializes the ticket, and the leader's controller rebuilds it from that exact body. A width lost
    /// on this path creates the table on the leader with no range check and no error.
    /// </summary>
    [Test]
    public async Task ForwardCreateTable_AsLeader_KeepsTheIntegerWidth()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            const string sql = "CREATE TABLE narrow (id int64 PRIMARY KEY NOT NULL, s smallint, a array(int))";

            CreateTableTicket ticket = new CamusDB.Core.CommandsExecutor.Controllers.DDL.SQLExecutorCreateTableCreator().CreateCreateTableTicket(
                new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null),
                CamusDB.Core.SQLParser.SQLParserProcessor.Parse(sql));

            CapturingHandler handler = new();
            HttpSchemaDdlForwarder forwarder = new(new System.Net.Http.HttpClient(handler), _ => new Uri("http://leader:5095"), nodeSecret: "", NullLogger<ICamusDB>.Instance);
            await forwarder.ForwardCreateTableAsync("leader:7070", ticket, Guid.NewGuid().ToString("N"), CancellationToken.None);

            SchemaDdlForwardController ctrl = BuildController(handler.Body!, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardCreateTable());
            Assert.AreEqual("ok", resp!.Status, resp.Message);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            TableDescriptor table = await executor.OpenTable(new OpenTableTicket(db, "narrow"));
            Assert.AreEqual(16, table.Schema.Columns!.Find(c => c.Name == "s")!.IntegerBits);
            Assert.AreEqual(32, table.Schema.Columns!.Find(c => c.Name == "a")!.IntegerBits);
            Assert.IsNotNull(descriptor);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A CREATE TABLE with a foreign key, forwarded the real way: the follower's forwarder serializes the
    /// ticket, and the leader's controller rebuilds it from that exact body. The in-process forwarder the
    /// cluster tests use bypasses the DTOs, so only this path shows a field lost on the wire.
    /// </summary>
    [Test]
    public async Task ForwardCreateTable_AsLeader_KeepsTheForeignKey()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db,
                sql: "CREATE TABLE cities (id int64 PRIMARY KEY NOT NULL, name string NOT NULL, UNIQUE KEY cities_name (name))", parameters: null));

            const string childSql = "CREATE TABLE weather (id int64 PRIMARY KEY NOT NULL, city string, " +
                "CONSTRAINT weather_city_fk FOREIGN KEY (city) REFERENCES cities (name) ON DELETE RESTRICT)";

            CreateTableTicket ticket = new CamusDB.Core.CommandsExecutor.Controllers.DDL.SQLExecutorCreateTableCreator().CreateCreateTableTicket(
                new ExecuteSQLTicket(txnState: null!, database: db, sql: childSql, parameters: null),
                CamusDB.Core.SQLParser.SQLParserProcessor.Parse(childSql));

            CapturingHandler handler = new();
            HttpSchemaDdlForwarder forwarder = new(new System.Net.Http.HttpClient(handler), _ => new Uri("http://leader:5095"), nodeSecret: "", NullLogger<ICamusDB>.Instance);
            await forwarder.ForwardCreateTableAsync("leader:7070", ticket, Guid.NewGuid().ToString("N"), CancellationToken.None);

            SchemaDdlForwardController ctrl = BuildController(handler.Body!, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardCreateTable());

            Assert.AreEqual("ok", resp!.Status, resp.Message);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            CamusDB.Core.Catalogs.Models.ForeignKeySchema constraint = descriptor.Schema.Tables["weather"].ForeignKeys!.Single();
            Assert.AreEqual("weather_city_fk", constraint.Name);
            Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict, constraint.OnDelete);
            Assert.AreEqual(descriptor.Schema.Tables["cities"].Id, constraint.ReferencedTableId);
            Assert.AreEqual(CamusDB.Core.Catalogs.Models.SchemaElementState.Public, constraint.State);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A refused clause must stay refused after the wire: the leader validates the rebuilt ticket, and a
    /// dropped <c>ON DELETE CASCADE</c> would turn an error into a table that silently keeps orphans.
    /// </summary>
    [Test]
    public async Task ForwardCreateTable_AsLeader_RefusesAnUnsupportedClauseCarriedOnTheWire()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "weather",
                Columns =
                [
                    new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Integer64, NotNull = true },
                    new ColumnInfoRequest { Name = "city", Type = CamusDB.Core.Catalogs.Models.ColumnType.String },
                ],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                ForeignKeys =
                [
                    new ForeignKeyInfoRequest
                    {
                        Name = "weather_city_fkey",
                        Columns = ["city"],
                        ReferencedTable = "cities",
                        ReferencedColumns = ["name"],
                        OnDelete = CamusDB.Core.Catalogs.Models.ForeignKeyAction.Cascade,
                    }
                ],
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardCreateTable());

            Assert.AreEqual("failed", resp!.Status);
            Assert.AreEqual(CamusDBErrorCodes.FeatureNotSupported, resp.Code);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            Assert.IsFalse(descriptor.Schema.Tables.ContainsKey("weather"));
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A DROP TABLE or TRUNCATE forwarded from a follower runs on the leader through the controller,
    /// and must meet the same foreign-key guard as a local statement: the parent stays, with its rows.
    /// </summary>
    [Test]
    public async Task ForwardDropAndTruncate_AsLeader_RefuseAReferencedParent()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            foreach (string sql in new[]
            {
                "CREATE TABLE cities (id int64 PRIMARY KEY NOT NULL, name string NOT NULL, UNIQUE KEY cities_name (name))",
                "CREATE TABLE weather (id int64 PRIMARY KEY NOT NULL, city string REFERENCES cities (name))",
            })
                await executor!.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null));

            foreach (bool force in new[] { false, true })
            {
                string dropBody = JsonSerializer.Serialize(new ForwardDropTableRequest
                {
                    OperationId = Guid.NewGuid().ToString("N"),
                    DatabaseName = db,
                    TableName = "cities",
                    Force = force,
                }, JsonOpts);

                SchemaDdlForwardResponse? drop = ExtractResponse(await BuildController(dropBody, clusterNode: node).ForwardDropTable());
                Assert.AreEqual("failed", drop!.Status, $"force={force}");
                Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, drop.Code, $"force={force}");
            }

            string truncateBody = JsonSerializer.Serialize(new ForwardTruncateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "cities",
            }, JsonOpts);

            SchemaDdlForwardResponse? truncate = ExtractResponse(await BuildController(truncateBody, clusterNode: node).ForwardTruncateTable());
            Assert.AreEqual("failed", truncate!.Status);
            Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, truncate.Code);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            Assert.IsTrue(descriptor.Schema.Tables.ContainsKey("cities"));
            Assert.IsFalse(descriptor.Schema.ForeignKeys.IsEmpty);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A DROP TABLE forwarded from a follower runs on the leader through the controller, and must
    /// meet the same view rules as a local statement: a table a view reads stays, with its indexes,
    /// and a materialized view is refused unless the request says the caller is DROP MATERIALIZED VIEW.
    /// Before the rules lived in the shared path, the forward skipped both.
    /// </summary>
    /// <summary>
    /// A schema change a follower built and forwarded: the leader wraps the payload at its own
    /// version, publishes it and answers with that version. A payload whose precondition no longer
    /// holds is refused with its own code, and a node that does not lead answers not-leader.
    /// </summary>
    [Test]
    public async Task ForwardSchemaDelta_AsLeader_PublishesTheChangeOrRefusesIt()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);

            foreach (string sql in new[]
            {
                "CREATE TABLE cities (id int64 PRIMARY KEY NOT NULL, name string NOT NULL)",
                "CREATE VIEW city_list AS SELECT id, name FROM cities",
            })
            {
                KvTransaction tx = await descriptor.Transactions.BeginAsync();
                await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
                await descriptor.Transactions.CommitAsync(tx);
            }

            string viewId = descriptor.Schema.Views["city_list"].Id!;

            static string Body(string db, string expectedViewId) =>
                JsonSerializer.Serialize(new ForwardSchemaDeltaRequest
                {
                    OperationId = Guid.NewGuid().ToString("N"),
                    DatabaseName = db,
                    Op = (int)SchemaOp.DropView,
                    Payload = SchemaChangeLogEntryCodec.EncodePayload(new SchemaDropViewPayload
                    {
                        ViewName = "city_list",
                        ExpectedViewId = expectedViewId,
                    }),
                    TsNode = 1,
                    TsPhysical = 10,
                    TsCounter = 0,
                }, JsonOpts);

            SchemaDdlForwardResponse? notLeader = ExtractResponse(await BuildController(Body(db, viewId), clusterNode: null).ForwardSchemaDelta());
            Assert.AreEqual("not-leader", notLeader!.Status);

            SchemaDdlForwardResponse? stale = ExtractResponse(await BuildController(Body(db, "not-its-id"), clusterNode: node).ForwardSchemaDelta());
            Assert.AreEqual("failed", stale!.Status);
            Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, stale.Code);
            Assert.IsTrue(descriptor.Schema.Views.ContainsKey("city_list"));

            SchemaDdlForwardResponse? dropped = ExtractResponse(await BuildController(Body(db, viewId), clusterNode: node).ForwardSchemaDelta());
            Assert.AreEqual("ok", dropped!.Status);
            Assert.AreEqual(descriptor.Schema.SchemaVersion, dropped.Version, "the answer carries the version the change was committed at");
            Assert.IsFalse(descriptor.Schema.Views.ContainsKey("city_list"));
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardDropTable_AsLeader_RefusesATableAViewReadsAndAMaterializedView()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);

            // A view body is bound inside a transaction, so these run in one each.
            foreach (string sql in new[]
            {
                "CREATE TABLE cities (id int64 PRIMARY KEY NOT NULL, name string NOT NULL, UNIQUE KEY cities_name (name))",
                "CREATE VIEW city_list AS SELECT id, name FROM cities",
                "CREATE MATERIALIZED VIEW city_names AS SELECT name FROM cities",
            })
            {
                KvTransaction tx = await descriptor.Transactions.BeginAsync();
                try
                {
                    await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null));
                    await descriptor.Transactions.CommitAsync(tx);
                }
                finally
                {
                    await descriptor.Transactions.RollbackIfNotCompletedAsync(tx);
                }
            }

            int indexes = descriptor.Schema.Tables["cities"].Indexes!.Count;

            foreach (bool force in new[] { false, true })
            {
                SchemaDdlForwardResponse? drop = ExtractResponse(await BuildController(DropBody(db, "cities", force), clusterNode: node).ForwardDropTable());
                Assert.AreEqual("failed", drop!.Status, $"force={force}");
                Assert.AreEqual(CamusDBErrorCodes.DependentObjectsExist, drop.Code, $"force={force}");
                Assert.That(drop.Message, Does.Contain("city_list"), $"force={force}");

                SchemaDdlForwardResponse? dropView = ExtractResponse(await BuildController(DropBody(db, "city_names", force), clusterNode: node).ForwardDropTable());
                Assert.AreEqual("failed", dropView!.Status, $"force={force}");
                Assert.AreEqual(CamusDBErrorCodes.TableDoesntExist, dropView.Code, $"force={force}");
                Assert.That(dropView.Message, Does.Contain("use DROP MATERIALIZED VIEW"), $"force={force}");
            }

            Assert.IsTrue(descriptor.Schema.Tables.ContainsKey("cities"));
            Assert.AreEqual(indexes, descriptor.Schema.Tables["cities"].Indexes!.Count, "A refused drop must not have dropped any index");
            Assert.IsTrue(descriptor.Schema.Tables.ContainsKey("city_names"));

            // A forwarded drop whose expected id the name no longer has is refused on the leader.
            SchemaDdlForwardResponse? staleId = ExtractResponse(await BuildController(
                DropBody(db, "city_names", force: false, allowMaterializedView: true, expectedTableId: "not-its-id"), clusterNode: node).ForwardDropTable());
            Assert.AreEqual("failed", staleId!.Status);
            Assert.AreEqual(CamusDBErrorCodes.ConcurrentSchemaChange, staleId.Code);
            Assert.IsTrue(descriptor.Schema.Tables.ContainsKey("city_names"));

            // The request DROP MATERIALIZED VIEW forwards carries the flag and the id, and goes through.
            SchemaDdlForwardResponse? dropAsMatView = ExtractResponse(await BuildController(
                DropBody(db, "city_names", force: false, allowMaterializedView: true,
                    expectedTableId: descriptor.Schema.Tables["city_names"].Id), clusterNode: node).ForwardDropTable());
            Assert.AreEqual("ok", dropAsMatView!.Status);
            Assert.IsTrue(dropAsMatView.Applied);
            Assert.IsFalse(descriptor.Schema.Tables.ContainsKey("city_names"));
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }

        static string DropBody(string db, string table, bool force, bool allowMaterializedView = false, string? expectedTableId = null) =>
            JsonSerializer.Serialize(new ForwardDropTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = table,
                Force = force,
                AllowMaterializedView = allowMaterializedView,
                ExpectedTableId = expectedTableId,
            }, JsonOpts);
    }

    /// <summary>
    /// ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY, forwarded the real way: the follower's forwarder
    /// serializes the ticket and the leader's controller rebuilds it from that body. Before the constraint
    /// was carried on the wire, the leader received an ADD FOREIGN KEY with no constraint in it.
    /// </summary>
    [Test]
    public async Task ForwardAlterConstraint_AsLeader_AddsTheForeignKey()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            foreach (string sql in new[]
            {
                "CREATE TABLE cities (id int64 PRIMARY KEY NOT NULL, name string NOT NULL, UNIQUE KEY cities_name (name))",
                "CREATE TABLE weather (id int64 PRIMARY KEY NOT NULL, city string)",
            })
                await executor!.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null));

            AlterConstraintTicket ticket = new(
                databaseName: db,
                tableName: "weather",
                constraintName: "weather_city_fk",
                expression: null,
                referencedColumns: null,
                operation: AlterConstraintOperation.AddForeignKey,
                foreignKey: new ForeignKeyInfo("weather_city_fk", ["city"], "cities", ["name"],
                    CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict, CamusDB.Core.Catalogs.Models.ForeignKeyAction.NoAction,
                    CamusDB.Core.Catalogs.Models.ForeignKeyMatch.Simple, false, false));

            CapturingHandler handler = new();
            HttpSchemaDdlForwarder forwarder = new(new System.Net.Http.HttpClient(handler), _ => new Uri("http://leader:5095"), nodeSecret: "", NullLogger<ICamusDB>.Instance);
            await forwarder.ForwardAlterConstraintAsync("leader:7070", ticket, Guid.NewGuid().ToString("N"), CancellationToken.None);

            SchemaDdlForwardController ctrl = BuildController(handler.Body!, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardAlterConstraint());

            Assert.AreEqual("ok", resp!.Status, resp.Message);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            CamusDB.Core.Catalogs.Models.ForeignKeySchema constraint = descriptor.Schema.Tables["weather"].ForeignKeys!.Single();
            Assert.AreEqual("weather_city_fk", constraint.Name);
            Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict, constraint.OnDelete);
            Assert.AreEqual(descriptor.Schema.Tables["cities"].Id, constraint.ReferencedTableId);
            Assert.AreEqual(CamusDB.Core.Catalogs.Models.SchemaElementState.Public, constraint.State);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public void ForwardAlterConstraintRequest_RoundTripsTheForeignKey()
    {
        ForwardAlterConstraintRequest request = new()
        {
            DatabaseName = "db",
            TableName = "weather",
            ConstraintName = "weather_city_fk",
            Operation = AlterConstraintOperation.AddForeignKey,
            ForeignKey = new ForeignKeyInfoRequest
            {
                Name = "weather_city_fk",
                Columns = ["city", "country"],
                ReferencedTable = "cities",
                ReferencedColumns = ["name", "country"],
                OnDelete = CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict,
                OnUpdate = CamusDB.Core.Catalogs.Models.ForeignKeyAction.NoAction,
                Match = CamusDB.Core.Catalogs.Models.ForeignKeyMatch.Simple,
            },
        };

        ForwardAlterConstraintRequest round = JsonSerializer.Deserialize<ForwardAlterConstraintRequest>(JsonSerializer.Serialize(request, JsonOpts), JsonOpts)!;

        Assert.AreEqual(AlterConstraintOperation.AddForeignKey, round.Operation);
        Assert.AreEqual("weather_city_fk", round.ForeignKey!.Name);
        Assert.AreEqual(new[] { "city", "country" }, round.ForeignKey.Columns);
        Assert.AreEqual("cities", round.ForeignKey.ReferencedTable);
        Assert.AreEqual(new[] { "name", "country" }, round.ForeignKey.ReferencedColumns);
        Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict, round.ForeignKey.OnDelete);
    }

    [Test]
    public void ForwardCreateTableRequest_RoundTripsEveryForeignKeyField()
    {
        ForwardCreateTableRequest request = new()
        {
            DatabaseName = "db",
            TableName = "weather",
            ForeignKeys =
            [
                new ForeignKeyInfoRequest
                {
                    Name = "weather_city_fk",
                    Columns = ["city", "country"],
                    ReferencedTable = "cities",
                    ReferencedColumns = ["name", "country"],
                    OnDelete = CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict,
                    OnUpdate = CamusDB.Core.Catalogs.Models.ForeignKeyAction.SetNull,
                    Match = CamusDB.Core.Catalogs.Models.ForeignKeyMatch.Full,
                    Deferrable = true,
                    InitiallyDeferred = true,
                }
            ],
        };

        ForwardCreateTableRequest round = JsonSerializer.Deserialize<ForwardCreateTableRequest>(JsonSerializer.Serialize(request, JsonOpts), JsonOpts)!;
        ForeignKeyInfoRequest foreignKey = round.ForeignKeys.Single();

        Assert.AreEqual("weather_city_fk", foreignKey.Name);
        Assert.AreEqual(new[] { "city", "country" }, foreignKey.Columns);
        Assert.AreEqual("cities", foreignKey.ReferencedTable);
        Assert.AreEqual(new[] { "name", "country" }, foreignKey.ReferencedColumns);
        Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyAction.Restrict, foreignKey.OnDelete);
        Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyAction.SetNull, foreignKey.OnUpdate);
        Assert.AreEqual(CamusDB.Core.Catalogs.Models.ForeignKeyMatch.Full, foreignKey.Match);
        Assert.IsTrue(foreignKey.Deferrable);
        Assert.IsTrue(foreignKey.InitiallyDeferred);
    }

    [Test]
    public async Task ForwardCreateTable_AsLeader_IfNotExistsAndTableExists_ReturnsOkNotApplied()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            // Pre-create the table directly.
            await executor!.CreateTable(new CreateTableTicket(
                databaseName: db,
                tableName: "robots",
                columns: [new ColumnInfo("id", CamusDB.Core.Catalogs.Models.ColumnType.Id)],
                constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false
            ));

            // Now forward CREATE TABLE IF NOT EXISTS — should return not-applied.
            // Validation runs before the IfNotExists guard, so we must supply valid DDL (with PK).
            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = true,
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardCreateTable();

            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("ok", resp!.Status);
            Assert.IsFalse(resp.Applied, "ifNotExists on existing table must report applied:false");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardAlterTable_AsLeader_AddsColumn_ReturnsOkApplied()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.CreateTable(new CreateTableTicket(
                databaseName: db,
                tableName: "robots",
                columns: [new ColumnInfo("id", CamusDB.Core.Catalogs.Models.ColumnType.Id)],
                constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false
            ));

            string body = JsonSerializer.Serialize(new ForwardAlterTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                Operation = AlterTableOperation.AddColumn,
                Column = new ColumnInfoRequest { Name = "year", Type = CamusDB.Core.Catalogs.Models.ColumnType.Integer64 },
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardAlterTable();

            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("ok", resp!.Status);
            Assert.IsTrue(resp.Applied);

            // Verify the column was added.
            DatabaseDescriptor descriptor = await executor.OpenDatabase(db);
            Assert.IsTrue(descriptor.Schema.Tables["robots"].Columns!.Any(c => c.Name == "year"));
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardAlterIndex_AsLeader_AddsIndex_ReturnsOkApplied()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.CreateTable(new CreateTableTicket(
                databaseName: db,
                tableName: "robots",
                columns:
                [
                    new ColumnInfo("id", CamusDB.Core.Catalogs.Models.ColumnType.Id),
                    new ColumnInfo("name", CamusDB.Core.Catalogs.Models.ColumnType.String),
                ],
                constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false
            ));

            string body = JsonSerializer.Serialize(new ForwardAlterIndexRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                IndexName = "name_idx",
                Columns = [new ColumnIndexInfoRequest { Name = "name", Order = OrderType.Ascending }],
                Operation = AlterIndexOperation.AddIndex,
                IfNotExists = false,
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardAlterIndex();

            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("ok", resp!.Status);
            Assert.IsTrue(resp.Applied);

            // Verify the index was added to the descriptor.
            CamusDB.Core.CommandsExecutor.Models.TableDescriptor table =
                await executor.OpenTable(new OpenTableTicket(db, "robots"));
            Assert.IsTrue(table.Indexes.ContainsKey("name_idx"));
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// A covering index forwarded the real way: the follower's forwarder serializes the ticket and the
    /// leader's controller rebuilds it from that exact body. A lost INCLUDE list is not an error on the
    /// leader, it builds an index that silently stops covering, so only the round trip shows it.
    /// </summary>
    [Test]
    public async Task ForwardAlterIndex_AsLeader_KeepsTheIncludeColumns()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db,
                sql: "CREATE TABLE robots (id int64 PRIMARY KEY NOT NULL, name string, score int64)", parameters: null));

            const string sql = "CREATE INDEX name_idx ON robots (name) INCLUDE (score)";

            AlterIndexTicket ticket = new CamusDB.Core.CommandsExecutor.Controllers.DDL.SQLExecutorAlterIndexCreator().CreateAlterIndexTicket(
                new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null),
                CamusDB.Core.SQLParser.SQLParserProcessor.Parse(sql));

            CapturingHandler handler = new();
            HttpSchemaDdlForwarder forwarder = new(new System.Net.Http.HttpClient(handler), _ => new Uri("http://leader:5095"), nodeSecret: "", NullLogger<ICamusDB>.Instance);
            await forwarder.ForwardAlterIndexAsync("leader:7070", ticket, Guid.NewGuid().ToString("N"), CancellationToken.None);

            SchemaDdlForwardController ctrl = BuildController(handler.Body!, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardAlterIndex());

            Assert.AreEqual("ok", resp!.Status, resp.Message);

            DatabaseDescriptor descriptor = await executor!.OpenDatabase(db);
            CamusDB.Core.Catalogs.Models.TableIndexSchema index = descriptor.Schema.Tables["robots"].Indexes!
                .Single(ix => ix.Name == "name_idx");
            Assert.IsTrue(index.HasIncludeColumns, "the leader must build the index with its INCLUDE columns");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    /// <summary>
    /// <c>DROP INDEX IF EXISTS</c> forwarded the real way: the flag must survive the wire, or the leader
    /// fails a statement the follower accepted as a no-op.
    /// </summary>
    [Test]
    public async Task ForwardAlterIndex_AsLeader_DropIfExistsOfAMissingIndex_IsANoOp()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db,
                sql: "CREATE TABLE robots (id int64 PRIMARY KEY NOT NULL, name string)", parameters: null));

            const string sql = "DROP INDEX IF EXISTS no_such_idx ON robots";

            AlterIndexTicket ticket = new CamusDB.Core.CommandsExecutor.Controllers.DDL.SQLExecutorAlterIndexCreator().CreateAlterIndexTicket(
                new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null),
                CamusDB.Core.SQLParser.SQLParserProcessor.Parse(sql));

            CapturingHandler handler = new();
            HttpSchemaDdlForwarder forwarder = new(new System.Net.Http.HttpClient(handler), _ => new Uri("http://leader:5095"), nodeSecret: "", NullLogger<ICamusDB>.Instance);
            await forwarder.ForwardAlterIndexAsync("leader:7070", ticket, Guid.NewGuid().ToString("N"), CancellationToken.None);

            SchemaDdlForwardController ctrl = BuildController(handler.Body!, clusterNode: node);
            SchemaDdlForwardResponse? resp = ExtractResponse(await ctrl.ForwardAlterIndex());

            Assert.AreEqual("ok", resp!.Status, resp.Message);
            Assert.IsFalse(resp.Applied, "a missing index under IF EXISTS is not applied");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardDropTable_AsLeader_DropsTable_ReturnsOkApplied()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            await executor!.CreateTable(new CreateTableTicket(
                databaseName: db,
                tableName: "robots",
                columns: [new ColumnInfo("id", CamusDB.Core.Catalogs.Models.ColumnType.Id)],
                constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false
            ));

            string body = JsonSerializer.Serialize(new ForwardDropTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                IfExists = false,
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardDropTable();

            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("ok", resp!.Status);
            Assert.IsTrue(resp.Applied);

            DatabaseDescriptor descriptor = await executor.OpenDatabase(db);
            Assert.IsFalse(descriptor.Schema.Tables.ContainsKey("robots"), "table must be absent after drop");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    // ── Error mapping ─────────────────────────────────────────────────────────

    [Test]
    public async Task ForwardDropTable_AsLeader_NonExistentTable_ReturnsFailedWithCode()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            string body = JsonSerializer.Serialize(new ForwardDropTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "does_not_exist",
                IfExists = false, // throws when table is absent
            }, JsonOpts);

            SchemaDdlForwardController ctrl = BuildController(body, clusterNode: node);
            JsonResult result = await ctrl.ForwardDropTable();

            Assert.AreEqual(500, result.StatusCode);
            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("failed", resp!.Status);
            Assert.IsNotNull(resp.Code, "error code must be populated");
            Assert.IsFalse(string.IsNullOrEmpty(resp.Message), "error message must be populated");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardCreateTable_AsLeader_NullBody_ReturnsBadRequest()
    {
        // Empty body deserializes to null — controller returns 400.
        SchemaDdlForwardController ctrl = BuildController("", clusterNode: node);
        JsonResult result = await ctrl.ForwardCreateTable();

        Assert.AreEqual(400, result.StatusCode);
        SchemaDdlForwardResponse? resp = ExtractResponse(result);
        Assert.IsNotNull(resp);
        Assert.AreEqual("failed", resp!.Status);
    }

    // ── OperationId dedup ────────────────────────────────────────────────

    [Test]
    public async Task ForwardCreateTable_DuplicateOperationId_ReturnsCachedResponseWithoutReExecuting()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            DdlOperationIdCache opCache = new();
            string opId = Guid.NewGuid().ToString("N");

            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            // First call — creates the table and seeds the cache.
            SchemaDdlForwardController ctrl1 = BuildController(body, clusterNode: node, opCache: opCache);
            JsonResult result1 = await ctrl1.ForwardCreateTable();
            SchemaDdlForwardResponse? resp1 = ExtractResponse(result1);
            Assert.AreEqual("ok", resp1!.Status);
            Assert.IsTrue(resp1.Applied);

            // Second call — same opId, same body.  Should replay cached response
            // without re-executing (the table already exists; re-running would fail).
            SchemaDdlForwardController ctrl2 = BuildController(body, clusterNode: node, opCache: opCache);
            JsonResult result2 = await ctrl2.ForwardCreateTable();
            SchemaDdlForwardResponse? resp2 = ExtractResponse(result2);

            Assert.AreEqual("ok", resp2!.Status,
                "duplicate operationId must return cached ok, not a TableAlreadyExists error");
            Assert.IsTrue(resp2.Applied,
                "cached response must preserve the original applied:true");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardCreateTable_DifferentOperationIds_ExecutesBothIndependently()
    {
        string db = await CreateTestDatabaseAsync();
        try
        {
            DdlOperationIdCache opCache = new();

            string body1 = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            string body2 = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = Guid.NewGuid().ToString("N"),
                DatabaseName = db,
                TableName = "sensors",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            JsonResult r1 = await BuildController(body1, clusterNode: node, opCache: opCache).ForwardCreateTable();
            JsonResult r2 = await BuildController(body2, clusterNode: node, opCache: opCache).ForwardCreateTable();

            Assert.AreEqual("ok", ExtractResponse(r1)!.Status);
            Assert.AreEqual("ok", ExtractResponse(r2)!.Status);

            DatabaseDescriptor desc = await executor!.OpenDatabase(db);
            Assert.IsTrue(desc.Schema.Tables.ContainsKey("robots"));
            Assert.IsTrue(desc.Schema.Tables.ContainsKey("sensors"), "second DDL with a distinct opId must execute independently");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardCreateTable_ErrorResponseNotCached_RetryWithSameIdExecutesAgain()
    {
        // An error response must NOT be cached. If the same operationId is sent
        // after an error, the DDL must be re-executed (the caller may have fixed
        // whatever caused the first failure, e.g. a name collision).
        string db = await CreateTestDatabaseAsync();
        try
        {
            DdlOperationIdCache opCache = new();
            string opId = Guid.NewGuid().ToString("N");

            // First call: drop a table that does not exist (IfExists = false → error).
            string failBody = JsonSerializer.Serialize(new ForwardDropTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "does_not_exist",
                IfExists = false,
            }, JsonOpts);

            JsonResult failResult = await BuildController(failBody, clusterNode: node, opCache: opCache).ForwardDropTable();
            Assert.AreEqual(500, failResult.StatusCode, "non-existent drop must fail");

            // Now create the table so the retry will succeed.
            await executor!.CreateTable(new CreateTableTicket(
                databaseName: db,
                tableName: "does_not_exist",
                columns: [new ColumnInfo("id", CamusDB.Core.Catalogs.Models.ColumnType.Id)],
                constraints: [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
                ifNotExists: false
            ));

            // Retry with the same opId — must re-execute (error was not cached).
            string retryBody = JsonSerializer.Serialize(new ForwardDropTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "does_not_exist",
                IfExists = false,
            }, JsonOpts);

            JsonResult retryResult = await BuildController(retryBody, clusterNode: node, opCache: opCache).ForwardDropTable();
            Assert.AreEqual("ok", ExtractResponse(retryResult)!.Status,
                "same opId after an error must re-execute, not replay the cached failure");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    // ── Layer 2: in-flight TCS (concurrent duplicates) ───────────────────────

    [Test]
    public async Task ForwardCreateTable_InFlightDuplicate_AwaitsOwnerResult_DoesNotReExecute()
    {
        // Pre-register an owner directly so we control when it completes, then
        // fire a duplicate through the controller and assert it awaits the TCS
        // rather than executing the DDL a second time.
        string db = await CreateTestDatabaseAsync();
        try
        {
            SyncDdlOperationIdCache opCache = new();
            string opId = Guid.NewGuid().ToString("N");

            // Register ourselves as the in-flight owner — the controller will see
            // this opId as already in-flight and block on the TCS.
            _ = opCache.TryGetOrReserve(opId);

            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            // Fire the duplicate request; it must block on the in-flight TCS.
            Task<JsonResult> duplicateTask = Task.Run(() =>
                BuildController(body, clusterNode: node, opCache: opCache).ForwardCreateTable());

            // Wait until the controller detects it's a duplicate (TryGetOrReserve returned non-null).
            await opCache.WhenDuplicateDetected.WaitAsync(TimeSpan.FromSeconds(5));

            // Verify the table was NOT created — the duplicate must not have executed the DDL.
            DatabaseDescriptor desc = await executor!.OpenDatabase(db);
            Assert.IsFalse(desc.Schema.Tables.ContainsKey("robots"),
                "table must not exist — duplicate must not have executed the DDL");

            // Complete the in-flight operation; the duplicate must unblock with the owner's result.
            opCache.SetAndComplete(opId, new SchemaDdlForwardResponse { Status = "ok", Applied = true });

            JsonResult result = await duplicateTask.WaitAsync(TimeSpan.FromSeconds(5));
            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.AreEqual("ok", resp!.Status, "duplicate must return the owner's cached response");
            Assert.IsTrue(resp.Applied);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardCreateTable_InFlightDuplicate_PropagatesOwnerFault()
    {
        // When the original faults, the duplicate's await must propagate the same
        // exception, which the controller maps to a "failed" response.
        string db = await CreateTestDatabaseAsync();
        try
        {
            SyncDdlOperationIdCache opCache = new();
            string opId = Guid.NewGuid().ToString("N");

            _ = opCache.TryGetOrReserve(opId); // register as owner

            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            Task<JsonResult> duplicateTask = Task.Run(() =>
                BuildController(body, clusterNode: node, opCache: opCache).ForwardCreateTable());

            await opCache.WhenDuplicateDetected.WaitAsync(TimeSpan.FromSeconds(5));

            // Fault the owner; the duplicate must surface the fault as a failed response.
            opCache.FaultAndRelease(opId, new CamusDBException(CamusDBErrorCodes.TableAlreadyExists, "table already exists"));

            JsonResult result = await duplicateTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.AreEqual(500, result.StatusCode);
            SchemaDdlForwardResponse? resp = ExtractResponse(result);
            Assert.IsNotNull(resp);
            Assert.AreEqual("failed", resp!.Status, "duplicate must surface the owner's fault as a failed response");
            Assert.AreEqual(CamusDBErrorCodes.TableAlreadyExists, resp.Code);
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    [Test]
    public async Task ForwardCreateTable_ConcurrentSameOpId_ExactlyOneExecutes()
    {
        // Two concurrent requests with the same opId and ifNotExists:false.
        // If dedup works, exactly one executes and the other awaits/gets cached result.
        // Both must return "ok".  Without dedup, one would return "failed"
        // (TableAlreadyExists) because the table was already created by the first.
        string db = await CreateTestDatabaseAsync();
        try
        {
            DdlOperationIdCache opCache = new();
            string opId = Guid.NewGuid().ToString("N");

            string body = JsonSerializer.Serialize(new ForwardCreateTableRequest
            {
                OperationId = opId,
                DatabaseName = db,
                TableName = "robots",
                Columns = [new ColumnInfoRequest { Name = "id", Type = CamusDB.Core.Catalogs.Models.ColumnType.Id }],
                Constraints =
                [
                    new ConstraintInfoRequest
                    {
                        Type = ConstraintType.PrimaryKey,
                        Name = "~pk",
                        Columns = [new ColumnIndexInfoRequest { Name = "id", Order = OrderType.Ascending }],
                    }
                ],
                IfNotExists = false,
            }, JsonOpts);

            Task<JsonResult> t1 = Task.Run(() =>
                BuildController(body, clusterNode: node, opCache: opCache).ForwardCreateTable());
            Task<JsonResult> t2 = Task.Run(() =>
                BuildController(body, clusterNode: node, opCache: opCache).ForwardCreateTable());

            JsonResult[] results = await Task.WhenAll(t1, t2);

            Assert.IsTrue(
                results.All(r => ExtractResponse(r)?.Status == "ok"),
                "both concurrent requests must return ok — without dedup one would have returned failed (TableAlreadyExists)");
        }
        finally
        {
            await DropTestDatabaseAsync(db);
        }
    }

    // ── Minimal IServiceProvider used by BuildController ─────────────────────

    /// <summary>Answers every request with success and keeps the body it was sent.</summary>
    private sealed class CapturingHandler : System.Net.Http.HttpMessageHandler
    {
        public string? Body { get; private set; }

        protected override async Task<System.Net.Http.HttpResponseMessage> SendAsync(System.Net.Http.HttpRequestMessage request, CancellationToken cancellationToken)
        {
            Body = await request.Content!.ReadAsStringAsync(cancellationToken);

            return new System.Net.Http.HttpResponseMessage(System.Net.HttpStatusCode.OK)
            {
                Content = new System.Net.Http.StringContent(
                    JsonSerializer.Serialize(new SchemaDdlForwardResponse { Status = "ok", Applied = true }, JsonOpts),
                    Encoding.UTF8, "application/json")
            };
        }
    }

    private sealed class SingleServiceProvider(EmbeddedKahuna? kahuna, DdlOperationIdCache? opCache = null) : IServiceProvider
    {
        public object? GetService(Type serviceType)
        {
            if (serviceType == typeof(EmbeddedKahuna)) return kahuna;
            if (serviceType == typeof(DdlOperationIdCache)) return opCache;
            return null;
        }
    }

    /// <summary>
    /// Test-only subclass that signals <see cref="WhenDuplicateDetected"/> the
    /// first time <see cref="TryGetOrReserve"/> returns a non-null task (i.e., a
    /// concurrent duplicate has been detected and is now awaiting the in-flight TCS).
    /// </summary>
    private sealed class SyncDdlOperationIdCache : DdlOperationIdCache
    {
        private readonly TaskCompletionSource _gate = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task WhenDuplicateDetected => _gate.Task;

        public override Task<SchemaDdlForwardResponse?>? TryGetOrReserve(string operationId)
        {
            Task<SchemaDdlForwardResponse?>? result = base.TryGetOrReserve(operationId);
            if (result is not null)
                _gate.TrySetResult();
            return result;
        }
    }
}
