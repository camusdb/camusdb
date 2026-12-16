/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Net;
using System.Net.Http;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

[TestFixture]
public sealed class TestHttpSchemaDdlForwarder
{
    private static readonly ILogger<ICamusDB> Logger = NullLogger<ICamusDB>.Instance;

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
    };

    private const string StableOperationId = "aabbccdd11223344aabbccdd11223344";

    private static HttpSchemaDdlForwarder BuildForwarder(HttpMessageHandler handler, Uri? resolvedUri = null, string nodeSecret = "", ILogger<ICamusDB>? logger = null)
    {
        Uri baseUri = resolvedUri ?? new Uri("http://fake-leader:5095");
        HttpClient client = new(handler);
        return new HttpSchemaDdlForwarder(client, _ => baseUri, nodeSecret, logger ?? Logger);
    }

    private static StringContent OkResponse(bool applied) =>
        new(JsonSerializer.Serialize(
            new SchemaDdlForwardResponse { Status = "ok", Applied = applied },
            JsonOptions),
            Encoding.UTF8, "application/json");

    private static StringContent NotLeaderResponse() =>
        new(JsonSerializer.Serialize(
            new SchemaDdlForwardResponse { Status = "not-leader" },
            JsonOptions),
            Encoding.UTF8, "application/json");

    private static StringContent FailedResponse(string code, string message) =>
        new(JsonSerializer.Serialize(
            new SchemaDdlForwardResponse { Status = "failed", Code = code, Message = message },
            JsonOptions),
            Encoding.UTF8, "application/json");

    // ── Node secret ───────────────────────────────────────────────────────────

    /// <summary>
    /// Every request carries the node secret. A peer with authentication on refuses an
    /// <c>/internal/*</c> request without it, so a forwarder that left it out passed every test here
    /// and failed each forwarded DDL statement, schema ack and applied-version probe in production.
    /// </summary>
    [Test]
    public async Task EveryRequest_CarriesTheNodeSecret()
    {
        const string secret = "node-secret-padded-to-meet-the-32-byte-floor";

        FakeMessageHandler ddl = new(OkResponse(true));
        await BuildForwarder(ddl, nodeSecret: secret).ForwardCreateTableAsync(
            "leader:7070",
            new CreateTableTicket(databaseName: "mydb", tableName: "robots", columns: [new ColumnInfo("id", ColumnType.Id)], constraints: [], ifNotExists: false),
            StableOperationId,
            CancellationToken.None);
        Assert.AreEqual(secret, SecretOf(ddl.LastRequest));

        FakeMessageHandler ack = new(OkResponse(true));
        await ((ISchemaAckSender)BuildForwarder(ack, nodeSecret: secret)).SendSchemaAckAsync(
            "leader:7070", "mydb", "node2:7070", SchemaAckReport.Settled(3), CancellationToken.None);
        Assert.AreEqual(secret, SecretOf(ack.LastRequest));

        FakeMessageHandler probe = new(new StringContent("{\"status\":\"ok\",\"open\":true,\"appliedSchemaVersion\":3}", Encoding.UTF8, "application/json"));
        await ((ISchemaAckSender)BuildForwarder(probe, nodeSecret: secret)).ProbeSchemaAppliedAsync(
            "node2:7070", "mydb", CancellationToken.None);
        Assert.AreEqual(secret, SecretOf(probe.LastRequest));
    }

    /// <summary>
    /// The ack carries the applied version and the fences that wait in the new fields, and the highest
    /// version with no fence at or below it in the old field, which is all a node of an older build reads.
    /// </summary>
    [Test]
    public async Task SchemaAck_WithAFenceThatWaits_CarriesBothVersionsAndTheFence()
    {
        FakeMessageHandler ack = new(OkResponse(true));
        SchemaAckReport report = new(7, [new SchemaWriteFence(6, ["t1", "t2"])]);

        SchemaAckDelivery delivery = await ((ISchemaAckSender)BuildForwarder(ack)).SendSchemaAckAsync(
            "leader:7070", "mydb", "node2:7070", report, CancellationToken.None);

        Assert.AreEqual(SchemaAckDelivery.Accepted, delivery);

        SchemaAckRequest sent = JsonSerializer.Deserialize<SchemaAckRequest>(await ack.LastRequest!.Content!.ReadAsStringAsync(), JsonOptions)!;

        Assert.AreEqual(5, sent.AppliedSchemaVersion);
        Assert.AreEqual(7, sent.AppliedVersion);
        Assert.AreEqual(1, sent.UnsettledFences!.Count);
        Assert.AreEqual(6, sent.UnsettledFences[0].Version);
        CollectionAssert.AreEqual(new[] { "t1", "t2" }, sent.UnsettledFences[0].TableIds);
    }

    /// <summary>
    /// The probe answer of a node with a fence that waits is read in full. An answer of a node of an older
    /// build has one version, read as applied with no fence.
    /// </summary>
    [Test]
    public async Task SchemaAppliedProbe_ReadsTheFences_AndAnAnswerWithoutThem()
    {
        FakeMessageHandler withFence = new(new StringContent(
            "{\"status\":\"ok\",\"open\":true,\"appliedSchemaVersion\":5,\"appliedVersion\":7,\"unsettledFences\":[{\"version\":6,\"tableIds\":[\"t1\"]}]}",
            Encoding.UTF8, "application/json"));

        SchemaAppliedProbe probe = await ((ISchemaAckSender)BuildForwarder(withFence)).ProbeSchemaAppliedAsync(
            "node2:7070", "mydb", CancellationToken.None);

        Assert.AreEqual(SchemaAppliedProbeOutcome.Open, probe.Outcome);
        Assert.AreEqual(7, probe.Report.AppliedVersion);
        Assert.IsFalse(probe.Report.Satisfies(7, SchemaAckScope.ForTables(["t1"])));
        Assert.IsTrue(probe.Report.Satisfies(7, SchemaAckScope.Applied));

        FakeMessageHandler older = new(new StringContent(
            "{\"status\":\"ok\",\"open\":true,\"appliedSchemaVersion\":5}", Encoding.UTF8, "application/json"));

        probe = await ((ISchemaAckSender)BuildForwarder(older)).ProbeSchemaAppliedAsync("node2:7070", "mydb", CancellationToken.None);

        Assert.AreEqual(5, probe.Report.AppliedVersion);
        Assert.IsTrue(probe.Report.Satisfies(5, SchemaAckScope.EveryFence));
    }

    [Test]
    public async Task NoNodeSecret_SendsNoHeader()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        await BuildForwarder(handler).ForwardCreateTableAsync(
            "leader:7070",
            new CreateTableTicket(databaseName: "mydb", tableName: "robots", columns: [new ColumnInfo("id", ColumnType.Id)], constraints: [], ifNotExists: false),
            StableOperationId,
            CancellationToken.None);

        Assert.IsNull(SecretOf(handler.LastRequest));
    }

    private static string? SecretOf(HttpRequestMessage? request) =>
        request is not null && request.Headers.TryGetValues("X-Camus-Node-Secret", out IEnumerable<string>? values)
            ? string.Join(",", values)
            : null;

    // ── ForwardCreateTableAsync ────────────────────────────────────────────────

    [Test]
    public async Task ForwardCreateTable_PostsToCorrectUrl()
    {
        Uri baseUri = new("http://leader-node:5095");
        FakeMessageHandler handler = new(OkResponse(true));

        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler, baseUri);

        CreateTableTicket ticket = new(
            databaseName: "mydb",
            tableName: "robots",
            columns: [new ColumnInfo("id", ColumnType.Id)],
            constraints: [],
            ifNotExists: false
        );

        await forwarder.ForwardCreateTableAsync("leader-node:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.AreEqual(HttpMethod.Post, handler.LastRequest!.Method);
        Assert.AreEqual("http://leader-node:5095/internal/schema-ddl/create-table", handler.LastRequest.RequestUri!.ToString());
    }

    [Test]
    public async Task ForwardCreateTable_PropagatesCallerOperationId()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [new ColumnInfo("id", ColumnType.Id)], [], false);

        await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        string body = await handler.LastRequest!.Content!.ReadAsStringAsync();
        using JsonDocument doc = JsonDocument.Parse(body);
        string operationId = doc.RootElement.GetProperty("operationId").GetString()!;

        Assert.AreEqual(StableOperationId, operationId,
            "forwarder must use the caller-supplied operationId, not mint a new one");
    }

    [Test]
    public async Task ForwardCreateTable_SameOperationIdAcrossRetries()
    {
        // Simulate two not-leader responses then success. The handler collects
        // every operationId it receives so the test can verify they are all equal.
        MultiResponseHandler handler = new(
            NotLeaderResponse(), HttpStatusCode.ServiceUnavailable,
            NotLeaderResponse(), HttpStatusCode.ServiceUnavailable,
            OkResponse(true),   HttpStatusCode.OK
        );
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);
        CreateTableTicket ticket = new("mydb", "robots", [], [], false);

        // The caller holds the stable id (generated once in TryForwardDdlAsync).
        await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);
        await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);
        await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.AreEqual(3, handler.ReceivedOperationIds.Count, "expected 3 calls");
        Assert.IsTrue(
            handler.ReceivedOperationIds.TrueForAll(id => id == StableOperationId),
            "all retries must carry the same operationId"
        );
    }

    [Test]
    public async Task ForwardCreateTable_ReturnsTrueWhenApplied()
    {
        FakeMessageHandler handler = new(OkResponse(applied: true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [], [], false);
        bool? result = await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.AreEqual(true, result);
    }

    [Test]
    public async Task ForwardCreateTable_ReturnsFalseWhenNotApplied()
    {
        FakeMessageHandler handler = new(OkResponse(applied: false));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [], [], ifNotExists: true);
        bool? result = await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.AreEqual(false, result);
    }

    [Test]
    public async Task ForwardCreateTable_ReturnsNullWhenNotLeader()
    {
        FakeMessageHandler handler = new(NotLeaderResponse(), HttpStatusCode.ServiceUnavailable);
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [], [], false);
        bool? result = await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.IsNull(result);
    }

    [Test]
    public void ForwardCreateTable_ThrowsCamusDBExceptionOnFailed()
    {
        FakeMessageHandler handler = new(FailedResponse("CA0042", "Table already exists"), HttpStatusCode.InternalServerError);
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [], [], false);

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(async () =>
            await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None));

        Assert.NotNull(ex);
        Assert.AreEqual("CA0042", ex!.Code);
        Assert.That(ex.Message, Does.Contain("Table already exists"));
    }

    // ── ForwardAlterTableAsync ─────────────────────────────────────────────────

    [Test]
    public async Task ForwardAlterTable_PostsToCorrectUrl()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterTableTicket ticket = new("mydb", "robots", AlterTableOperation.AddColumn, new ColumnInfo("year", ColumnType.Integer64));
        await forwarder.ForwardAlterTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.That(handler.LastRequest!.RequestUri!.ToString(), Does.EndWith("/internal/schema-ddl/alter-table"));
    }

    [Test]
    public async Task ForwardAlterTable_SerializesColumnCorrectly()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterTableTicket ticket = new("mydb", "robots", AlterTableOperation.AddColumn, new ColumnInfo("year", ColumnType.Integer64, notNull: true));
        await forwarder.ForwardAlterTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        string body = await handler.LastRequest!.Content!.ReadAsStringAsync();
        using JsonDocument doc = JsonDocument.Parse(body);
        JsonElement column = doc.RootElement.GetProperty("column");

        Assert.AreEqual("year", column.GetProperty("name").GetString());
        Assert.IsTrue(column.GetProperty("notNull").GetBoolean());
    }

    // ── ForwardAlterIndexAsync ─────────────────────────────────────────────────

    [Test]
    public async Task ForwardAlterIndex_PostsToCorrectUrl()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterIndexTicket ticket = new("mydb", "robots", "name_idx",
            [new ColumnIndexInfo("name", OrderType.Ascending)],
            AlterIndexOperation.AddIndex);

        await forwarder.ForwardAlterIndexAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.That(handler.LastRequest!.RequestUri!.ToString(), Does.EndWith("/internal/schema-ddl/alter-index"));
    }

    [Test]
    public async Task ForwardAlterIndex_SerializesIndexNameAndColumns()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterIndexTicket ticket = new("mydb", "robots", "name_idx",
            [new ColumnIndexInfo("name", OrderType.Ascending)],
            AlterIndexOperation.AddUniqueIndex);

        await forwarder.ForwardAlterIndexAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        string body = await handler.LastRequest!.Content!.ReadAsStringAsync();
        using JsonDocument doc = JsonDocument.Parse(body);

        Assert.AreEqual("name_idx", doc.RootElement.GetProperty("indexName").GetString());
        Assert.AreEqual(1, doc.RootElement.GetProperty("columns").GetArrayLength());
        Assert.AreEqual("name", doc.RootElement.GetProperty("columns")[0].GetProperty("name").GetString());
    }

    /// <summary>
    /// The leader rebuilds the ticket from this body only. A covering index whose INCLUDE list is not
    /// on the wire is built without it, and a DROP INDEX IF EXISTS without its flag fails on the leader.
    /// </summary>
    [Test]
    public async Task ForwardAlterIndex_SerializesIncludeColumnsAndIfExists()
    {
        FakeMessageHandler addHandler = new(OkResponse(true));
        AlterIndexTicket add = new("mydb", "robots", "name_idx",
            [new ColumnIndexInfo("name", OrderType.Ascending)],
            AlterIndexOperation.AddIndex,
            includeColumns: ["year", "score"]);

        await BuildForwarder(addHandler).ForwardAlterIndexAsync("leader:7070", add, StableOperationId, CancellationToken.None);

        using (JsonDocument doc = JsonDocument.Parse(await addHandler.LastRequest!.Content!.ReadAsStringAsync()))
        {
            JsonElement include = doc.RootElement.GetProperty("includeColumns");
            Assert.AreEqual(2, include.GetArrayLength());
            Assert.AreEqual("year", include[0].GetString());
            Assert.AreEqual("score", include[1].GetString());
            Assert.IsFalse(doc.RootElement.GetProperty("ifExists").GetBoolean());
        }

        FakeMessageHandler dropHandler = new(OkResponse(false));
        AlterIndexTicket drop = new("mydb", "robots", "name_idx", [], AlterIndexOperation.DropIndex, ifExists: true);

        await BuildForwarder(dropHandler).ForwardAlterIndexAsync("leader:7070", drop, StableOperationId, CancellationToken.None);

        using (JsonDocument doc = JsonDocument.Parse(await dropHandler.LastRequest!.Content!.ReadAsStringAsync()))
            Assert.IsTrue(doc.RootElement.GetProperty("ifExists").GetBoolean());
    }

    // ── ForwardDropTableAsync ──────────────────────────────────────────────────

    [Test]
    public async Task ForwardDropTable_PostsToCorrectUrl()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        DropTableTicket ticket = new("mydb", "robots", ifExists: false);
        await forwarder.ForwardDropTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.That(handler.LastRequest!.RequestUri!.ToString(), Does.EndWith("/internal/schema-ddl/drop-table"));
    }

    [Test]
    public async Task ForwardSchemaDelta_PostsTheChangeAndReturnsTheCommittedVersion()
    {
        FakeMessageHandler handler = new(new StringContent(
            JsonSerializer.Serialize(new SchemaDdlForwardResponse { Status = "ok", Applied = true, Version = 42 }, JsonOptions),
            Encoding.UTF8, "application/json"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        SchemaDeltaForward delta = new("mydb", SchemaOp.DropView, [1, 2, 3], new HLCTimestamp(1, 10, 2));
        long? version = await forwarder.ForwardSchemaDeltaAsync("leader:7070", delta, StableOperationId, CancellationToken.None);

        Assert.AreEqual(42, version);
        Assert.That(handler.LastRequest!.RequestUri!.ToString(), Does.EndWith("/internal/schema-ddl/schema-delta"));

        ForwardSchemaDeltaRequest sent = JsonSerializer.Deserialize<ForwardSchemaDeltaRequest>(handler.LastBody!, JsonOptions)!;
        Assert.AreEqual("mydb", sent.DatabaseName);
        Assert.AreEqual((int)SchemaOp.DropView, sent.Op);
        CollectionAssert.AreEqual(new byte[] { 1, 2, 3 }, sent.Payload);
        Assert.AreEqual((1, 10L, 2u), (sent.TsNode, sent.TsPhysical, sent.TsCounter));
    }

    [Test]
    public async Task ForwardSchemaDelta_ReturnsNullWhenTheTargetDoesNotLead()
    {
        FakeMessageHandler handler = new(NotLeaderResponse());
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        SchemaDeltaForward delta = new("mydb", SchemaOp.DropView, [1], new HLCTimestamp(1, 10, 2));
        Assert.IsNull(await forwarder.ForwardSchemaDeltaAsync("leader:7070", delta, StableOperationId, CancellationToken.None));
    }

    [Test]
    public async Task ForwardDropTable_CarriesTheExpectedTableId()
    {
        FakeMessageHandler handler = new(OkResponse(true));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        DropTableTicket ticket = new("mydb", "robots", ifExists: true, allowMaterializedView: true, expectedTableId: "A7");
        await forwarder.ForwardDropTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.That(handler.LastBody, Does.Contain("xpectedTableId\":\"A7\""));
    }

    // ── Transport failure: never sent → null, sent with no answer → SchemaForwardUnansweredException ──

    [Test]
    public async Task ForwardCreateTable_ReturnsNullOnHttpRequestException()
    {
        // Connection refused or DNS failure. The leader never saw the request, so the answer is the one of a
        // node that does not lead, and TryForwardDdlAsync finds a fresh leader.
        ErrorMessageHandler handler = new(new HttpRequestException(HttpRequestError.ConnectionError, "Connection refused"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [new ColumnInfo("id", ColumnType.Id)], [], false);
        bool? result = await forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.IsNull(result, "A failed connection must be converted to null (retry signal)");
    }

    [Test]
    public async Task ForwardAlterTable_ReturnsNullOnHttpRequestException()
    {
        ErrorMessageHandler handler = new(new HttpRequestException(HttpRequestError.ConnectionError, "Network unreachable"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterTableTicket ticket = new("mydb", "robots", AlterTableOperation.AddColumn, new ColumnInfo("year", ColumnType.Integer64));
        bool? result = await forwarder.ForwardAlterTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.IsNull(result);
    }

    [Test]
    public async Task ForwardAlterIndex_ReturnsNullOnHttpRequestException()
    {
        ErrorMessageHandler handler = new(new HttpRequestException(HttpRequestError.ConnectionError, "Network unreachable"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        AlterIndexTicket ticket = new("mydb", "robots", "name_idx",
            [new ColumnIndexInfo("name", OrderType.Ascending)],
            AlterIndexOperation.AddIndex);
        bool? result = await forwarder.ForwardAlterIndexAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.IsNull(result);
    }

    [Test]
    public async Task ForwardDropTable_ReturnsNullOnHttpRequestException()
    {
        ErrorMessageHandler handler = new(new HttpRequestException(HttpRequestError.ConnectionError, "Connection refused"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        DropTableTicket ticket = new("mydb", "robots", ifExists: false);
        bool? result = await forwarder.ForwardDropTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None);

        Assert.IsNull(result);
    }

    [Test]
    public void ForwardCreateTable_SentWithNoAnswer_IsReportedAsUnanswered([Values] bool timeout)
    {
        // A TaskCanceledException with no cancellation by the caller is the timeout of the HTTP client. The other
        // one is a connection that closed before the response. The leader may have applied the change in both.
        ErrorMessageHandler handler = new(timeout
            ? new TaskCanceledException("Request timed out")
            : new HttpRequestException(HttpRequestError.ResponseEnded, "The response ended prematurely"));
        HttpSchemaDdlForwarder forwarder = BuildForwarder(handler);

        CreateTableTicket ticket = new("mydb", "robots", [], [], false);

        Assert.ThrowsAsync<SchemaForwardUnansweredException>(() =>
            forwarder.ForwardCreateTableAsync("leader:7070", ticket, StableOperationId, CancellationToken.None));
    }

    // ── Schema-ops probe ──────────────────────────────────────────────────────

    /// <summary>The probe posts to the schema-ops endpoint with the node secret and reads the highest op of the peer.</summary>
    [Test]
    public async Task SchemaOpsProbe_PostsToTheEndpoint_AndReadsTheHighestOp()
    {
        const string secret = "node-secret-padded-to-meet-the-32-byte-floor";
        FakeMessageHandler handler = new(new StringContent("{\"status\":\"ok\",\"highestSchemaOp\":48}", Encoding.UTF8, "application/json"));

        SchemaOpsProbeAnswer answer = await ((ISchemaOpsPeerProbe)BuildForwarder(handler, nodeSecret: secret))
            .ProbeSchemaOpsAsync("node2:7070", CancellationToken.None);

        Assert.AreEqual(SchemaOpsProbeAnswer.Knows(48), answer);
        Assert.AreEqual("http://fake-leader:5095/internal/schema-ddl/schema-ops", handler.LastRequest!.RequestUri!.ToString());
        Assert.AreEqual(HttpMethod.Post, handler.LastRequest.Method);
        Assert.AreEqual(secret, SecretOf(handler.LastRequest));
    }

    /// <summary>
    /// A build before the endpoint answers 404 for the route, and the gate must count it as a build that cannot
    /// apply the guarded ops. Any other refusal says nothing about the build, so the peer counts as unreachable.
    /// </summary>
    [TestCase(HttpStatusCode.NotFound, true)]
    [TestCase(HttpStatusCode.ServiceUnavailable, false)]
    [TestCase(HttpStatusCode.InternalServerError, false)]
    [TestCase(HttpStatusCode.Forbidden, false)]
    public async Task SchemaOpsProbe_ReadsARefusalByItsStatus(HttpStatusCode status, bool olderBuild)
    {
        FakeMessageHandler handler = new(new StringContent("", Encoding.UTF8, "text/plain"), status);

        SchemaOpsProbeAnswer answer = await ((ISchemaOpsPeerProbe)BuildForwarder(handler)).ProbeSchemaOpsAsync("node2:7070", CancellationToken.None);

        Assert.AreEqual(olderBuild ? SchemaOpsProbeOutcome.OldBuild : SchemaOpsProbeOutcome.Unreachable, answer.Outcome);
    }

    /// <summary>A malformed answer, a transport failure and a probe that runs past the gate's timeout all count as unreachable, and none throws.</summary>
    [Test]
    public async Task SchemaOpsProbe_AMalformedAnswerATransportFailureOrTheTimeout_IsUnreachable()
    {
        FakeMessageHandler malformed = new(new StringContent("not json", Encoding.UTF8, "application/json"));
        Assert.AreEqual(SchemaOpsProbeOutcome.Unreachable,
            (await ((ISchemaOpsPeerProbe)BuildForwarder(malformed)).ProbeSchemaOpsAsync("node2:7070", CancellationToken.None)).Outcome);

        FakeMessageHandler failed = new(new StringContent("{\"status\":\"failed\"}", Encoding.UTF8, "application/json"));
        Assert.AreEqual(SchemaOpsProbeOutcome.Unreachable,
            (await ((ISchemaOpsPeerProbe)BuildForwarder(failed)).ProbeSchemaOpsAsync("node2:7070", CancellationToken.None)).Outcome);

        ErrorMessageHandler refused = new(new HttpRequestException("connection refused"));
        Assert.AreEqual(SchemaOpsProbeOutcome.Unreachable,
            (await ((ISchemaOpsPeerProbe)BuildForwarder(refused)).ProbeSchemaOpsAsync("node2:7070", CancellationToken.None)).Outcome);

        using CancellationTokenSource timeout = new();
        timeout.Cancel();
        ErrorMessageHandler cancelled = new(new TaskCanceledException("the gate's probe timeout"));
        Assert.AreEqual(SchemaOpsProbeOutcome.Unreachable,
            (await ((ISchemaOpsPeerProbe)BuildForwarder(cancelled)).ProbeSchemaOpsAsync("node2:7070", timeout.Token)).Outcome);
    }

    // ── Loaded-extensions probe ───────────────────────────────────────────────

    /// <summary>
    /// A peer that takes the request and does not answer before the caller's token fires is reported as no answer,
    /// with a warning that names it. A cancellation that left the probe would fail <c>CREATE EXTENSION</c> instead
    /// of skipping the peer.
    /// </summary>
    [Test]
    public async Task LoadedExtensionsProbe_APeerThatDoesNotAnswerBeforeTheTimeout_IsNoAnswer()
    {
        HangingMessageHandler handler = new();
        WarningRecorder warnings = new();
        using CancellationTokenSource timeout = new(TimeSpan.FromMilliseconds(100));

        IReadOnlyList<LoadedExtensionProbeEntry>? answer = await ((IExtensionPeerProbe)BuildForwarder(handler, logger: warnings))
            .ProbeLoadedExtensionsAsync("node2:7070", timeout.Token).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.IsNull(answer);
        Assert.IsTrue(handler.WasAsked, "the probe must have sent the request");
        Assert.IsTrue(timeout.IsCancellationRequested, "only the caller's token ends this request");
        Assert.AreEqual(1, warnings.Messages.Count);
        StringAssert.Contains("http://fake-leader:5095/internal/schema-ddl/loaded-extensions", warnings.Messages[0]);
    }

    /// <summary>A refusal, a malformed answer, a transport failure and the timeout of the HTTP client are no answer either.</summary>
    [Test]
    public async Task LoadedExtensionsProbe_ARefusalAMalformedAnswerOrATransportFailure_IsNoAnswer()
    {
        HttpMessageHandler[] handlers =
        [
            new FakeMessageHandler(new StringContent("", Encoding.UTF8, "text/plain"), HttpStatusCode.ServiceUnavailable),
            new FakeMessageHandler(new StringContent("not json", Encoding.UTF8, "application/json")),
            new FakeMessageHandler(new StringContent("{\"status\":\"failed\"}", Encoding.UTF8, "application/json")),
            new ErrorMessageHandler(new HttpRequestException("connection refused")),
            new ErrorMessageHandler(new TaskCanceledException("the timeout of the HTTP client")),
        ];

        for (int i = 0; i < handlers.Length; i++)
            Assert.IsNull(
                await ((IExtensionPeerProbe)BuildForwarder(handlers[i])).ProbeLoadedExtensionsAsync("node2:7070", CancellationToken.None),
                $"handler {i}");
    }

    /// <summary>A peer that answers with no extension loaded is an answer: an empty list, which refuses the statement, and not null.</summary>
    [Test]
    public async Task LoadedExtensionsProbe_ReadsTheBuildsOfThePeer()
    {
        FakeMessageHandler handler = new(new StringContent(
            "{\"status\":\"ok\",\"extensions\":[{\"name\":\"geo\",\"version\":\"1.0.0\"}]}", Encoding.UTF8, "application/json"));

        IReadOnlyList<LoadedExtensionProbeEntry>? answer = await ((IExtensionPeerProbe)BuildForwarder(handler))
            .ProbeLoadedExtensionsAsync("node2:7070", CancellationToken.None);

        Assert.AreEqual(1, answer!.Count);
        Assert.AreEqual("geo", answer[0].Name);
        Assert.AreEqual("1.0.0", answer[0].Version);
        Assert.AreEqual("http://fake-leader:5095/internal/schema-ddl/loaded-extensions", handler.LastRequest!.RequestUri!.ToString());

        FakeMessageHandler none = new(new StringContent("{\"status\":\"ok\",\"extensions\":[]}", Encoding.UTF8, "application/json"));
        Assert.IsEmpty((await ((IExtensionPeerProbe)BuildForwarder(none)).ProbeLoadedExtensionsAsync("node2:7070", CancellationToken.None))!);
    }

    // ── FakeMessageHandler ─────────────────────────────────────────────────────

    private sealed class FakeMessageHandler : HttpMessageHandler
    {
        private readonly HttpContent responseContent;
        private readonly HttpStatusCode statusCode;

        public HttpRequestMessage? LastRequest { get; private set; }

        public string? LastBody { get; private set; }

        public FakeMessageHandler(HttpContent content, HttpStatusCode statusCode = HttpStatusCode.OK)
        {
            this.responseContent = content;
            this.statusCode = statusCode;
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            LastRequest = request;
            LastBody = request.Content is null ? null : await request.Content.ReadAsStringAsync(cancellationToken);
            return new HttpResponseMessage(statusCode) { Content = responseContent };
        }
    }

    // Throws the supplied exception from SendAsync to simulate transport failures.
    private sealed class ErrorMessageHandler(Exception exception) : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromException<HttpResponseMessage>(exception);
    }

    private sealed class WarningRecorder : ILogger<ICamusDB>
    {
        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel == LogLevel.Warning;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (logLevel == LogLevel.Warning)
                Messages.Add(formatter(state, exception));
        }
    }

    // Takes the request and never answers: it ends only when the request is cancelled, as a stalled peer does.
    private sealed class HangingMessageHandler : HttpMessageHandler
    {
        public bool WasAsked { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            WasAsked = true;
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            throw new InvalidOperationException("unreachable: the delay ends only by cancellation");
        }
    }

    // Cycles through a pre-set list of (content, statusCode) pairs and records
    // the operationId from each incoming request body.
    private sealed class MultiResponseHandler : HttpMessageHandler
    {
        private readonly (HttpContent Content, HttpStatusCode Status)[] responses;
        private int index;

        public List<string> ReceivedOperationIds { get; } = [];

        public MultiResponseHandler(params object[] alternating)
        {
            responses = new (HttpContent, HttpStatusCode)[alternating.Length / 2];
            for (int i = 0; i < alternating.Length; i += 2)
                responses[i / 2] = ((HttpContent)alternating[i], (HttpStatusCode)alternating[i + 1]);
        }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            string body = await request.Content!.ReadAsStringAsync(cancellationToken);
            using JsonDocument doc = JsonDocument.Parse(body);
            ReceivedOperationIds.Add(doc.RootElement.GetProperty("operationId").GetString()!);

            var (content, status) = responses[index % responses.Length];
            index++;
            return new HttpResponseMessage(status) { Content = content };
        }
    }
}
