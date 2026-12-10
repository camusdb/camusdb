/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Net;
using System.Net.Http;
using System.Net.Http.Json;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging.Abstractions;

using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Config;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Both ends of the activity wire in one test: the production <see cref="HttpClusterActivityTransport"/>
/// sends its request through a handler that decodes it, calls the real
/// <see cref="ClusterActivityController"/> action, and encodes the answer the way the host's JSON
/// formatter does (the web defaults). A field that one end spells differently, a record that does
/// not round-trip, or a viewer that is lost on the way fails here.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestClusterActivityWire : BaseTest
{
    private static readonly JsonSerializerOptions Web = new(JsonSerializerDefaults.Web);

    /// <summary>Routes a transport request to the controller, as the host would.</summary>
    private sealed class ControllerHandler(CommandExecutor executor, NodeStatsCollector nodeStats) : HttpMessageHandler
    {
        public string? LastSecret { get; private set; }

        public string? LastPath { get; private set; }

        protected override async Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
        {
            LastPath = request.RequestUri!.AbsolutePath;
            LastSecret = request.Headers.TryGetValues("X-Camus-Node-Secret", out IEnumerable<string>? values) ? values.Single() : null;

            string body = await request.Content!.ReadAsStringAsync(cancellationToken);
            ClusterActivityController controller = new(executor, nodeStats)
            {
                ControllerContext = new ControllerContext { HttpContext = new DefaultHttpContext() },
            };

            object? answer = LastPath switch
            {
                ClusterActivityWire.QueriesPath =>
                    (await controller.ListQueries(JsonSerializer.Deserialize<ClusterActivityWire.ListRequest>(body, Web)!)).Value,
                ClusterActivityWire.ConnectionsPath =>
                    (await controller.ListConnections(JsonSerializer.Deserialize<ClusterActivityWire.ListRequest>(body, Web)!)).Value,
                ClusterActivityWire.CancelPath =>
                    controller.Cancel(JsonSerializer.Deserialize<ClusterActivityWire.CancelRequest>(body, Web)!).Value,
                ClusterActivityWire.TransactionsPath =>
                    (await controller.ListTransactions(JsonSerializer.Deserialize<ClusterActivityWire.ListRequest>(body, Web)!)).Value,
                ClusterActivityWire.KillTransactionPath =>
                    (await controller.KillTransaction(JsonSerializer.Deserialize<ClusterActivityWire.KillTransactionRequest>(body, Web)!)).Value,
                ClusterActivityWire.IndexUsagePath =>
                    controller.GetIndexUsage(JsonSerializer.Deserialize<ClusterActivityWire.IndexUsageRequest>(body, Web)!).Value,
                ClusterActivityWire.NodeStatsPath =>
                    controller.GetNodeStats(JsonSerializer.Deserialize<ClusterActivityWire.NodeStatsRequest>(body, Web)!).Value,
                _ => null,
            };

            if (answer is null)
                return new HttpResponseMessage(HttpStatusCode.NotFound);

            return new HttpResponseMessage(HttpStatusCode.OK) { Content = JsonContent.Create(answer, answer.GetType(), options: Web) };
        }
    }

    private ControllerHandler Handler(CommandExecutor executor) => new(executor, NodeStatsTestFactory.Create(executor, TestNode!));

    private static HttpClusterActivityTransport Transport(HttpMessageHandler handler)
        => new(new HttpClient(handler),
            new PeerEndpointResolver(["peer:2070"], ["http://peer:5095"], 5095, false, NullLogger<ICamusDB>.Instance),
            "s3cret");

    [Test]
    public async Task ListsAndCancelsAcrossTheWire()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        ControllerHandler handler = Handler(executor);
        HttpClusterActivityTransport transport = Transport(handler);

        Principal alice = new("alice", isSuperuser: false, grants: [], userId: "u-alice");

        (_, IAsyncEnumerable<QueryResultRow> held) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", "SHOW QUERIES", null, alice));
        await using IAsyncEnumerator<QueryResultRow> cursor = held.GetAsyncEnumerator();
        Assert.That(await cursor.MoveNextAsync(), Is.True);
        string id = cursor.Current.Row["query_id"].StrValue!;

        ClientConnection connection = executor.QueryActivity.Connections.Open("kestrel-wire", "203.0.113.9");

        // Everything round-trips, including the start time and the booleans.
        List<QueryActivityRow> rows = await transport.ListQueriesAsync("peer:2070", ActivityViewer.All, default);
        QueryActivityRow row = rows.Single(r => r.QueryId == id);
        Assert.That(row.UserName, Is.EqualTo("alice"));
        Assert.That(row.Kind, Is.EqualTo("show_queries"));
        Assert.That(row.Cancellable, Is.True);
        Assert.That(row.StartedAt, Is.Not.EqualTo(default(DateTime)));
        Assert.That(handler.LastSecret, Is.EqualTo("s3cret"));
        Assert.That(handler.LastPath, Is.EqualTo(ClusterActivityWire.QueriesPath));

        // The viewer crosses the wire and the peer filters by it.
        ActivityViewer bob = new(false, "bob", "u-bob");
        Assert.That(await transport.ListQueriesAsync("peer:2070", bob, default), Is.Empty);
        Assert.That(await transport.CancelAsync("peer:2070", id, bob, default), Is.EqualTo(QueryCancelOutcome.NotFound));

        ConnectionActivityRow wireConnection = (await transport.ListConnectionsAsync("peer:2070", ActivityViewer.All, default)).Single();
        Assert.That(wireConnection.ConnectionId, Is.EqualTo(connection.Id));
        Assert.That(wireConnection.ClientAddress, Is.EqualTo("203.0.113.9"));

        // The outcome enum crosses the wire, and the cancel reaches the statement.
        Assert.That(await transport.CancelAsync("peer:2070", id, ActivityViewer.All, default), Is.EqualTo(QueryCancelOutcome.Cancelled));
        CamusDBException? stopped = Assert.ThrowsAsync<CamusDBException>(async () => await cursor.MoveNextAsync());
        Assert.That(stopped!.Code, Is.EqualTo(CamusDBErrorCodes.QueryCancelled));

        connection.Close();
        GC.KeepAlive(db);
    }

    [Test]
    public async Task ListsAndKillsTransactionsAcrossTheWire()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        HttpTransactionCoordinator coordinator = new(executor);
        ControllerHandler handler = Handler(executor);
        HttpClusterActivityTransport transport = Transport(handler);

        Principal alice = new("alice", isSuperuser: false, grants: [], userId: "u-alice");
        AuthorizationContext.Current = new AuthorizationScope(alice, null);
        StatementOrigin.Current = new StatementOrigin("grpc", null, "203.0.113.9");
        KvTransaction tx;
        try
        {
            tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);
        }
        finally
        {
            AuthorizationContext.Current = default;
            StatementOrigin.Current = null;
        }

        // Everything round-trips, including the start time, the state and the booleans.
        TransactionActivityRow row = (await transport.ListTransactionsAsync("peer:2070", ActivityViewer.All, default)).Single();
        Assert.That(row.TransactionId, Does.EndWith($"-t{tx.ClientId.L}.{tx.ClientId.C}"));
        Assert.That(row.UserName, Is.EqualTo("alice"));
        Assert.That(row.Database, Is.EqualTo(db));
        Assert.That(row.Transport, Is.EqualTo("grpc"));
        Assert.That(row.ClientAddress, Is.EqualTo("203.0.113.9"));
        Assert.That(row.State, Is.EqualTo(TransactionActivityStates.Idle));
        Assert.That(row.HoldsDdlLock, Is.False);
        Assert.That(row.StartedAt, Is.Not.EqualTo(default(DateTime)));
        Assert.That(handler.LastPath, Is.EqualTo(ClusterActivityWire.TransactionsPath));
        Assert.That(handler.LastSecret, Is.EqualTo("s3cret"));

        // The viewer crosses the wire, and the peer filters and refuses by it.
        ActivityViewer bob = new(false, "bob", "u-bob");
        TransactionKiller killer = new("bob", "198.51.100.1", "asking:2070");
        Assert.That(await transport.ListTransactionsAsync("peer:2070", bob, default), Is.Empty);
        Assert.That(await transport.KillTransactionAsync("peer:2070", row.TransactionId, bob, killer, default), Is.EqualTo(TransactionKillOutcome.NotFound));
        Assert.That(tx.KillReason, Is.Null);

        // The killer crosses the wire too: the client of the killed transaction reads the user name.
        TransactionKillOutcome outcome = await transport.KillTransactionAsync(
            "peer:2070", row.TransactionId, new ActivityViewer(false, "alice", "u-alice"), killer with { UserName = "alice" }, default);
        Assert.That(outcome, Is.EqualTo(TransactionKillOutcome.Killed));
        Assert.That(handler.LastPath, Is.EqualTo(ClusterActivityWire.KillTransactionPath));
        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.RolledBack));
        Assert.That(tx.KillReason, Does.Contain("user 'alice'"));
    }

    /// <summary>
    /// A viewer with <see cref="ActivityViewer.MonitorsAll"/> crosses the wire: the peer lists the rows of
    /// another user with the literals of their SQL text masked, and refuses to cancel or kill them. A body
    /// from a node of an older build has no such field, and reads as a viewer that sees its own rows only.
    /// </summary>
    [Test]
    public async Task MonitorViewerCrossesTheWire_SeesMaskedRows_AndActsOnlyOnItsOwn()
    {
        (string db, _, CommandExecutor executor) = await CreateDatabase();
        HttpTransactionCoordinator coordinator = new(executor);
        HttpClusterActivityTransport transport = Transport(Handler(executor));

        Principal alice = new("alice", isSuperuser: false, grants: [], userId: "u-alice");
        ActivityViewer monitor = new(false, "mon", "u-mon", MonitorsAll: true);

        (_, IAsyncEnumerable<QueryResultRow> held) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", "SHOW QUERIES LIKE '%alice-secret%'", null, alice));
        await using IAsyncEnumerator<QueryResultRow> cursor = held.GetAsyncEnumerator();
        Assert.That(await cursor.MoveNextAsync(), Is.True);
        string queryId = cursor.Current.Row["query_id"].StrValue!;

        QueryActivityRow queryRow = (await transport.ListQueriesAsync("peer:2070", monitor, default)).Single(r => r.QueryId == queryId);
        Assert.That(queryRow.Sql, Is.EqualTo("SHOW QUERIES LIKE ?"));
        Assert.That(await transport.CancelAsync("peer:2070", queryId, monitor, default), Is.EqualTo(QueryCancelOutcome.NotPermitted));

        AuthorizationContext.Current = new AuthorizationScope(alice, null);
        KvTransaction tx;
        try
        {
            tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);
        }
        finally
        {
            AuthorizationContext.Current = default;
        }

        tx.Activity!.NoteStatement("UPDATE items SET email = 'alice@example.com' WHERE id = 7", alice, maxSqlLength: 4096);

        TransactionActivityRow txRow = (await transport.ListTransactionsAsync("peer:2070", monitor, default)).Single();
        Assert.That(txRow.UserName, Is.EqualTo("alice"));
        Assert.That(txRow.LastSql, Is.EqualTo("UPDATE items SET email = ? WHERE id = ?"));
        Assert.That((await transport.ListTransactionsAsync("peer:2070", ActivityViewer.All, default)).Single().LastSql, Does.Contain("alice@example.com"));

        TransactionKiller killer = new("mon", "198.51.100.1", "asking:2070");
        Assert.That(await transport.KillTransactionAsync("peer:2070", txRow.TransactionId, monitor, killer, default),
            Is.EqualTo(TransactionKillOutcome.NotPermitted));
        Assert.That(tx.KillReason, Is.Null);
        Assert.That(tx.Status, Is.Not.EqualTo(KvTransactionStatus.RolledBack));

        // The body of a node that does not know the flag.
        ActivityViewer old = JsonSerializer.Deserialize<ClusterActivityWire.ListRequest>(
            "{\"viewer\":{\"seesAll\":false,\"userName\":\"mon\",\"userId\":\"u-mon\"}}", Web)!.Viewer;
        Assert.That(old.MonitorsAll, Is.False);
        Assert.That(await transport.ListTransactionsAsync("peer:2070", old, default), Is.Empty);

        await transport.KillTransactionAsync("peer:2070", txRow.TransactionId, ActivityViewer.All, killer, default);
        await transport.CancelAsync("peer:2070", queryId, ActivityViewer.All, default);
    }

    /// <summary>A rollback that failed on the owner reaches the asking node as the owner's error, not as an unreachable peer.</summary>
    [Test]
    public async Task OwnerErrorCrossesTheWireAsItsCode()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();
        executor.QueryActivityService.AttachTransactions(new FailingSource());
        HttpClusterActivityTransport transport = Transport(Handler(executor));

        CamusDBException? error = Assert.ThrowsAsync<CamusDBException>(() => transport.KillTransactionAsync(
            "peer:2070", executor.QueryActivity.IdPrefix + "-t1.2", ActivityViewer.All, new TransactionKiller(null, null, "n"), default));
        Assert.That(error!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionFinalizeUnresolved));
        Assert.That(error.Message, Is.EqualTo("rollback did not finish"));
    }

    /// <summary>
    /// The counters cross the wire with their ids, their times as UTC, and the node's start and setting.
    /// The peer answers for a database it does not have in memory, and the answer does not load it.
    /// </summary>
    [Test]
    public async Task IndexCountersCrossTheWireWithoutOpeningTheDatabase()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE robots (id INT64 PRIMARY KEY, year INT64)", null));
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE owners (id INT64 PRIMARY KEY)", null));
        await database.Transactions.CommitAsync(ddl);

        KvTransaction write = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(write, db, "INSERT INTO robots (id, year) VALUES (1, 2001), (2, 2002)", null));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(write, db, "INSERT INTO owners (id) VALUES (1)", null));
        await database.Transactions.CommitAsync(write);

        string robots = database.Schema.Tables["robots"].Id!;
        string primaryKey = database.Schema.Tables["robots"].Indexes!.Single().KvId;
        string databaseId = database.Id;

        await executor.CloseDatabase(new CloseDatabaseTicket(db));
        Assert.That(executor.IsDatabaseResident(databaseId), Is.False);

        ControllerHandler handler = Handler(executor);
        HttpClusterActivityTransport transport = Transport(handler);

        NodeIndexUsage all = await transport.GetIndexUsageAsync("peer:2070", databaseId, tableId: null, default);
        Assert.That(handler.LastPath, Is.EqualTo(ClusterActivityWire.IndexUsagePath));
        Assert.That(handler.LastSecret, Is.EqualTo("s3cret"));
        Assert.That(all.Counting, Is.True);
        Assert.That(all.StartedAt.Kind, Is.EqualTo(DateTimeKind.Utc));
        Assert.That(all.Counts.Select(c => c.TableId).Distinct().Count(), Is.EqualTo(2));

        NodeIndexUsage one = await transport.GetIndexUsageAsync("peer:2070", databaseId, robots, default);
        IndexUsageCount count = one.Counts.Single();
        Assert.That(count, Is.EqualTo(executor.QueryActivityService.LocalIndexUsage(databaseId, robots).Counts.Single()));
        Assert.That((count.TableId, count.IndexId), Is.EqualTo((robots, primaryKey)));
        Assert.That(count.Writes, Is.EqualTo(2));
        Assert.That(count.TrackedSince.Kind, Is.EqualTo(DateTimeKind.Utc));

        Assert.That((await transport.GetIndexUsageAsync("peer:2070", "no-such-database", tableId: null, default)).Counts, Is.Empty);
        Assert.That(executor.IsDatabaseResident(databaseId), Is.False, "a peer's question must not load the database");
    }

    /// <summary>
    /// Node stats cross the wire whole. An unreadable value stays -1 with its entry in the errors, and does
    /// not arrive as 0.
    /// </summary>
    [Test]
    public async Task NodeStatsCrossTheWire()
    {
        (_, _, CommandExecutor executor) = await CreateDatabase();
        NodeResourceSampler notSampled = new(NodeStoragePaths.From(executor.Options, TestNode!.Options), NullLogger.Instance);
        ControllerHandler handler = new(executor, new NodeStatsCollector(executor, TestNode!, notSampled, "wire-version"));

        NodeStats stats = await Transport(handler).GetNodeStatsAsync("peer:2070", default);

        Assert.That(handler.LastPath, Is.EqualTo(ClusterActivityWire.NodeStatsPath));
        Assert.That(stats.Node.Version, Is.EqualTo("wire-version"));
        Assert.That(stats.Node.Endpoint, Is.EqualTo(TestNode!.Raft.GetLocalEndpoint()));
        Assert.That(stats.Disks[0].Role, Is.EqualTo(DiskVolumeStats.DataRole));
        Assert.That(stats.Disks[0].TotalBytes, Is.GreaterThan(0));
        Assert.That(stats.Memory.ProcessWorkingSetBytes, Is.GreaterThan(0));
        Assert.That(stats.Cpu.ProcessCpuPercent, Is.EqualTo(-1));
        Assert.That(stats.Errors.Select(e => e.Field), Does.Contain("cpu.process_cpu_percent"));
    }

    /// <summary>Test-only: a peer whose version does not have the route that is asked.</summary>
    private sealed class OldVersionHandler : HttpMessageHandler
    {
        protected override Task<HttpResponseMessage> SendAsync(HttpRequestMessage request, CancellationToken cancellationToken)
            => Task.FromResult(new HttpResponseMessage(HttpStatusCode.NotFound));
    }

    /// <summary>A peer too old for a list is a node without an answer. This node's own answer is still there.</summary>
    [Test]
    public async Task APeerWithoutTheRouteIsAnErrorThatNamesTheReason()
    {
        (_, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        QueryActivityService service = new(
            new QueryActivityRegistry(Options, () => "asking:2070"), Transport(new OldVersionHandler()), () => ["peer:2070"],
            new IndexUsageRegistry(Options), Options);
        service.AttachNodeStats(NodeStatsTestFactory.Create(executor, TestNode!).Collect);

        List<NodeAnswer<NodeIndexUsage>> usage = await service.GatherIndexUsageAsync(database.Id, tableId: null, default);
        Assert.That(usage.Select(a => a.Node), Is.EqualTo(new[] { "asking:2070", "peer:2070" }));
        Assert.That(usage[0].Value, Is.Not.Null);
        Assert.That(usage[1].Value, Is.Null);
        Assert.That(usage[1].Error, Does.Contain("404").And.Contain("older version"));

        List<NodeAnswer<NodeStats>> stats = await service.GatherNodeStatsAsync(default);
        Assert.That(stats[0].Error, Is.Null);
        Assert.That(stats[1].Value, Is.Null);
        Assert.That(stats[1].Error, Does.Contain("older version"));
    }

    /// <summary>Test-only: a host whose kill always fails its rollback.</summary>
    private sealed class FailingSource : ITransactionActivitySource
    {
        public void Snapshot(List<TrackedTransaction> into) { }

        public Task<TransactionKillOutcome> KillAsync(long physical, uint counter, ActivityViewer viewer, TransactionKiller killedBy, TimeSpan wait)
            => throw new CamusDBException(CamusDBErrorCodes.TransactionFinalizeUnresolved, "rollback did not finish");
    }
}
