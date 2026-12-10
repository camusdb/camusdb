/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

using Kahuna.Server.Communication.Internode;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;

using CamusDB.Core;
using Kahuna;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Tests.Diagnostics;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>SHOW CLUSTER QUERIES</c>, <c>SHOW CLUSTER CONNECTIONS</c>, <c>SHOW CLUSTER TRANSACTIONS</c>, <c>SHOW
/// CLUSTER INDEX USAGE</c>, the dashboard's read of every member's resources, and a
/// <c>CANCEL QUERY</c> or <c>KILL TRANSACTION</c> routed to the node that owns the id, on a three-node
/// in-process cluster. The peers are reached
/// through <see cref="InProcessClusterActivityTransport"/>, which applies the same node-local list and
/// viewer filter as the host's <c>/internal/activity/*</c> endpoints.
///
/// <para>The held statement is a <c>SHOW QUERIES</c> on node 2 with its one row read and its cursor
/// kept: it needs no database, so the test does not depend on schema replication, and it stays
/// listed for exactly as long as the test keeps the cursor.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestQueryActivityCluster
{
    private static readonly ILogger<ICamusDB> Logger = NullLogger<ICamusDB>.Instance;

    private static int nextPortBase = 9900;

    private EmbeddedKahuna[] nodes = [];

    private CommandExecutor[] executors = [];

    private DatabaseRegistry? registry;

    private InProcessClusterNodes members = new();

    [SetUp]
    public async Task StartClusterAsync()
    {
        CamusDBOptions options = CamusDBOptions.Default;

        InMemoryCommunication raft = new();
        MemoryInterNodeCommmunication interNode = new();

        int portBase = Interlocked.Add(ref nextPortBase, 10);
        int[] ports = [portBase + 1, portBase + 2, portBase + 3];

        nodes = new EmbeddedKahuna[3];
        for (int i = 0; i < 3; i++)
        {
            List<RaftNode> peers = ports.Where((_, j) => j != i).Select(p => new RaftNode($"localhost:{p}")).ToList();
            nodes[i] = new EmbeddedKahuna(
                new EmbeddedKahunaOptions
                {
                    ReadIOThreads = 1,
                    WriteIOThreads = 1,
                    NodeName = $"node{i + 1}",
                    NodeId = i + 1,
                    Host = "localhost",
                    Port = ports[i],
                    Storage = "memory",
                    WalStorage = "memory",
                    InitialPartitions = 3,
                }.WithTestNodeDefaults(),
                interNode,
                raft,
                new StaticDiscovery(peers));
        }

        raft.SetNodes(nodes.ToDictionary(n => n.Raft.GetLocalEndpoint(), n => n.Raft));
        interNode.SetNodes(nodes.ToDictionary(n => n.Raft.GetLocalEndpoint(), n => n.Kahuna));

        foreach (EmbeddedKahuna node in nodes)
            await node.Raft.UpdateNodes();

        await Task.WhenAll(nodes.Select(n => n.StartAsync(CancellationToken.None))).WaitAsync(TimeSpan.FromSeconds(10));

        registry = await DatabaseRegistry.OpenAsync(nodes[0], options);

        members = new InProcessClusterNodes();
        InProcessClusterActivityTransport transport = new(members);

        // Any node may run the DDL of a test. It goes to the schema leader, and the followers' acks go back.
        InProcessSchemaDdlForwarder schemaTransport = new(members);
        foreach (EmbeddedKahuna node in nodes)
            node.SetSchemaAckForwarder(schemaTransport);

        executors = nodes.Select(node => new CommandExecutor(
            new CommandValidator(options),
            new CatalogsManager(Logger),
            Logger,
            options,
            sharedNode: node,
            registry: registry,
            schemaDdlForwarder: schemaTransport,
            isClusterMode: true,
            activityTransport: transport)).ToArray();

        for (int i = 0; i < 3; i++)
            members.Register(nodes[i], executors[i]);
    }

    [TearDown]
    public async Task StopClusterAsync()
    {
        foreach (CommandExecutor executor in executors)
            try { await executor.DisposeAsync(); } catch { }

        if (registry is not null)
            try { await registry.DisposeAsync(); } catch { }

        foreach (EmbeddedKahuna node in nodes)
            try { await node.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)); } catch { }
    }

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", sql, null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        return rows;
    }

    private static async Task<(IAsyncEnumerator<QueryResultRow> cursor, string id)> HoldAsync(CommandExecutor executor)
    {
        (_, IAsyncEnumerable<QueryResultRow> held) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", "SHOW QUERIES", null));

        IAsyncEnumerator<QueryResultRow> cursor = held.GetAsyncEnumerator();
        Assert.That(await cursor.MoveNextAsync(), Is.True);
        return (cursor, cursor.Current.Row["query_id"].StrValue!);
    }

    [Test]
    public async Task OneNodeListsAndCancelsAStatementThatRunsOnAnother()
    {
        (IAsyncEnumerator<QueryResultRow> cursor, string heldId) = await HoldAsync(executors[1]);
        string node2 = nodes[1].Raft.GetLocalEndpoint();

        // The node-local form on node 1 does not see it; the cluster form does, labelled with its node.
        Assert.That((await QueryAsync(executors[0], "SHOW QUERIES")).Any(r => r.Row["query_id"].StrValue == heldId), Is.False);

        List<QueryResultRow> cluster = await QueryAsync(executors[0], "SHOW CLUSTER QUERIES");
        QueryResultRow remote = cluster.Single(r => r.Row["query_id"].StrValue == heldId);
        Assert.That(remote.Row["node"].StrValue, Is.EqualTo(node2));
        Assert.That(cluster.All(r => r.Row["error"].Type == ColumnType.Null), Is.True);

        // The cancel goes to node 2 by the node tag in the id.
        await executors[0].ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"CANCEL QUERY '{heldId}'", null));

        CamusDBException? stopped = Assert.ThrowsAsync<CamusDBException>(async () => await cursor.MoveNextAsync());
        Assert.That(stopped!.Code, Is.EqualTo(CamusDBErrorCodes.QueryCancelled));
        await cursor.DisposeAsync();

        CamusDBException? gone = Assert.ThrowsAsync<CamusDBException>(() =>
            executors[2].ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"CANCEL QUERY '{heldId}'", null)));
        Assert.That(gone!.Code, Is.EqualTo(CamusDBErrorCodes.QueryNotFound));
    }

    [Test]
    public async Task ClusterConnectionsGatherEveryNode()
    {
        ClientConnection onNode3 = executors[2].QueryActivity.Connections.Open("kestrel-n3", "198.51.100.3");

        List<QueryResultRow> rows = await QueryAsync(executors[0], "SHOW CLUSTER CONNECTIONS");

        QueryResultRow row = rows.Single();
        Assert.That(row.Row["connection_id"].StrValue, Is.EqualTo(onNode3.Id));
        Assert.That(row.Row["node"].StrValue, Is.EqualTo(nodes[2].Raft.GetLocalEndpoint()));
        Assert.That(row.Row["client_address"].StrValue, Is.EqualTo("198.51.100.3"));

        onNode3.Close();
    }

    /// <summary>
    /// Begins an explicit transaction on node 1, through the host coordinator of node 1. The other nodes
    /// have no coordinator, so whatever they report about it came over the activity channel.
    /// </summary>
    private async Task<(HttpTransactionCoordinator Coordinator, KvTransaction Tx)> BeginOnNode1Async()
    {
        string db = "kdb" + Guid.NewGuid().ToString("n")[..8];
        await executors[0].CreateDatabase(new CreateDatabaseTicket(db, ifNotExists: false));

        HttpTransactionCoordinator coordinator = new(executors[0]);
        KvTransaction tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);
        return (coordinator, tx);
    }

    private static Task KillAsync(CommandExecutor executor, string id)
        => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"KILL TRANSACTION '{id}'", null));

    [Test]
    public async Task OneNodeListsATransactionThatAnotherHolds_AndAThirdKillsIt()
    {
        (HttpTransactionCoordinator coordinator, KvTransaction tx) = await BeginOnNode1Async();
        string node1 = nodes[0].Raft.GetLocalEndpoint();

        Assert.That(await QueryAsync(executors[1], "SHOW TRANSACTIONS"), Is.Empty, "node 2 holds no transaction");

        List<QueryResultRow> cluster = await QueryAsync(executors[1], "SHOW CLUSTER TRANSACTIONS");
        QueryResultRow remote = cluster.Single();
        Assert.That(remote.Row["node"].StrValue, Is.EqualTo(node1));
        Assert.That(remote.Row["state"].StrValue, Is.EqualTo("idle"));
        Assert.That(remote.Row["error"].Type, Is.EqualTo(ColumnType.Null));
        string id = remote.Row["transaction_id"].StrValue!;

        // The kill goes to node 1 by the node tag in the id.
        await KillAsync(executors[2], id);

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.RolledBack));
        Assert.That(coordinator.ActiveCount, Is.EqualTo(0));
        Assert.That(await QueryAsync(executors[1], "SHOW CLUSTER TRANSACTIONS"), Is.Empty);

        // A repeated kill of the same id reports the rollback again; an unknown id is not found.
        await KillAsync(executors[1], id);
        string otherHandle = id[..(id.LastIndexOf('.') + 1)] + "4294967294";
        CamusDBException? unknown = Assert.ThrowsAsync<CamusDBException>(() => KillAsync(executors[1], otherHandle));
        Assert.That(unknown!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionNotFound));
    }

    [Test]
    public async Task KillOfATransactionOnAnUnreachableNode_SaysItMayBeOpen()
    {
        (HttpTransactionCoordinator coordinator, KvTransaction tx) = await BeginOnNode1Async();
        string node1 = nodes[0].Raft.GetLocalEndpoint();
        string id = (await QueryAsync(executors[1], "SHOW CLUSTER TRANSACTIONS")).Single().Row["transaction_id"].StrValue!;

        // Node 1 leaves the address book and fails the way an unreachable host fails.
        members.Unregister(node1);

        CamusDBException? unreachable = Assert.ThrowsAsync<CamusDBException>(() => KillAsync(executors[1], id));
        Assert.That(unreachable!.Code, Is.EqualTo(CamusDBErrorCodes.TransactionOwnerUnreachable));
        Assert.That(unreachable.Message, Does.Contain("may still be open"));

        QueryResultRow error = (await QueryAsync(executors[1], "SHOW CLUSTER TRANSACTIONS")).Single();
        Assert.That(error.Row["node"].StrValue, Is.EqualTo(node1));
        Assert.That(error.Row["transaction_id"].Type, Is.EqualTo(ColumnType.Null));
        Assert.That(error.Row["error"].Type, Is.Not.EqualTo(ColumnType.Null));

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Active));
        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    [Test]
    public async Task UnreachablePeerGivesAnErrorRowAndTheOthersStillAnswer()
    {
        (IAsyncEnumerator<QueryResultRow> cursor, string heldId) = await HoldAsync(executors[1]);
        string node3 = nodes[2].Raft.GetLocalEndpoint();

        // A member that left the address book fails the way an unreachable host fails.
        members.Unregister(node3);

        List<QueryResultRow> rows = await QueryAsync(executors[0], "SHOW CLUSTER QUERIES");

        QueryResultRow error = rows.Single(r => r.Row["error"].Type != ColumnType.Null);
        Assert.That(error.Row["node"].StrValue, Is.EqualTo(node3));
        Assert.That(error.Row["query_id"].Type, Is.EqualTo(ColumnType.Null));
        Assert.That(rows.Any(r => r.Row["query_id"].StrValue == heldId), Is.True, "node 2 still answered");

        await cursor.DisposeAsync();
    }

    // ─── The dashboard's Activity view on the cluster ─────────────────────────

    /// <summary>The dashboard controller of node <paramref name="index"/>, with a request as its own page sends it.</summary>
    private DashboardController DashboardOf(int index, HttpTransactionCoordinator coordinator, object? body = null)
    {
        Microsoft.AspNetCore.Http.DefaultHttpContext http = new();
        http.Connection.RemoteIpAddress = System.Net.IPAddress.Loopback;
        http.Request.Host = new Microsoft.AspNetCore.Http.HostString("localhost:8081");

        if (body is not null)
        {
            byte[] bytes = System.Text.Encoding.UTF8.GetBytes(System.Text.Json.JsonSerializer.Serialize(body));
            http.Request.Method = "POST";
            http.Request.ContentType = "application/json";
            http.Request.Headers.Origin = "http://localhost:8081";
            http.Request.Body = new System.IO.MemoryStream(bytes);
            http.Request.ContentLength = bytes.Length;
        }

        CamusDBOptions options = CamusDBOptions.Default;
        return new DashboardController(executors[index], coordinator, Logger, options, nodes[index],
            new ForegroundRequestGauge(), new PreparedStatementRegistry(options),
            NodeStatsTestFactory.Create(executors[index], nodes[index]))
        {
            ControllerContext = new Microsoft.AspNetCore.Mvc.ControllerContext { HttpContext = http },
        };
    }

    private static T Payload<T>(Microsoft.AspNetCore.Mvc.IActionResult result) where T : class =>
        (T)((Microsoft.AspNetCore.Mvc.JsonResult)result).Value!;

    /// <summary>
    /// Only the leader of a partition knows its followers. The dashboard of any other node must answer
    /// null for them, never 0, and the leader answers a value once a follower has reported. Every node
    /// lists every partition, and each partition is led by one of them.
    /// </summary>
    [Test]
    public async Task Dashboard_PartitionsShowFollowerHealthOnTheLeaderOnly()
    {
        DashboardPartitionsResponse[] views = new DashboardPartitionsResponse[3];
        long deadline = Environment.TickCount64 + 30_000;

        // Leaders and the first follower reports arrive in their own time.
        while (true)
        {
            for (int i = 0; i < 3; i++)
                views[i] = Payload<DashboardPartitionsResponse>(
                    await DashboardOf(i, new HttpTransactionCoordinator(executors[i])).GetPartitions());

            bool settled = views[0].Partitions == 4
                && views.All(v => v.Partitions == views[0].Partitions)
                && views.Sum(v => v.Led) == views[0].Partitions
                && views.All(v => v.Rows.All(r => !r.LeaderIsLocal || r.MaxFollowerLag is not null));

            if (settled)
                break;

            if (Environment.TickCount64 >= deadline)
                Assert.Fail("not settled: " + string.Join("; ", views.Select(v =>
                    $"{v.Node} leads {v.Led} of {v.Partitions}, no lag yet on [{string.Join(",", v.Rows.Where(r => r.LeaderIsLocal && r.MaxFollowerLag is null).Select(r => r.Id))}]")));

            await Task.Delay(100);
        }

        for (int i = 0; i < 3; i++)
        {
            Assert.IsTrue(views[i].ClusterMode);
            Assert.AreEqual(nodes[i].Raft.GetLocalEndpoint(), views[i].Node);
            CollectionAssert.AreEquivalent(new long[] { 0, 1, 2, 3 }, views[i].Rows.Select(r => r.Id));

            foreach (DashboardPartitionRow row in views[i].Rows)
            {
                string where = $"{views[i].Node}, partition {row.Id}";
                Assert.AreEqual(row.LeaderIsLocal, row.MaxFollowerLag is not null, where);
                Assert.AreEqual(row.LeaderIsLocal, row.StalledFollowers is not null, where);
            }
        }
    }

    /// <summary>
    /// Cluster scope on node 2 lists a transaction node 1 holds, labelled with node 1, and the kill sent
    /// from node 2's dashboard ends it on node 1. Node scope on node 2 does not list it.
    /// </summary>
    [Test]
    public async Task Dashboard_ClusterScopeListsAPeersTransaction_AndKillsIt()
    {
        (HttpTransactionCoordinator coordinator, KvTransaction tx) = await BeginOnNode1Async();
        HttpTransactionCoordinator node2Coordinator = new(executors[1]);
        string node1 = nodes[0].Raft.GetLocalEndpoint();

        DashboardActivityResponse local = Payload<DashboardActivityResponse>(await DashboardOf(1, node2Coordinator).GetActivity("node"));
        Assert.That(local.Transactions.Rows, Is.Empty, "node 2 holds no transaction");

        DashboardActivityResponse cluster = Payload<DashboardActivityResponse>(await DashboardOf(1, node2Coordinator).GetActivity("cluster"));
        Assert.That(cluster.Scope, Is.EqualTo("cluster"));
        DashboardTransactionRow remote = cluster.Transactions.Rows.Single();
        Assert.That(remote.Node, Is.EqualTo(node1));
        Assert.That(remote.State, Is.EqualTo("idle"));
        Assert.That(remote.Error, Is.Null);

        Microsoft.AspNetCore.Mvc.IActionResult killed =
            await DashboardOf(1, node2Coordinator, new { transactionId = remote.TransactionId }).KillTransaction();
        Assert.That(Payload<DashboardActionResponse>(killed).Outcome, Is.EqualTo("killed"));
        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.RolledBack));
        Assert.That(coordinator.ActiveCount, Is.EqualTo(0));
    }

    /// <summary>
    /// Cluster scope on node 1 lists a connection that node 3 holds, labelled with node 3, and node
    /// scope does not. A peer that does not answer is one error row, and the others are still listed.
    /// </summary>
    [Test]
    public async Task Dashboard_ConnectionsOfEveryNode_AndAStoppedPeerAsOneErrorRow()
    {
        ClientConnection onNode2 = executors[1].QueryActivity.Connections.Open("kestrel-n2", "198.51.100.2");
        ClientConnection onNode3 = executors[2].QueryActivity.Connections.Open("kestrel-n3", "198.51.100.3");
        string node3 = nodes[2].Raft.GetLocalEndpoint();

        async Task<DashboardConnectionsResponse> Read(string scope) => Payload<DashboardConnectionsResponse>(
            await DashboardOf(0, new HttpTransactionCoordinator(executors[0])).GetConnections(scope));

        Assert.That((await Read("node")).Connections.Rows, Is.Empty, "node 1 holds no connection");

        DashboardConnectionsResponse cluster = await Read("cluster");
        Assert.That(cluster.Scope, Is.EqualTo("cluster"));
        Assert.That(cluster.Clients, Is.EqualTo(2));
        DashboardConnectionRow remote = cluster.Connections.Rows.Single(r => r.ConnectionId == onNode3.Id);
        Assert.That(remote.Node, Is.EqualTo(node3));
        Assert.That(remote.ClientAddress, Is.EqualTo("198.51.100.3"));
        Assert.That(cluster.Connections.Rows.Any(r => r.CarriedThisRequest), Is.False);

        members.Unregister(node3);

        DashboardConnectionsResponse withoutNode3 = await Read("cluster");
        Assert.That(withoutNode3.Connections.Rows, Has.Count.EqualTo(2));
        Assert.That(withoutNode3.Connections.Rows[0].Node, Is.EqualTo(node3), "the error row comes first");
        Assert.That(withoutNode3.Connections.Rows[0].Error, Is.Not.Null);
        Assert.That(withoutNode3.Connections.Rows[1].ConnectionId, Is.EqualTo(onNode2.Id));
        Assert.That(withoutNode3.Clients, Is.EqualTo(1), "an error row is not a connection");

        onNode2.Close();
        onNode3.Close();
    }

    /// <summary>
    /// A stopped peer is one error row naming it, in both lists, and the rest of the cluster still
    /// answers. A kill of a transaction on that peer says the owner did not answer.
    /// </summary>
    [Test]
    public async Task Dashboard_ClusterScopeShowsAStoppedPeerAsOneErrorRow()
    {
        (HttpTransactionCoordinator coordinator, KvTransaction tx) = await BeginOnNode1Async();
        HttpTransactionCoordinator node2Coordinator = new(executors[1]);
        string node1 = nodes[0].Raft.GetLocalEndpoint();
        string node3 = nodes[2].Raft.GetLocalEndpoint();

        string id = Payload<DashboardActivityResponse>(await DashboardOf(1, node2Coordinator).GetActivity("cluster"))
            .Transactions.Rows.Single().TransactionId;

        members.Unregister(node3);

        DashboardActivityResponse cluster = Payload<DashboardActivityResponse>(await DashboardOf(1, node2Coordinator).GetActivity("cluster"));

        DashboardTransactionRow transactionError = cluster.Transactions.Rows.Single(r => r.Error is not null);
        Assert.That(transactionError.Node, Is.EqualTo(node3));
        Assert.That(transactionError.TransactionId, Is.Empty);
        Assert.That(cluster.Transactions.Rows.Single(r => r.Error is null).Node, Is.EqualTo(node1), "node 1 still answered");
        Assert.That(cluster.Transactions.Rows[0].Error, Is.Not.Null, "error rows sort first, so the cap never drops them");

        DashboardStatementRow statementError = cluster.Statements.Rows.Single(r => r.Error is not null);
        Assert.That(statementError.Node, Is.EqualTo(node3));

        members.Unregister(node1);
        Microsoft.AspNetCore.Mvc.JsonResult unreachable = (Microsoft.AspNetCore.Mvc.JsonResult)
            await DashboardOf(1, node2Coordinator, new { transactionId = id }).KillTransaction();
        Assert.That(((DashboardFailureResponse)unreachable.Value!).Code, Is.EqualTo(CamusDBErrorCodes.TransactionOwnerUnreachable));

        Assert.That(tx.Status, Is.EqualTo(KvTransactionStatus.Active));
        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    // ─── Index usage and resources of every node ──────────────────────────────

    /// <summary>
    /// A database with one table, twenty rows written on node 1, and two indexes: <c>year_idx</c>, which the
    /// caller reads where it wants to, and <c>color_idx</c>, which no test reads. The database is open on
    /// node 1 only when this returns, whichever node led the schema change.
    /// </summary>
    private async Task<(string Db, string DatabaseId)> CreateRobotsAsync()
    {
        string db = "udb" + Guid.NewGuid().ToString("n")[..8];
        await executors[0].CreateDatabase(new CreateDatabaseTicket(db, ifNotExists: false));
        DatabaseDescriptor database = await executors[0].OpenDatabase(db);

        foreach (string ddl in new[]
        {
            "CREATE TABLE robots (id INT64 PRIMARY KEY, year INT64, color INT64)",
            "CREATE INDEX year_idx ON robots (year)",
            "CREATE INDEX color_idx ON robots (color)",
        })
        {
            KvTransaction schema = await database.Transactions.BeginAsync();
            await executors[0].ExecuteDDLSQL(new ExecuteSQLTicket(schema, db, ddl, null));
            await database.Transactions.CommitAsync(schema);
        }

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executors[0].ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "INSERT INTO robots (id, year, color) VALUES " +
            string.Join(", ", Enumerable.Range(1, 20).Select(i => $"({i}, {2000 + i}, {i % 4})")), null));
        await database.Transactions.CommitAsync(tx);

        foreach (CommandExecutor peer in executors.Skip(1))
        {
            if (peer.IsDatabaseResident(database.Id))
                await peer.CloseDatabase(new CloseDatabaseTicket(db));
        }

        return (db, database.Id);
    }

    private static async Task<List<QueryResultRow>> QueryInAsync(CommandExecutor executor, string db, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(db);
        KvTransaction tx = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private const string ReadThroughYearIndex = "SELECT * FROM robots@{FORCE_INDEX=year_idx} WHERE year = 2003";

    private async Task<DashboardIndexUsageResponse> IndexUsageAsync(string db, string scope = "cluster") =>
        Payload<DashboardIndexUsageResponse>(
            await DashboardOf(0, new HttpTransactionCoordinator(executors[0])).GetIndexUsage(db, scope));

    private static DashboardIndexUsageRow Index(DashboardIndexUsageResponse body, string index) =>
        body.Rows.Single(row => row.Index == index);

    /// <summary>
    /// The case cluster scope exists for. Only node 2 reads <c>year_idx</c>, so node 1 alone would call it
    /// unused. The cluster statement and the cluster view of node 1 show node 2's read, and only the index
    /// that no node reads is flagged.
    /// </summary>
    [Test]
    public async Task IndexUsage_AReadOnAnotherNodeClearsTheFlag_AndAnIndexNoNodeReadsKeepsIt()
    {
        (string db, _) = await CreateRobotsAsync();
        Assert.That(await QueryInAsync(executors[1], db, ReadThroughYearIndex), Has.Count.EqualTo(1));

        string[] endpoints = nodes.Select(node => node.Raft.GetLocalEndpoint()).ToArray();

        DashboardIndexUsageResponse local = await IndexUsageAsync(db, "node");
        Assert.That(Index(local, "year_idx").NoReads, Is.True, "node 1 did not see the read");

        List<QueryResultRow> rows = await QueryInAsync(executors[0], db, "SHOW CLUSTER INDEX USAGE FROM robots");
        Assert.That(rows, Has.Count.EqualTo(9), "three indexes on three nodes");
        Assert.That(rows.All(row => row.Row["error"].Type == ColumnType.Null && row.Row["counting"].BoolValue), Is.True);
        Assert.That(
            rows.Where(row => row.Row["index"].StrValue == "year_idx").ToDictionary(row => row.Row["node"].StrValue!, row => row.Row["reads"].LongValue),
            Is.EquivalentTo(new Dictionary<string, long> { [endpoints[0]] = 0, [endpoints[1]] = 1, [endpoints[2]] = 0 }));

        DashboardIndexUsageResponse cluster = await IndexUsageAsync(db);
        Assert.That(nodes[0].Raft.GetMembership().Members.Select(member => member.Endpoint), Is.EquivalentTo(endpoints), "the roster the flags depend on");
        Assert.That(cluster.Nodes.Select(node => node.Node), Is.EquivalentTo(endpoints));
        Assert.That(cluster.Nodes.All(node => node is { Counting: true, Error: null }), Is.True);

        DashboardIndexUsageRow year = Index(cluster, "year_idx");
        Assert.That((year.Reads, year.Writes, year.NoReads), Is.EqualTo((1L, 20L, false)));
        Assert.That(year.Nodes!.Single(node => node.Reads == 1).Node, Is.EqualTo(endpoints[1]));
        Assert.That(year.LastReadAt, Is.EqualTo(year.Nodes!.Single(node => node.Reads == 1).LastReadAt));

        DashboardIndexUsageRow color = Index(cluster, "color_idx");
        Assert.That((color.Reads, color.Writes, color.NoReads), Is.EqualTo((0L, 20L, true)));
        Assert.That(cluster.WithoutReads, Is.EqualTo(1));
        Assert.That(cluster.Rows[0].Index, Is.EqualTo("color_idx"), "the flagged index comes first");
        Assert.That(Index(cluster, "~pk").NoReads, Is.False);
    }

    /// <summary>
    /// Node 1 saw the indexes when they were created, and node 3 never opened the table, so node 3 counts
    /// from its start. The row says the later time.
    /// </summary>
    [Test]
    public async Task IndexUsage_CountingSinceIsTheLatestOverTheNodes()
    {
        (string db, _) = await CreateRobotsAsync();

        DashboardIndexUsageRow color = Index(await IndexUsageAsync(db), "color_idx");
        string[] since = color.Nodes!.Select(node => node.TrackedSince).Order(StringComparer.Ordinal).ToArray();

        Assert.That(since[0], Is.Not.EqualTo(since[^1]));
        Assert.That(color.TrackedSince, Is.EqualTo(since[^1]));
    }

    /// <summary>
    /// The unreachable node can be the one that reads the index, so nothing is flagged without it. Its
    /// error row comes first, and the counts of the others are still there.
    /// </summary>
    [Test]
    public async Task IndexUsage_NothingIsFlaggedWhileANodeIsUnreachable()
    {
        (string db, _) = await CreateRobotsAsync();
        Assert.That(Index(await IndexUsageAsync(db), "color_idx").NoReads, Is.True);

        string node3 = nodes[2].Raft.GetLocalEndpoint();
        members.Unregister(node3);

        List<QueryResultRow> rows = await QueryInAsync(executors[0], db, "SHOW CLUSTER INDEX USAGE");
        Assert.That(rows, Has.Count.EqualTo(7), "one error row, and three indexes on two nodes");
        Assert.That(rows[0].Row["node"].StrValue, Is.EqualTo(node3));
        Assert.That(rows[0].Row["error"].StrValue, Is.Not.Empty);
        Assert.That(rows[0].Row.Where(column => column.Key is not ("node" or "error")).All(column => column.Value.Type == ColumnType.Null), Is.True,
            "a node that did not answer has no counts, not zeros");
        Assert.That(rows.Skip(1).All(row => row.Row["error"].Type == ColumnType.Null), Is.True);

        DashboardIndexUsageResponse body = await IndexUsageAsync(db);
        DashboardIndexUsageNode missing = body.Nodes.Single(node => node.Error is not null);
        Assert.That((missing.Node, missing.Counting), Is.EqualTo((node3, (bool?)null)));
        Assert.That(body.CountingEnabled, Is.True, "the nodes that answered count");
        Assert.That(body.WithoutReads, Is.EqualTo(0));

        DashboardIndexUsageRow color = Index(body, "color_idx");
        Assert.That((color.Reads, color.Writes, color.NoReads), Is.EqualTo((0L, 20L, false)));
        Assert.That(color.Nodes, Has.Count.EqualTo(2));
    }

    /// <summary>The setting is node-scoped. A node with it off cannot say that it does not read an index.</summary>
    [Test]
    public async Task IndexUsage_NothingIsFlaggedWhileANodeDoesNotCount()
    {
        (string db, _) = await CreateRobotsAsync();

        executors[2].ApplyOptions(CamusDBOptions.Default with { IndexUsageEnabled = false });
        await QueryInAsync(executors[2], db, ReadThroughYearIndex);

        DashboardIndexUsageResponse body = await IndexUsageAsync(db);

        Assert.That(body.CountingEnabled, Is.False);
        Assert.That(body.Nodes.Single(node => node.Counting == false).Node, Is.EqualTo(nodes[2].Raft.GetLocalEndpoint()));
        Assert.That(body.WithoutReads, Is.EqualTo(0));
        Assert.That(Index(body, "year_idx").Reads, Is.EqualTo(0), "node 3 did not count its read");
        Assert.That(Index(body, "year_idx").NoReads, Is.False);
    }

    /// <summary>Inspecting index use on one node must not load the database on the others.</summary>
    [Test]
    public async Task IndexUsage_DoesNotOpenTheDatabaseOnThePeers()
    {
        (string db, string databaseId) = await CreateRobotsAsync();
        Assert.That(executors.Skip(1).Any(peer => peer.IsDatabaseResident(databaseId)), Is.False, "not open before");

        Assert.That((await IndexUsageAsync(db)).Nodes, Has.Count.EqualTo(3));

        Assert.That(executors[0].IsDatabaseResident(databaseId), Is.True);
        Assert.That(executors.Skip(1).Any(peer => peer.IsDatabaseResident(databaseId)), Is.False, "not open after");
    }

    /// <summary>
    /// Every member answers with its own values, under the endpoint it has in the roster. A member that
    /// does not answer keeps its entry and has no values.
    /// </summary>
    [Test]
    public async Task NodeStats_OfEveryMember_AndAnUnreachableOneWithoutValues()
    {
        for (int i = 0; i < 3; i++)
        {
            NodeResourceSampler sampler = new(NodeStoragePaths.From(CamusDBOptions.Default, nodes[i].Options), NullLogger.Instance);
            sampler.Sample();
            _ = new NodeStatsCollector(executors[i], nodes[i], sampler, $"version-{i + 1}");
        }

        string[] endpoints = nodes.Select(node => node.Raft.GetLocalEndpoint()).ToArray();
        DashboardController dashboard = DashboardOf(0, new HttpTransactionCoordinator(executors[0]));

        DashboardClusterNodeStatsResponse all = Payload<DashboardClusterNodeStatsResponse>(await dashboard.GetNodeStats("cluster"));
        Assert.That(all.Node, Is.EqualTo(endpoints[0]));
        Assert.That(all.Members[0].Endpoint, Is.EqualTo(endpoints[0]), "this node comes first");
        Assert.That(all.Members.Select(member => member.Endpoint), Is.EquivalentTo(endpoints));

        foreach (DashboardMemberStats member in all.Members)
        {
            Assert.That(member.Error, Is.Null);
            Assert.That(member.Stats!.Node.Endpoint, Is.EqualTo(member.Endpoint), "each member answers for itself");
            Assert.That(member.Stats.Memory.ProcessWorkingSetBytes, Is.GreaterThan(0));
        }
        Assert.That(all.Members.Single(member => member.Endpoint == endpoints[2]).Stats!.Node.Version, Is.EqualTo("version-3"));

        members.Unregister(endpoints[2]);

        DashboardClusterNodeStatsResponse partial = Payload<DashboardClusterNodeStatsResponse>(await dashboard.GetNodeStats("cluster"));
        DashboardMemberStats gone = partial.Members.Single(member => member.Endpoint == endpoints[2]);
        Assert.That(gone.Stats, Is.Null);
        Assert.That(gone.Error, Is.Not.Empty);
        Assert.That(partial.Members.Count(member => member.Stats is not null), Is.EqualTo(2));
    }

    /// <summary>
    /// Both cluster reads of the dashboard take a slot of the node's fan-out limit. Past it they answer
    /// <c>CADB0558</c>, which the page shows as a list that is not refreshed, and node scope still answers.
    /// </summary>
    [Test]
    public async Task Dashboard_ClusterReadsPastTheFanOutLimitAreRefused()
    {
        (string db, _) = await CreateRobotsAsync();
        executors[0].ApplyOptions(CamusDBOptions.Default with { ClusterActivityMaxConcurrentFanOuts = 1, ClusterActivityPeerTimeoutMs = 60_000 });
        DashboardController dashboard = DashboardOf(0, new HttpTransactionCoordinator(executors[0]));

        // Node 2 holds its answer, so the first read keeps the only slot.
        using ManualResetEventSlim entered = new();
        using ManualResetEventSlim release = new();
        executors[1].QueryActivityService.AttachNodeStats(() =>
        {
            entered.Set();
            release.Wait(TimeSpan.FromSeconds(30));
            throw new InvalidOperationException("released");
        });

        Task<List<NodeAnswer<NodeStats>>> first = Task.Run(() => executors[0].QueryActivityService.GatherNodeStatsAsync(CancellationToken.None));
        try
        {
            Assert.That(entered.Wait(TimeSpan.FromSeconds(30)), Is.True);

            foreach (Microsoft.AspNetCore.Mvc.IActionResult result in new[] { await dashboard.GetIndexUsage(db, "cluster"), await dashboard.GetNodeStats("cluster") })
            {
                Microsoft.AspNetCore.Mvc.JsonResult refused = (Microsoft.AspNetCore.Mvc.JsonResult)result;
                Assert.That(refused.StatusCode, Is.EqualTo(503));
                Assert.That(((DashboardFailureResponse)refused.Value!).Code, Is.EqualTo(CamusDBErrorCodes.ConcurrencyLimitExceeded));
            }

            Assert.That((await IndexUsageAsync(db, "node")).Rows, Has.Count.EqualTo(3));
        }
        finally
        {
            release.Set();
            await first;
        }

        Assert.That((await IndexUsageAsync(db)).Nodes, Has.Count.EqualTo(3), "the slot is free again");
    }
}
