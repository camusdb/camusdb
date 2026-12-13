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
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Server.Communication.Internode;
using Kommander;
using Kommander.Communication.Memory;
using Kommander.Discovery;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusConfig = CamusDB.Core.CamusDBConfig;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The semi and anti joins of <c>IN</c>, <c>NOT IN</c>, <c>EXISTS</c> and <c>NOT EXISTS</c> on a
/// three-node in-process cluster. The tables are created on the schema leader, filled from another node
/// and read from the third, so the inner table is read through partitions that other nodes lead and
/// through a schema that reached the reading node by the replicated log. Each query is compared with the
/// general path on the same node (the predicate evaluated for each row inside a <c>CASE</c>), and runs as
/// a hash join (inner table <c>s</c>, no index) and as a forced index lookup (inner table <c>sx</c>).
/// </summary>
[TestFixture]
// Serial: boots a multi-node in-process cluster. Concurrent clusters contend for ports and skew
// each other's Raft election timing.
[NonParallelizable]
public sealed class TestSemiJoinCluster
{
    private static readonly ILoggerFactory LoggerFactory = Microsoft.Extensions.Logging.LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning));

    private static readonly ILogger<ICamusDB> Logger = LoggerFactory.CreateLogger<ICamusDB>();

    private static int nextPortBase = 9600;

    /// <summary>The predicates over the outer alias <c>o</c>, with the node each must plan as.</summary>
    private static readonly (string Predicate, string Node)[] Predicates =
    [
        ("o.k IN (SELECT s.k FROM s)", "hash-semi-join"),
        ("o.k NOT IN (SELECT s.k FROM s)", "hash-null-aware-anti-join"),
        ("o.k NOT IN (SELECT s.k FROM s WHERE s.f = 0)", "hash-null-aware-anti-join"),
        ("EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f = 1)", "hash-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)", "hash-anti-join"),
        ("NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f < o.g)", "hash-anti-join"),
        ("o.k IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k})", "index-semi-join"),
        ("o.k NOT IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k} WHERE sx.f = 0)", "index-null-aware-anti-join"),
        ("EXISTS (SELECT 1 FROM sx@{FORCE_INDEX=sx_k} WHERE sx.k = o.k AND sx.f = 1)", "index-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM sx@{FORCE_INDEX=sx_k} WHERE sx.k = o.k)", "index-anti-join"),
    ];

    [Test]
    public async Task EveryKind_OnAThreeNodeCluster_AgreesWithTheGeneralPath()
    {
        await using ClusterHarness cluster = await ClusterHarness.StartAsync();
        string db = cluster.NextSchemaLogDatabaseName();

        CommandExecutor creatorExecutor = cluster.CreateExecutor(cluster.Nodes[0]);
        DatabaseDescriptor created = await creatorExecutor
            .CreateDatabase(new CreateDatabaseTicket(db, ifNotExists: false))
            .WaitAsync(TimeSpan.FromSeconds(15));

        EmbeddedKahuna leader = await cluster.WaitForSchemaLeaderNode(created.Id);
        EmbeddedKahuna writer = cluster.Nodes.First(node => node != leader);
        EmbeddedKahuna reader = cluster.Nodes.First(node => node != leader && node != writer);

        CommandExecutor leaderExecutor = cluster.CreateExecutor(leader);
        CommandExecutor writerExecutor = cluster.CreateExecutor(writer);
        CommandExecutor readerExecutor = cluster.CreateExecutor(reader);

        try
        {
            DatabaseDescriptor leaderDb = await leaderExecutor.OpenDatabase(db).WaitAsync(TimeSpan.FromSeconds(10));
            await DdlAsync(leaderExecutor, leaderDb, db, "CREATE TABLE o (id int64 PRIMARY KEY, k int64, g int64)");
            await DdlAsync(leaderExecutor, leaderDb, db, "CREATE TABLE s (id int64 PRIMARY KEY, k int64, f int64)");
            await DdlAsync(leaderExecutor, leaderDb, db, "CREATE TABLE sx (id int64 PRIMARY KEY, k int64, f int64)");
            await DdlAsync(leaderExecutor, leaderDb, db, "CREATE INDEX sx_k ON sx (k)");

            DatabaseDescriptor writerDb = await writerExecutor.OpenDatabase(db).WaitAsync(TimeSpan.FromSeconds(10));

            // Outer keys 0..39 with a NULL every 7th row; inner keys at every third value, with
            // f alternating, and one NULL key. s has no index on k, sx has one.
            await WriteAsync(writerExecutor, writerDb, db, "INSERT INTO o (id, k, g) VALUES " + string.Join(", ",
                Enumerable.Range(0, 40).Select(i => $"({i}, {(i % 7 == 6 ? "NULL" : i.ToString())}, {i % 3})")));
            string innerRows = string.Join(", ", Enumerable.Range(0, 15).Select(i => $"({i}, {i * 3}, {i % 2})")) + ", (100, NULL, 1)";
            await WriteAsync(writerExecutor, writerDb, db, "INSERT INTO s (id, k, f) VALUES " + innerRows);
            await WriteAsync(writerExecutor, writerDb, db, "INSERT INTO sx (id, k, f) VALUES " + innerRows);

            DatabaseDescriptor readerDb = await readerExecutor.OpenDatabase(db).WaitAsync(TimeSpan.FromSeconds(10));

            foreach ((string predicate, string node) in Predicates)
            {
                string optimized = $"SELECT o.id FROM o WHERE {predicate}";
                string reference = $"SELECT o.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS flag FROM o";

                string plan = string.Join("\n", (await QueryAsync(readerExecutor, readerDb, db, "EXPLAIN " + optimized))
                    .Select(row => string.Join(" ", row.Row.Values.Select(v => v.StrValue ?? ""))));
                Assert.That(plan, Does.Contain(node), optimized);

                List<long> actual = (await QueryAsync(readerExecutor, readerDb, db, optimized))
                    .Select(row => row.Row["id"].LongValue).OrderBy(id => id).ToList();

                List<long> expected = (await QueryAsync(readerExecutor, readerDb, db, reference))
                    .Where(row => row.Row["flag"].LongValue == 1)
                    .Select(row => row.Row["id"].LongValue).OrderBy(id => id).ToList();

                Assert.That(actual, Is.EqualTo(expected), optimized);
            }

            // NOT IN over an inner side with a NULL key is empty: the predicate is never TRUE.
            Assert.That(await QueryAsync(readerExecutor, readerDb, db, "SELECT o.id FROM o WHERE o.k NOT IN (SELECT s.k FROM s)"), Is.Empty);
        }
        finally
        {
            await CleanupDatabaseAsync(db, [leaderExecutor, writerExecutor, readerExecutor, creatorExecutor]);
        }
    }

    private static async Task DdlAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, sql, null)).WaitAsync(TimeSpan.FromSeconds(20));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task WriteAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null)).WaitAsync(TimeSpan.FromSeconds(20));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> QueryAsync(CommandExecutor executor, DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor
            .ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null))
            .WaitAsync(TimeSpan.FromSeconds(20));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private static async Task CleanupDatabaseAsync(string db, IEnumerable<CommandExecutor> executors)
    {
        foreach (CommandExecutor executor in executors)
        {
            try
            {
                await executor.CloseDatabase(new CloseDatabaseTicket(db)).WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (Exception ex)
            {
                TestContext.Progress.WriteLine($"cleanup skipped: {ex.GetType().Name}");
            }
        }

        try
        {
            string dataPath = Path.Combine(CamusConfig.DataDirectory, db);
            if (Directory.Exists(dataPath))
                Directory.Delete(dataPath, recursive: true);
        }
        catch
        {
            // Best-effort test cleanup.
        }
    }

    /// <summary>Three in-memory nodes over in-memory Raft and inter-node transports, sharing one database registry.</summary>
    private sealed class ClusterHarness : IAsyncDisposable
    {
        private ClusterHarness(EmbeddedKahuna[] nodes, DatabaseRegistry sharedRegistry, CamusDBOptions options)
        {
            Nodes = nodes;
            SharedRegistry = sharedRegistry;
            Options = options;
        }

        public EmbeddedKahuna[] Nodes { get; }

        public DatabaseRegistry SharedRegistry { get; }

        public CamusDBOptions Options { get; }

        public static async Task<ClusterHarness> StartAsync()
        {
            CamusDBOptions options = CamusDBOptions.Default;

            InMemoryCommunication raftCommunication = new();
            MemoryInterNodeCommmunication interNode = new();

            int portBase = Interlocked.Add(ref nextPortBase, 10);
            int port1 = portBase + 1;
            int port2 = portBase + 2;
            int port3 = portBase + 3;

            EmbeddedKahuna node1 = CreateNode("node1", 1, port1, [new($"localhost:{port2}"), new($"localhost:{port3}")], raftCommunication, interNode);
            EmbeddedKahuna node2 = CreateNode("node2", 2, port2, [new($"localhost:{port1}"), new($"localhost:{port3}")], raftCommunication, interNode);
            EmbeddedKahuna node3 = CreateNode("node3", 3, port3, [new($"localhost:{port1}"), new($"localhost:{port2}")], raftCommunication, interNode);
            EmbeddedKahuna[] nodes = [node1, node2, node3];

            raftCommunication.SetNodes(nodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Raft));
            interNode.SetNodes(nodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Kahuna));

            foreach (EmbeddedKahuna node in nodes)
                await node.Raft.UpdateNodes().ConfigureAwait(false);

            await Task.WhenAll(nodes.Select(node => node.StartAsync(CancellationToken.None)))
                .WaitAsync(TimeSpan.FromSeconds(10))
                .ConfigureAwait(false);

            DatabaseRegistry sharedRegistry = await DatabaseRegistry.OpenAsync(nodes[0], options).ConfigureAwait(false);

            return new(nodes, sharedRegistry, options);
        }

        public CommandExecutor CreateExecutor(EmbeddedKahuna node)
        {
            CommandValidator validator = new(Options);
            CatalogsManager catalogs = new(Logger);
            return new(validator, catalogs, Logger, Options,
                sharedNode: node,
                registry: SharedRegistry,
                isClusterMode: true);
        }

        /// <summary>A database name whose schema log partition is not one of the reserved partitions.</summary>
        public string NextSchemaLogDatabaseName()
        {
            for (int i = 0; i < 100; i++)
            {
                string db = $"db_{Guid.NewGuid():N}";
                try
                {
                    _ = Nodes[0].SchemaLogPartition(db);
                    return db;
                }
                catch (CamusDBException)
                {
                }
            }

            throw new AssertionException("Could not generate a database name whose schema log partition is not reserved");
        }

        public async Task<EmbeddedKahuna> WaitForSchemaLeaderNode(string db)
        {
            int partitionId = Nodes[0].SchemaLogPartition(db);
            await Nodes[0].Raft.WaitForLeader(partitionId, CancellationToken.None).ConfigureAwait(false);

            DateTime deadline = DateTime.UtcNow.AddSeconds(5);

            while (DateTime.UtcNow < deadline)
            {
                foreach (EmbeddedKahuna node in Nodes)
                {
                    if (await node.AmISchemaLeaderAsync(db, CancellationToken.None).ConfigureAwait(false))
                        return node;
                }

                await Task.Delay(25).ConfigureAwait(false);
            }

            throw new AssertionException($"No schema leader found for partition {partitionId}");
        }

        public async ValueTask DisposeAsync()
        {
            try { await SharedRegistry.DisposeAsync().ConfigureAwait(false); } catch { }

            foreach (EmbeddedKahuna node in Nodes)
            {
                try
                {
                    await node.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                    TestContext.Progress.WriteLine($"dispose timed out for {node.Raft.GetLocalNodeName()}");
                }
            }
        }

        private static EmbeddedKahuna CreateNode(
            string nodeName,
            int nodeId,
            int port,
            List<RaftNode> peers,
            InMemoryCommunication raftCommunication,
            MemoryInterNodeCommmunication interNode)
        {
            return new(
                new EmbeddedKahunaOptions
                {
                    ReadIOThreads = 1,
                    WriteIOThreads = 1,
                    NodeName = nodeName,
                    NodeId = nodeId,
                    Host = "localhost",
                    Port = port,
                    Storage = "memory",
                    WalStorage = "memory",
                    InitialPartitions = 3
                }.WithTestNodeDefaults(),
                interNode,
                raftCommunication,
                new StaticDiscovery(peers)
            );
        }
    }
}
