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
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// The commit time rule of the publish gate on a three-node in-process cluster, where the node that
/// reads, the node that writes and the leader of the partition can have different clocks. The rule needs
/// two properties of the store, and both are checked here with a clock that is ahead of the others.
/// </summary>
[TestFixture]
// Serial: boots a multi-node in-process cluster. Concurrent clusters contend for ports and skew
// each other's Raft election timing.
[NonParallelizable]
public sealed class TestQueryResultCacheCluster
{
    private const int ClockLeadMs = 150;

    private const string AllOrders = "SELECT id, amount FROM orders";

    private static readonly ILoggerFactory LoggerFactory = Microsoft.Extensions.Logging.LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning));

    private static readonly ILogger<ICamusDB> Logger = LoggerFactory.CreateLogger<ICamusDB>();

    private static int nextPortBase = 9900;

    private EmbeddedKahuna[] nodes = [];

    private DatabaseRegistry registry = null!;

    private readonly List<Member> members = [];

    private string dbname = "";

    /// <summary>One node with an engine and a result cache of its own.</summary>
    private sealed record Member(EmbeddedKahuna Node, CommandExecutor Executor, DatabaseDescriptor Database);

    [OneTimeSetUp]
    public async Task StartCluster()
    {
        InMemoryCommunication raft = new();
        MemoryInterNodeCommmunication interNode = new();

        int portBase = Interlocked.Add(ref nextPortBase, 10);

        nodes = Enumerable.Range(1, 3).Select(id => new EmbeddedKahuna(
            new EmbeddedKahunaOptions
            {
                ReadIOThreads = 1,
                WriteIOThreads = 1,
                NodeName = $"node{id}",
                NodeId = id,
                Host = "localhost",
                Port = portBase + id,
                Storage = "memory",
                WalStorage = "memory",
                InitialPartitions = 3
            }.WithTestNodeDefaults(),
            interNode,
            raft,
            new StaticDiscovery(Enumerable.Range(1, 3).Where(peer => peer != id).Select(peer => new RaftNode($"localhost:{portBase + peer}")).ToList())
        )).ToArray();

        raft.SetNodes(nodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Raft));
        interNode.SetNodes(nodes.ToDictionary(node => node.Raft.GetLocalEndpoint(), node => node.Kahuna));

        foreach (EmbeddedKahuna node in nodes)
            await node.Raft.UpdateNodes();

        await Task.WhenAll(nodes.Select(node => node.StartAsync(CancellationToken.None))).WaitAsync(TimeSpan.FromSeconds(10));

        CamusDBOptions options = CamusDBOptions.Default;
        registry = await DatabaseRegistry.OpenAsync(nodes[0], options);

        CommandExecutor[] executors = nodes.Select(node => new CommandExecutor(
            new CommandValidator(options), new CatalogsManager(Logger), Logger, options,
            sharedNode: node, registry: registry, isClusterMode: true,
            cache: new QueryResultCache(options, sweepIntervalMs: -1))).ToArray();

        dbname = NextDatabaseName();
        await executors[0].CreateDatabase(new CreateDatabaseTicket(dbname, ifNotExists: false)).WaitAsync(TimeSpan.FromSeconds(15));

        for (int i = 0; i < nodes.Length; i++)
            members.Add(new(nodes[i], executors[i], await executors[i].OpenDatabase(dbname).WaitAsync(TimeSpan.FromSeconds(10))));

        Member leader = await WaitForSchemaLeaderAsync();
        KvTransaction ddl = await leader.Database.Transactions.BeginAsync();
        await leader.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, dbname,
            "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)", null)).WaitAsync(TimeSpan.FromSeconds(20));
        await leader.Database.Transactions.CommitAsync(ddl);
    }

    private async Task<Member> WaitForSchemaLeaderAsync()
    {
        DateTime deadline = DateTime.UtcNow.AddSeconds(10);

        while (DateTime.UtcNow < deadline)
        {
            foreach (Member member in members)
            {
                if (await member.Node.AmISchemaLeaderAsync(member.Database.Id, CancellationToken.None))
                    return member;
            }

            await Task.Delay(25);
        }

        throw new AssertionException("No schema leader found");
    }

    [OneTimeTearDown]
    public async Task StopCluster()
    {
        foreach (Member member in members)
        {
            try
            {
                await member.Executor.CloseDatabase(new CloseDatabaseTicket(dbname)).WaitAsync(TimeSpan.FromSeconds(5));
                await member.Executor.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (Exception ex) { TestContext.Progress.WriteLine($"cleanup skipped: {ex.GetType().Name}"); }
        }

        if (registry is not null)
            await registry.DisposeAsync();

        foreach (EmbeddedKahuna node in nodes)
        {
            try { await node.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(5)); }
            catch (TimeoutException) { TestContext.Progress.WriteLine($"dispose timed out for {node.Raft.GetLocalNodeName()}"); }
        }

        string dataPath = Path.Combine(CamusDBConfig.DataDirectory, dbname);
        if (dbname.Length > 0 && Directory.Exists(dataPath))
            Directory.Delete(dataPath, recursive: true);
    }

    [SetUp]
    public async Task ResetRows()
    {
        await WriteAsync(members[0], "DELETE FROM orders WHERE amount >= 0");
        await WriteAsync(members[0], "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2), ('c', 3)");
    }

    [Test]
    public async Task ASnapshotAtACommitOfAnotherNode_ShowsTheCommit([Values(0, 1, 2)] int writer)
    {
        Member reader = members[(writer + 1) % 3];

        for (int value = 100; value < 110; value++)
        {
            HLCTimestamp commit = await WriteAsync(members[writer], $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            (string rows, _) = await SelectAsync(reader, "SELECT amount FROM orders WHERE id = 'a'", KvTransaction.CreateSnapshotReadOnly(commit));

            Assert.That(rows, Is.EqualTo(value.ToString()));
        }
    }

    [Test]
    public async Task AWriteAfterAReadOfANodeWithAFastClock_CommitsAboveTheSnapshot([Values(0, 1, 2)] int reader)
    {
        Member writer = members[(reader + 1) % 3];

        for (int i = 0; i < 5; i++)
        {
            HLCTimestamp snapshot = SnapshotAheadOfTheClock(members[reader]);
            await SelectAsync(members[reader], AllOrders, KvTransaction.CreateSnapshotReadOnly(snapshot));
            Assert.That(await WriteAsync(writer, $"UPDATE orders SET amount = {200 + i} WHERE id = 'b'"), Is.GreaterThan(snapshot), "update of a row that was read");

            snapshot = SnapshotAheadOfTheClock(members[reader]);
            await SelectAsync(members[reader], AllOrders, KvTransaction.CreateSnapshotReadOnly(snapshot));
            Assert.That(await WriteAsync(writer, $"INSERT INTO orders (id, amount) VALUES ('n{i}', 9)"), Is.GreaterThan(snapshot), "insert into a range that was read");
        }
    }

    /// <summary>
    /// A reader on each node beside a writer on one of them. One reader moves the clock of its node ahead
    /// before each read, so its snapshots are above the clock of the node that fixes the commit time.
    /// </summary>
    [Test]
    public async Task ReadsOfEveryNodeBesideCommits_ShowTheLatestCommitAtTheirSnapshot([Values(0, 1, 2)] int writer)
    {
        SnapshotHistory history = new();
        history.Commits.Add((await WriteAsync(members[writer], "UPDATE orders SET amount = 0 WHERE id = 'a'"), 0));
        Member fast = members[(writer + 1) % 3];
        using CancellationTokenSource done = new();

        Task[] readers = members.Select(member => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                KvTransaction tx = member == fast
                    ? KvTransaction.CreateSnapshotReadOnly(SnapshotAheadOfTheClock(member))
                    : member.Database.Transactions.BeginReadOnly();

                (string rows, _) = await SelectAsync(member, "SELECT amount FROM orders WHERE id = 'a'", tx);
                history.AddRead(tx.ReadTimestamp, long.Parse(rows));
            }
        })).ToArray();

        for (int value = 1; value <= 100; value++)
            history.Commits.Add((await WriteAsync(members[writer], $"UPDATE orders SET amount = {value} WHERE id = 'a'"), value));

        done.Cancel();
        await Task.WhenAll(readers);

        history.AssertEveryReadShowsTheLatestCommit();
    }

    /// <summary>The other two nodes have the fast clock here, so the commit time is above the clock of the node that caches.</summary>
    [Test]
    public async Task ACommitAboveTheSnapshotOfTheSameNode_IsNotHiddenByTheEntry([Values(0, 1, 2)] int node)
    {
        Member member = members[node];
        const string hinted = "SELECT id, amount FROM orders {cache=orders_of_a} WHERE id = 'a'";

        for (int value = 300; value < 305; value++)
        {
            foreach (Member other in members.Where(other => other != member))
                SnapshotAheadOfTheClock(other);

            // A snapshot that the statement cannot move.
            KvTransaction early = KvTransaction.CreateSnapshotReadOnly(member.Database.Transactions.BeginReadOnly().ReadTimestamp);
            HLCTimestamp commit = await WriteAsync(member, $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            Assert.That(commit, Is.GreaterThan(early.ReadTimestamp));

            (_, QueryCacheStatus status) = await SelectAsync(member, hinted, early);
            Assert.That(status, Is.EqualTo(QueryCacheStatus.EvictedBeforePublish));

            (string rows, status) = await SelectAsync(member, hinted, member.Database.Transactions.BeginReadOnly());
            Assert.That((rows, status), Is.EqualTo(($"a/{value}", QueryCacheStatus.Miss)));

            (rows, status) = await SelectAsync(member, hinted, member.Database.Transactions.BeginReadOnly());
            Assert.That((rows, status), Is.EqualTo(($"a/{value}", QueryCacheStatus.Hit)));
        }
    }

    /// <summary>
    /// Moves the clock of the node ahead of the wall clock, as the clock of a fast machine is, and returns
    /// a snapshot from it. The other nodes learn of it only through the messages they exchange.
    /// </summary>
    private static HLCTimestamp SnapshotAheadOfTheClock(Member member)
    {
        HybridLogicalClock clock = member.Node.Raft.HybridLogicalClock;
        int id = member.Node.Raft.GetLocalNodeId();
        long ahead = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + ClockLeadMs;

        return clock.ReceiveEvent(id, new HLCTimestamp(id, ahead, 0));
    }

    private async Task<HLCTimestamp> WriteAsync(Member member, string sql)
    {
        KvTransaction tx = await member.Database.Transactions.BeginAsync();
        await member.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null)).WaitAsync(TimeSpan.FromSeconds(20));
        await member.Database.Transactions.CommitAsync(tx);
        return tx.CommitTimestamp;
    }

    private async Task<(string Rows, QueryCacheStatus Status)> SelectAsync(Member member, string sql, KvTransaction tx)
    {
        CacheMetadataHolder meta = new();

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await member.Executor
            .ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null), meta)
            .WaitAsync(TimeSpan.FromSeconds(20));

        List<string> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(string.Join("/", new[] { "id", "amount" }.Where(row.Row.ContainsKey)
                .Select(name => row.Row[name].StrValue ?? row.Row[name].LongValue.ToString())));

        return (string.Join(",", rows), meta.Status);
    }

    // A name whose schema log partition is not one of the reserved partitions.
    private string NextDatabaseName()
    {
        for (int i = 0; i < 100; i++)
        {
            string name = $"db_{Guid.NewGuid():N}";
            try
            {
                _ = nodes[0].SchemaLogPartition(name);
                return name;
            }
            catch (CamusDBException)
            {
            }
        }

        throw new AssertionException("Could not generate a database name whose schema log partition is not reserved");
    }
}
