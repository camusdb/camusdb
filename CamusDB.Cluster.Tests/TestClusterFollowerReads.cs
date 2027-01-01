
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A node that does not lead the partition of a table answers <c>AS OF SYSTEM TIME</c> reads of it from its
/// own copy when <c>follower_reads_enabled</c> is on, and returns the rows of the requested time. With the
/// setting off the leader answers, with the same rows.
///
/// <para>Kahuna counts the reads that a replica serves on a process-wide meter
/// (<c>kahuna.kv.replica_read.served_total</c>), so the fixture is not parallel. Each statement runs alone on
/// one node, and a read that this node forwards goes to the leader, which never counts. An increase during
/// the statement is therefore a read that this node served.</para>
///
/// <para>The nodes take the two settings from <see cref="EmbeddedKahunaOptionsBuilder.BuildCluster"/>, the
/// way a server does, so a break in the mapping fails here.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterFollowerReads
{
    private const int AdmissionLagMs = 5_000;
    private const int Rows = 50;

    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    /// <summary>Counts the reads that replicas of this process served while it is alive.</summary>
    private sealed class ServedProbe : IDisposable
    {
        private readonly MeterListener listener = new();
        private long served;

        public ServedProbe()
        {
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == "Kahuna" && instrument.Name == "kahuna.kv.replica_read.served_total")
                    l.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<long>((_, value, _, _) => System.Threading.Interlocked.Add(ref served, value));
            listener.Start();
        }

        public long Served => System.Threading.Interlocked.Read(ref served);

        public void Dispose() => listener.Dispose();
    }

    /// <summary>One read shape: a statement with the <c>AS OF</c> clause in the place of <c>{0}</c>.</summary>
    private static readonly (string Name, string Sql)[] Shapes =
    [
        ("point read", "SELECT id, amount, region FROM ledger {0} WHERE id = 7"),
        ("full scan", "SELECT id, amount, region FROM ledger {0} ORDER BY id"),
        ("index range", "SELECT id, amount, region FROM ledger {0} WHERE region = 'r3' ORDER BY id"),
        ("aggregate", "SELECT COUNT(*) AS n, SUM(amount) AS total FROM ledger {0}"),
    ];

    [Test]
    public async Task AFollowerServesAPastReadItself_AndReturnsTheRowsOfThatTime()
    {
        await using InProcessSchemaCluster cluster = await StartAsync(followerReads: true);
        string db = await CreateLedgerAsync(cluster);

        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node[] followers) = await LeaderAndFollowersAsync(cluster, db);

        string[] before = await ReadAllShapesAsync(leader, db, asOf: "");
        long past = await MarkThenChangeEveryRowAsync(leader, db);
        string[] after = await ReadAllShapesAsync(leader, db, asOf: "");

        Assert.That(before.Zip(after).All(pair => pair.First != pair.Second), Is.True,
            "every shape must see the change, or a read of the wrong time would pass");

        using ServedProbe probe = new();
        string asOf = $"AS OF SYSTEM TIME {past}";

        foreach (InProcessSchemaCluster.Node follower in followers)
        {
            for (int shape = 0; shape < Shapes.Length; shape++)
                await ReadUntilServedHereAsync(follower, db, shape, asOf, before[shape], probe);

            // A read of the present is the leader's to answer, so it must show the change at once.
            long servedBeforeFresh = probe.Served;
            Assert.That(await ReadAllShapesAsync(follower, db, asOf: ""), Is.EqualTo(after));
            Assert.That(probe.Served, Is.EqualTo(servedBeforeFresh), "a read of the present was served by a follower");
        }

        long servedBeforeLeader = probe.Served;
        Assert.That(await ReadAllShapesAsync(leader, db, asOf), Is.EqualTo(before));
        Assert.That(probe.Served, Is.EqualTo(servedBeforeLeader), "a leader counted its own read as a follower read");
    }

    [Test]
    public async Task ATenSecondOldRead_IsServedByTheFollower()
    {
        await using InProcessSchemaCluster cluster = await StartAsync(followerReads: true);
        string db = await CreateLedgerAsync(cluster);

        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node[] followers) = await LeaderAndFollowersAsync(cluster, db);
        string[] expected = await ReadAllShapesAsync(leader, db, asOf: "");

        // The table must exist with its rows ten seconds ago. Nothing changes after this.
        await Task.Delay(TimeSpan.FromSeconds(11));

        using ServedProbe probe = new();

        foreach (InProcessSchemaCluster.Node follower in followers)
        {
            for (int shape = 0; shape < Shapes.Length; shape++)
                await ReadUntilServedHereAsync(follower, db, shape, "AS OF SYSTEM TIME '-10s'", expected[shape], probe);
        }
    }

    [Test]
    public async Task AReadAtTheFollowerReadTimestamp_IsServedByTheFollower()
    {
        await using InProcessSchemaCluster cluster = await StartAsync(followerReads: true);
        string db = await CreateLedgerAsync(cluster);

        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node[] followers) = await LeaderAndFollowersAsync(cluster, db);
        string[] before = await ReadAllShapesAsync(leader, db, asOf: "");

        // The function reads the admission lag plus two seconds back. The rows must exist at that time.
        await Task.Delay(AdmissionLagMs + 3_000);

        // The reads below end within the age of the function, so none of them may show this change.
        Stopwatch sinceChange = Stopwatch.StartNew();
        await MarkThenChangeEveryRowAsync(leader, db);

        using ServedProbe probe = new();

        foreach (InProcessSchemaCluster.Node follower in followers)
        {
            for (int shape = 0; shape < Shapes.Length; shape++)
                await ReadUntilServedHereAsync(follower, db, shape, "AS OF SYSTEM TIME follower_read_timestamp()", before[shape], probe);
        }

        Assert.That(sinceChange.Elapsed, Is.LessThan(TimeSpan.FromMilliseconds(AdmissionLagMs + 2_000)));
    }

    [Test]
    public async Task WithTheSettingOff_TheLeaderAnswersTheSamePastRead()
    {
        await using InProcessSchemaCluster cluster = await StartAsync(followerReads: false);
        string db = await CreateLedgerAsync(cluster);

        (InProcessSchemaCluster.Node leader, InProcessSchemaCluster.Node[] followers) = await LeaderAndFollowersAsync(cluster, db);

        string[] before = await ReadAllShapesAsync(leader, db, asOf: "");
        long past = await MarkThenChangeEveryRowAsync(leader, db);

        // Old enough for a follower to serve it if the setting were on.
        await Task.Delay(AdmissionLagMs + 3_000);

        using ServedProbe probe = new();

        foreach (InProcessSchemaCluster.Node follower in followers)
            Assert.That(await ReadAllShapesAsync(follower, db, $"AS OF SYSTEM TIME {past}"), Is.EqualTo(before));

        Assert.That(probe.Served, Is.Zero);
    }

    /// <summary>
    /// Repeats one past read on <paramref name="node"/> until the node serves it itself. The closed timestamp
    /// of a partition passes the read time about one admission lag after it, and until then the leader answers.
    /// The rows must be right in both cases, so each answer is checked.
    /// </summary>
    private static async Task ReadUntilServedHereAsync(
        InProcessSchemaCluster.Node node, string db, int shape, string asOf, string expected, ServedProbe probe)
    {
        Stopwatch elapsed = Stopwatch.StartNew();

        while (true)
        {
            long served = probe.Served;

            Assert.That(await ReadShapeAsync(node, db, shape, asOf), Is.EqualTo(expected),
                $"{Shapes[shape].Name} on {node.Kahuna.Raft.GetLocalEndpoint()}");

            if (probe.Served > served)
                return;

            Assert.That(elapsed.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)),
                $"{Shapes[shape].Name}: {node.Kahuna.Raft.GetLocalEndpoint()} never served the read itself");

            await Task.Delay(200);
        }
    }

    private static async Task<string[]> ReadAllShapesAsync(InProcessSchemaCluster.Node node, string db, string asOf)
    {
        string[] results = new string[Shapes.Length];

        for (int shape = 0; shape < Shapes.Length; shape++)
            results[shape] = await ReadShapeAsync(node, db, shape, asOf);

        return results;
    }

    private static async Task<string> ReadShapeAsync(InProcessSchemaCluster.Node node, string db, int shape, string asOf)
    {
        // The transaction a server gives to an autocommit SELECT. AS OF SYSTEM TIME accepts no other.
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, string.Format(Shapes[shape].Sql, asOf), null));

        List<string> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(string.Join(',', row.Row.OrderBy(cell => cell.Key, StringComparer.Ordinal).Select(cell => $"{cell.Key}={cell.Value}")));

        Assert.That(rows, Is.Not.Empty, Shapes[shape].Name);
        return string.Join('\n', rows);
    }

    /// <summary>
    /// Returns a time at which the original rows were committed, then changes every column that a shape of
    /// <see cref="Shapes"/> returns. The pauses keep the returned time apart from the commits on both sides.
    /// </summary>
    private static async Task<long> MarkThenChangeEveryRowAsync(InProcessSchemaCluster.Node node, string db)
    {
        await Task.Delay(100);
        long past = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await Task.Delay(100);

        await ClusterStatements.AutocommitAsync(node, db, "UPDATE ledger SET amount = amount + 1000 WHERE id >= 0", ddl: false);
        await ClusterStatements.AutocommitAsync(node, db, "DELETE FROM ledger WHERE id = 13", ddl: false);
        return past;
    }

    private static Task<InProcessSchemaCluster> StartAsync(bool followerReads)
    {
        CamusDBOptions options = CamusDBOptions.Default with { FollowerReadsEnabled = followerReads };

        EmbeddedKahunaOptions production = EmbeddedKahunaOptionsBuilder.BuildCluster(
            new ConfigDefinition
            {
                DataDir = "/tmp/unused",
                Mode = "cluster",
                InitialPartitions = 3,
                Kahuna = new KahunaOptionsConfig { CommitAdmissionLagMs = AdmissionLagMs },
            },
            options);

        return InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 3, loggerFactory: sharedLoggerFactory, logger: logger, options: options,
            configureNode: node =>
            {
                node.CommitAdmissionLagMs = production.CommitAdmissionLagMs;
                node.FollowerReads = production.FollowerReads;
            });
    }

    private static async Task<string> CreateLedgerAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        await DdlOnLeaderAsync(cluster, db, "CREATE TABLE ledger (id int64 PRIMARY KEY NOT NULL, amount int64, region string)");
        await DdlOnLeaderAsync(cluster, db, "CREATE INDEX ledger_region ON ledger (region)");

        string values = string.Join(", ", Enumerable.Range(0, Rows).Select(i => $"({i}, {i * 10}, 'r{i % 5}')"));
        await ClusterStatements.AutocommitAsync(
            cluster.Nodes[0], db, $"INSERT INTO ledger (id, amount, region) VALUES {values}", ddl: false);

        return db;
    }

    /// <summary>The node that leads the partition of the table, and the other nodes.</summary>
    private static async Task<(InProcessSchemaCluster.Node Leader, InProcessSchemaCluster.Node[] Followers)> LeaderAndFollowersAsync(
        InProcessSchemaCluster cluster, string db)
    {
        InProcessSchemaCluster.Node any = cluster.Nodes[0];
        TableDescriptor descriptor = await any.Executor.OpenTable(new OpenTableTicket(db, "ledger"));

        for (int attempt = 0; attempt < 50; attempt++)
        {
            TablePlacement placement = any.Kahuna.ReadPlacementUncached(descriptor.Store.RowKeySpace, out bool initialized);

            if (initialized && placement.Spans.Count == 1)
            {
                foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                {
                    if (await node.Kahuna.Raft.AmILeaderQuick(placement.Spans[0].PartitionId))
                        return (node, [.. cluster.Nodes.Where(other => other != node)]);
                }
            }

            await Task.Delay(200);
        }

        throw new Exception("The partition of the table has no known leader");
    }

    private static async Task DdlOnLeaderAsync(InProcessSchemaCluster cluster, string db, string sql)
    {
        long version = 0;

        await cluster.RunOnSchemaLeaderAsync(db, async leader =>
        {
            await leader.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null))
                .WaitAsync(TimeSpan.FromSeconds(60));
            version = leader.Database!.Schema.SchemaVersion;
        });

        await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));
    }
}
