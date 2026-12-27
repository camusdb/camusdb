/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Shared.KeyValue;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A transaction that writes two tables on different partitions commits in one durable round with the
/// commit settings of the cluster baseline, and its rows appear together on every node or not at all.
///
/// <para>The harness builds its nodes directly and would inherit Kahuna's defaults, so the test copies the
/// commit settings from <see cref="EmbeddedKahunaOptionsBuilder.BuildCluster"/> with an empty
/// configuration. A change of those defaults that closes the path fails here.</para>
///
/// <para>The verdict of each commit over several partitions is on Kahuna's process-wide meter
/// (<c>kahuna.durable_tx.staged_gate</c>, tag <c>verdict</c>), so the test counts the change around its own
/// transactions and runs serially. A coordinator takes one round only after every replica of the written
/// partitions confirmed that it applies the staged state, so the first commits can keep two rounds.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterOneRoundCommit
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    /// <summary>Sums the verdicts on one durable round while it is alive.</summary>
    private sealed class StagedGateProbe : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly Dictionary<string, long> verdicts = new(StringComparer.Ordinal);

        public StagedGateProbe()
        {
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == "Kahuna" && instrument.Name == "kahuna.durable_tx.staged_gate")
                    l.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key != "verdict" || tag.Value?.ToString() is not { } verdict)
                        continue;

                    lock (verdicts)
                        verdicts[verdict] = verdicts.GetValueOrDefault(verdict) + value;
                }
            });

            listener.Start();
        }

        public long Count(string verdict)
        {
            lock (verdicts)
                return verdicts.GetValueOrDefault(verdict);
        }

        public long Total()
        {
            lock (verdicts)
                return verdicts.Values.Sum();
        }

        public string Describe()
        {
            lock (verdicts)
                return verdicts.Count == 0 ? "no verdict" : string.Join(", ", verdicts.Select(kv => $"{kv.Key}={kv.Value}"));
        }

        public void Dispose() => listener.Dispose();
    }

    [TestCase(KeyValueTransactionLocking.Pessimistic)]
    [TestCase(KeyValueTransactionLocking.Optimistic)]
    public async Task ACommitOverTwoPartitionsTakesOneRoundWithTheClusterDefaults(KeyValueTransactionLocking locking)
    {
        await using InProcessSchemaCluster cluster = await StartAsync(new KahunaOptionsConfig());
        (string db, string first, string second) = await CreateTablesOnTwoPartitionsAsync(cluster);

        using StagedGateProbe gate = new();

        // Commits until one takes one round. The replicas confirm the staged state in the background.
        int committed = 0;
        for (int attempt = 0; attempt < 100 && gate.Count("entered") == 0; attempt++)
        {
            await WriteBothAsync(cluster.Nodes[attempt % cluster.Nodes.Length], db, first, second, ++committed, locking, commit: true);

            if (gate.Count("entered") == 0)
                await Task.Delay(100);
        }

        Assert.That(gate.Count("entered"), Is.GreaterThanOrEqualTo(1), gate.Describe());

        // From here every node has the confirmations it needs or gets them soon. Each node coordinates some.
        for (int i = 0; i < 9; i++)
            await WriteBothAsync(cluster.Nodes[i % cluster.Nodes.Length], db, first, second, ++committed, locking, commit: true);

        // A rolled back transaction leaves no row in either table.
        await WriteBothAsync(cluster.Nodes[0], db, first, second, 10_000, locking, commit: false);

        TestContext.Out.WriteLine($"{locking}: {committed} commits, {gate.Describe()}");

        int[] expected = [.. Enumerable.Range(1, committed)];

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Assert.That(await ReadIdsAsync(node, db, first), Is.EqualTo(expected), $"{first} on {node.Kahuna.Raft.GetLocalEndpoint()}");
            Assert.That(await ReadIdsAsync(node, db, second), Is.EqualTo(expected), $"{second} on {node.Kahuna.Raft.GetLocalEndpoint()}");
        }
    }

    [Test]
    public async Task ACommitOverTwoPartitionsKeepsTwoRoundsWhenTheKeyIsFalse()
    {
        await using InProcessSchemaCluster cluster = await StartAsync(new KahunaOptionsConfig { DurableStagedCommit = false });
        (string db, string first, string second) = await CreateTablesOnTwoPartitionsAsync(cluster);

        using StagedGateProbe gate = new();

        const int Commits = 10;
        for (int i = 1; i <= Commits; i++)
            await WriteBothAsync(cluster.Nodes[i % cluster.Nodes.Length], db, first, second, i, KeyValueTransactionLocking.Pessimistic, commit: true);

        // Kahuna records a verdict only while the key is on.
        Assert.That(gate.Total(), Is.Zero, gate.Describe());

        int[] expected = [.. Enumerable.Range(1, Commits)];
        Assert.That(await ReadIdsAsync(cluster.Nodes[0], db, first), Is.EqualTo(expected));
        Assert.That(await ReadIdsAsync(cluster.Nodes[0], db, second), Is.EqualTo(expected));
    }

    /// <summary>Starts three nodes with three partitions and the commit settings that a server in cluster mode
    /// takes from <paramref name="kahuna"/>.</summary>
    private static Task<InProcessSchemaCluster> StartAsync(KahunaOptionsConfig kahuna)
    {
        EmbeddedKahunaOptions production = EmbeddedKahunaOptionsBuilder.BuildCluster(
            new ConfigDefinition { DataDir = "/tmp/unused", Mode = "cluster", InitialPartitions = 3, Kahuna = kahuna },
            CamusDBOptions.Default);

        return InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 3, loggerFactory: sharedLoggerFactory, logger: logger,
            configureNode: node =>
            {
                node.OnePhaseApplyTimeValidation = production.OnePhaseApplyTimeValidation;
                node.DurableDeferredSettlement = production.DurableDeferredSettlement;
                node.DurableStagedCommit = production.DurableStagedCommit;
            });
    }

    /// <summary>Creates tables until two of them have their rows on different partitions. The table id decides
    /// the partition.</summary>
    private static async Task<(string Db, string First, string Second)> CreateTablesOnTwoPartitionsAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        const string First = "ledger";
        await DdlOnLeaderAsync(cluster, db, $"CREATE TABLE {First} (id int64 PRIMARY KEY NOT NULL, amount int64)");
        int firstPartition = await PartitionOfAsync(cluster, db, First);

        for (int attempt = 0; attempt < 12; attempt++)
        {
            string candidate = "account" + attempt;
            await DdlOnLeaderAsync(cluster, db, $"CREATE TABLE {candidate} (id int64 PRIMARY KEY NOT NULL, amount int64)");

            if (await PartitionOfAsync(cluster, db, candidate) != firstPartition)
                return (db, First, candidate);
        }

        throw new Exception("No table landed on another partition than the first");
    }

    /// <summary>Inserts one row with the same id in both tables, in one transaction on <paramref name="node"/>.</summary>
    private static async Task WriteBothAsync(
        InProcessSchemaCluster.Node node, string db, string first, string second, int id, KeyValueTransactionLocking locking, bool commit)
    {
        DatabaseDescriptor database = node.Database!;
        KvTransaction tx = await database.Transactions.BeginAsync(locking: locking, deferStart: true);
        try
        {
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"INSERT INTO {first} (id, amount) VALUES ({id}, 1)", null));
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"INSERT INTO {second} (id, amount) VALUES ({id}, 1)", null));

            if (commit)
                await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<int[]> ReadIdsAsync(InProcessSchemaCluster.Node node, string db, string table)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db, $"SELECT id FROM {table} ORDER BY id", null));

            List<int> ids = [];
            await foreach (QueryResultRow row in cursor)
                ids.Add((int)row.Row["id"].LongValue);

            await node.Database.Transactions.CommitAsync(tx);
            return [.. ids];
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<int> PartitionOfAsync(InProcessSchemaCluster cluster, string db, string table)
    {
        for (int attempt = 0; attempt < 50; attempt++)
        {
            InProcessSchemaCluster.Node any = cluster.Nodes[0];
            TableDescriptor descriptor = await any.Executor.OpenTable(new OpenTableTicket(db, table));
            TablePlacement placement = any.Kahuna.ReadPlacementUncached(descriptor.Store.RowKeySpace, out bool initialized);

            if (initialized && placement.Spans.Count == 1)
                return placement.Spans[0].PartitionId;

            await Task.Delay(200);
        }

        throw new Exception($"No placement for table '{table}' became known");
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
