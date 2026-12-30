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

using Kahuna.Shared.KeyValue;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Transactions on all three nodes update one row while another transaction holds it. Two of the nodes do
/// not lead the row, so their writes wait on the leader through a forwarded call. Every writer must go on
/// after the holder ends, and no increment may be lost.
///
/// <para>Kahuna counts how each wait ended (<c>kahuna.kv.write_wait.exits</c>, tag <c>exit</c>) on a
/// process-wide meter, so the test runs serially. The count shows that the writers waited in Kahuna and did
/// not succeed through the retry loop of CamusDB. An <c>UPDATE</c> by key sends the revision of the row that
/// it read. When another transaction committed the row during the wait, the wait ends as <c>refused</c>, and
/// the statement reads the row again. When the row did not change, it ends as <c>free</c>.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterWriteKeyWait
{
    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger = sharedLoggerFactory.CreateLogger<ICamusDB>();

    /// <summary>Counts how the waits of writes in Kahuna ended, while it is alive.</summary>
    private sealed class WaitExitProbe : IDisposable
    {
        private readonly MeterListener listener = new();
        private readonly Dictionary<string, long> exits = new(StringComparer.Ordinal);

        public WaitExitProbe()
        {
            listener.InstrumentPublished = (instrument, l) =>
            {
                if (instrument.Meter.Name == "Kahuna" && instrument.Name == "kahuna.kv.write_wait.exits")
                    l.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key != "exit" || tag.Value?.ToString() is not { } exit)
                        continue;

                    lock (exits)
                        exits[exit] = exits.GetValueOrDefault(exit) + value;
                }
            });

            listener.Start();
        }

        public long Count(string exit)
        {
            lock (exits)
                return exits.GetValueOrDefault(exit);
        }

        public string Describe()
        {
            lock (exits)
                return exits.Count == 0 ? "no wait" : string.Join(", ", exits.Select(kv => $"{kv.Key}={kv.Value}"));
        }

        public void Dispose() => listener.Dispose();
    }

    [Test]
    public async Task WritersOnEveryNodeWaitForTheHolderAndAllCommit([Values] bool holderCommits)
    {
        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: 3, loggerFactory: sharedLoggerFactory, logger: logger);

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);
        await DdlOnLeaderAsync(cluster, db, "CREATE TABLE counters (id int64 PRIMARY KEY NOT NULL, total int64)");
        await InTransactionAsync(cluster.Nodes[0], db, "INSERT INTO counters (id, total) VALUES (1, 0)");

        // A read by key puts the row id in the cache of the node, as the first statement on a node does.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual(0, await ReadTotalAsync(node, db));

        DatabaseDescriptor holderDatabase = cluster.Nodes[0].Database!;
        KvTransaction holder = await holderDatabase.Transactions.BeginAsync(locking: KeyValueTransactionLocking.Optimistic);
        using WaitExitProbe waits = new();
        const int Writers = 6;

        try
        {
            await cluster.Nodes[0].Executor.ExecuteNonSQLQuery(
                new ExecuteSQLTicket(holder, db, "UPDATE counters SET total = total + 100 WHERE id = 1", null));

            Task<int>[] writers = [.. Enumerable.Range(0, Writers).Select(i =>
                Task.Run(() => AddOneAsync(cluster.Nodes[i % cluster.Nodes.Length], db)))];

            await Task.Delay(200);
            Assert.IsFalse(writers.Any(w => w.IsCompleted), "no writer may pass the holder");

            if (holderCommits)
                await holderDatabase.Transactions.CommitAsync(holder);
            else
                await holderDatabase.Transactions.RollbackIfNotCompletedAsync(holder);

            int[] attempts = await Task.WhenAll(writers);
            TestContext.Out.WriteLine($"attempts: {string.Join(", ", attempts)}; waits: {waits.Describe()}");
        }
        finally
        {
            await holderDatabase.Transactions.RollbackIfNotCompletedAsync(holder);
        }

        Assert.That(waits.Count("free") + waits.Count("refused"), Is.GreaterThanOrEqualTo(Writers), waits.Describe());

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.AreEqual((holderCommits ? 100 : 0) + Writers, await ReadTotalAsync(node, db));
    }

    /// <summary>Adds one in an optimistic transaction, again after a retryable error. Returns the attempts.</summary>
    private static async Task<int> AddOneAsync(InProcessSchemaCluster.Node node, string db)
    {
        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await InTransactionAsync(node, db, "UPDATE counters SET total = total + 1 WHERE id = 1");
                return attempt;
            }
            catch (CamusDBException e) when (attempt < 20 &&
                e.Code is CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.TransactionConflict)
            {
                await Task.Delay(20);
            }
        }
    }

    private static async Task InTransactionAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        DatabaseDescriptor database = node.Database!;
        KvTransaction tx = await database.Transactions.BeginAsync(locking: KeyValueTransactionLocking.Optimistic);
        try
        {
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<long> ReadTotalAsync(InProcessSchemaCluster.Node node, string db)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(tx, db, "SELECT total FROM counters WHERE id = 1", null));
            long total = (await cursor.ToListAsync()).Single().Row["total"].LongValue;
            await node.Database.Transactions.CommitAsync(tx);
            return total;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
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
