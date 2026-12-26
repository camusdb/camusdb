/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Statistics;
using CamusDB.Core.Statistics.Models;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// Table statistics on the nodes of a cluster that load and query the same table. Each node counts the
/// rows it writes itself, so these tests check that every node ends with the size of the whole table,
/// with no <c>ANALYZE</c> and no restart.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestStatisticsCluster
{
    private const int RowsPerInsert = 250;

    private static readonly TimeSpan Limit = TimeSpan.FromSeconds(15);

    private static CamusDBOptions Options => CamusDBOptions.Default with
    {
        AutoAnalyzeEnabled = false,
        StatsFlushIntervalMs = 500,
        CostBasedJoinOrderEnabled = true,
    };

    private static async Task<(InProcessSchemaCluster cluster, string db)> StartAsync(CamusDBOptions options)
    {
        InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, partitions: 1, options: options);

        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        await cluster.RunOnSchemaLeaderAsync(db, async leader =>
        {
            await ClusterStatements.AutocommitAsync(leader, db, "CREATE TABLE IF NOT EXISTS part (id int64 PRIMARY KEY, brand string)", ddl: true);
            await ClusterStatements.AutocommitAsync(leader, db, "CREATE TABLE IF NOT EXISTS lineitem (id int64 PRIMARY KEY, part_id int64, price int64)", ddl: true);
        });

        await WaitForAsync(() => cluster.Nodes.All(node => node.Database!.Schema.Tables.ContainsKey("lineitem")), "the tables reach every node");
        return (cluster, db);
    }

    private static async Task InsertAsync(InProcessSchemaCluster.Node node, string db, string table, int firstId, int count)
    {
        for (int from = firstId; from < firstId + count; from += RowsPerInsert)
        {
            int rows = Math.Min(RowsPerInsert, firstId + count - from);
            StringBuilder sql = new(table == "part" ? "INSERT INTO part (id, brand) VALUES " : "INSERT INTO lineitem (id, part_id, price) VALUES ");

            for (int i = 0; i < rows; i++)
            {
                int id = from + i;
                sql.Append(i == 0 ? "" : ", ").Append(table == "part" ? $"({id}, 'b{id % 25}')" : $"({id}, {id % 600 + 1}, {id % 97})");
            }

            await ClusterStatements.AutocommitAsync(node, db, sql.ToString(), ddl: false);
        }
    }

    private static async Task<long?> RowsAsync(InProcessSchemaCluster.Node node, string table) =>
        node.Executor.Statistics.GetRowCountEstimate(node.Database!, await node.Database!.TableDescriptors[table]);

    private static async Task<string> ExplainAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        List<Dictionary<string, ColumnValue>> rows = await ClusterStatements.QueryAsync(node, db, "EXPLAIN " + sql);
        return string.Join("\n", rows.Select(row => string.Join(" ", row.OrderBy(cell => cell.Key, StringComparer.Ordinal).Select(cell => cell.Value.ToString()))));
    }

    private static async Task WaitForAsync(Func<bool> condition, string what) =>
        await WaitForAsync(() => Task.FromResult(condition()), () => what);

    private static async Task WaitForAsync(Func<Task<bool>> condition, Func<string> what)
    {
        DateTime deadline = DateTime.UtcNow + Limit;
        while (!await condition())
        {
            Assert.Less(DateTime.UtcNow, deadline, $"timed out: {what()}");
            await Task.Delay(50);
        }
    }

    /// <summary>
    /// A load through all three nodes at the same time. Shortly after it, each node knows the size of both
    /// tables, and all of them plan a join the same way.
    /// </summary>
    [Test]
    public async Task AfterALoadThroughAllNodesEachNodeCountsTheWholeTable()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(Options);
        await using InProcessSchemaCluster _ = cluster;

        int[] shares = [3_000, 4_000, 3_000];
        List<Task> loads = [];
        for (int i = 0, firstId = 1; i < shares.Length; firstId += shares[i++])
        {
            InProcessSchemaCluster.Node node = cluster.Nodes[i];
            int from = firstId;
            int count = shares[i];
            int share = i;
            loads.Add(Task.Run(async () =>
            {
                await InsertAsync(node, db, "lineitem", from, count);
                await InsertAsync(node, db, "part", share * 200 + 1, 200);
            }));
        }

        await Task.WhenAll(loads);

        long?[] seen = new long?[3];
        foreach ((string table, long expected) in new[] { ("lineitem", 10_000L), ("part", 600L) })
        {
            await WaitForAsync(async () =>
            {
                for (int i = 0; i < 3; i++)
                    seen[i] = await RowsAsync(cluster.Nodes[i], table);

                return seen.All(rows => rows == expected);
            }, () => $"the nodes count {string.Join(", ", seen)} of {expected} rows of {table}");
        }

        const string Join = "SELECT SUM(l.price) FROM lineitem l JOIN part p ON l.part_id = p.id WHERE p.brand = 'b3'";
        string plan = await ExplainAsync(cluster.Nodes[0], db, Join);
        TestContext.Out.WriteLine(plan);
        Assert.AreEqual(plan, await ExplainAsync(cluster.Nodes[1], db, Join));
        Assert.AreEqual(plan, await ExplainAsync(cluster.Nodes[2], db, Join));
    }

    /// <summary>
    /// Two nodes insert and delete at the same time while their flushes run. Both end with the number of rows
    /// that the table has.
    /// </summary>
    [Test]
    public async Task ConcurrentWritesOnTwoNodesEndWithTheRightCountOnBoth()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(Options with { StatsFlushIntervalMs = 20 });
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node first = cluster.Nodes[0], second = cluster.Nodes[1];

        await Task.WhenAll(new[] { first, second }.Select((node, n) => Task.Run(async () =>
        {
            for (int round = 0; round < 30; round++)
            {
                int from = n * 100_000 + round * 100 + 1;
                await InsertAsync(node, db, "part", from, 100);
                await ClusterStatements.AutocommitAsync(node, db, $"DELETE FROM part WHERE id >= {from} AND id < {from + 25}", ddl: false);
            }
        })));

        const long Expected = 2 * 30 * 75;
        List<Dictionary<string, ColumnValue>> counted = await ClusterStatements.QueryAsync(cluster.Nodes[2], db, "SELECT COUNT(*) AS n FROM part");
        Assert.AreEqual(Expected, counted[0]["n"].LongValue);

        long? onFirst = null, onSecond = null;
        await WaitForAsync(async () =>
        {
            onFirst = await RowsAsync(first, "part");
            onSecond = await RowsAsync(second, "part");
            return onFirst == Expected && onSecond == Expected;
        }, () => $"the nodes count {onFirst} and {onSecond} of {Expected} rows");
    }

    /// <summary>
    /// A node that only reads a table takes over the <c>ANALYZE</c> of another node within the refresh limit.
    /// </summary>
    [Test]
    public async Task ANodeThatOnlyReadsTakesOverTheAnalyzeOfAnotherNode()
    {
        (InProcessSchemaCluster cluster, string db) = await StartAsync(Options with { StatsRefreshIntervalMs = 1_000 });
        await using InProcessSchemaCluster _ = cluster;

        InProcessSchemaCluster.Node writer = cluster.Nodes[0], reader = cluster.Nodes[2];

        // The reader opens the table while it is empty, and keeps a count of zero rows from that.
        await ClusterStatements.QueryAsync(reader, db, "SELECT id FROM part WHERE brand = 'b3'");
        TableDescriptor table = await reader.Database!.TableDescriptors["part"];
        StatisticsManager statistics = reader.Executor.Statistics;

        await InsertAsync(writer, db, "part", 1, 1_000);
        await ClusterStatements.QueryAsync(writer, db, "ANALYZE part");

        // Only the statement runs on the reader: its plan is what starts the refresh.
        await WaitForAsync(async () =>
        {
            await ClusterStatements.QueryAsync(reader, db, "SELECT id FROM part WHERE brand = 'b3'");
            return statistics.GetColumnNdv(reader.Database, table, "brand") == 25;
        }, () => "the reader has no result of the ANALYZE");

        Assert.AreEqual(1_000, statistics.GetRowCountEstimate(reader.Database, table));
        Assert.IsTrue(statistics.HasAnalyzedStatistics(reader.Database, table));
        ColumnHistogram? histogram = statistics.GetColumnHistogram(reader.Database, table, "brand");
        Assert.IsNotNull(histogram);
    }
}
