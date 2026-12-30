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
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Diagnostics;
using static CamusDB.Tests.Cluster.ResultCacheClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// The cost and the effect of the cluster-wide eviction on three nodes of one process: the latency of the writes of a
/// hot table with and without cached results on it, the share of hits, and the time from a commit to its eviction on
/// the other nodes. Each round measures the setting on and off, in alternate order.
/// <code>dotnet test -c Release CamusDB.Cluster.Tests --filter FullyQualifiedName~BenchClusterResultCacheEviction</code>
/// </summary>
[TestFixture]
[NonParallelizable]
[Explicit("a measurement, not a check")]
public sealed class BenchClusterResultCacheEviction
{
    private const int Rows = 500;

    private const int Writers = 4;

    private static readonly TimeSpan Duration = TimeSpan.FromSeconds(4);

    private sealed record Cell(double WriteP50, double WriteP99, double WritesPerSecond, double HitShare, double ReadsPerSecond, double DelayP50, double DelayP99);

    [Test]
    public async Task Measure()
    {
        Dictionary<(string Load, bool Eviction), List<Cell>> cells = [];

        for (int round = 0; round < 3; round++)
        {
            foreach (bool eviction in round % 2 == 0 ? (bool[])[true, false] : [false, true])
            {
                await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
                    nodeCount: 3, partitions: 3, wireLeaderForwarder: true, resultCaches: true,
                    options: CamusDBOptions.Default with { QueryResultCacheClusterEvictionEnabled = eviction, QueryResultCacheDefaultTtlMs = 600_000 });
                string db = cluster.NextSchemaLogDatabaseName();
                await cluster.OpenDatabaseOnAllNodesAsync(db);
                await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE orders (id INT64 NOT NULL PRIMARY KEY, amount INT64 NOT NULL)", ddl: true);
                await cluster.WaitForSchemaConvergenceAsync(db, 1);
                await WriteAsync(cluster.Nodes[0], db, "INSERT INTO orders (id, amount) VALUES " + string.Join(",", Enumerable.Range(0, Rows).Select(id => $"({id}, 0)")));

                await RunAsync(cluster, db, pauseMs: 0, readers: 0);

                foreach ((string load, int pauseMs, int readers) in ((string, int, int)[])[("write storm, no cached statement", 0, 0), ("write storm, cached reads on 3 nodes", 0, 1), ("40 writes/s, cached reads on 3 nodes", 100, 1)])
                {
                    if (!cells.TryGetValue((load, eviction), out List<Cell>? list))
                        cells[(load, eviction)] = list = [];

                    list.Add(await RunAsync(cluster, db, pauseMs, readers));
                }
            }
        }

        foreach (((string load, bool eviction), List<Cell> list) in cells.OrderBy(cell => cell.Key.Load).ThenBy(cell => cell.Key.Eviction))
        {
            double Median(Func<Cell, double> value) => list.Select(value).Order().ElementAt(list.Count / 2);

            TestContext.Out.WriteLine(
                $"RESULT {load} | eviction {(eviction ? "on " : "off")} | write p50 {Median(c => c.WriteP50):F2} ms, p99 {Median(c => c.WriteP99):F2} ms, {Median(c => c.WritesPerSecond):F0}/s"
                + $" | reads {Median(c => c.ReadsPerSecond):F0}/s, hits {Median(c => c.HitShare):P1} | commit to eviction p50 {Median(c => c.DelayP50):F1} ms, p99 {Median(c => c.DelayP99):F1} ms");
        }
    }

    private static async Task<Cell> RunAsync(InProcessSchemaCluster cluster, string db, int pauseMs, int readers)
    {
        using CancellationTokenSource done = new(Duration);
        using Delays delays = new();
        int reads = 0, hits = 0;

        Task<List<double>>[] writers = [.. Enumerable.Range(0, Writers).Select(writer => Task.Run(async () =>
        {
            Random random = new(writer);
            List<double> times = [];
            InProcessSchemaCluster.Node node = cluster.Nodes[writer % cluster.Nodes.Length];

            while (!done.IsCancellationRequested)
            {
                // Each writer has rows of its own, so no write waits for the lock of another.
                int id = random.Next(Rows / Writers) * Writers + writer;
                long start = Stopwatch.GetTimestamp();
                await WriteAsync(node, db, $"UPDATE orders SET amount = {times.Count} WHERE id = {id}");
                times.Add(Stopwatch.GetElapsedTime(start).TotalMilliseconds);

                if (pauseMs > 0)
                    await Task.Delay(pauseMs);
            }

            return times;
        }))];

        Task[] running = [.. cluster.Nodes.SelectMany(node => Enumerable.Range(0, readers).Select(_ => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                CachedAnswer answer = await SelectAsync(node, db, "SELECT COUNT(*) AS n, SUM(amount) AS s FROM orders {cache=totals}");
                Interlocked.Increment(ref reads);

                if (answer.IsHit)
                    Interlocked.Increment(ref hits);

                await Task.Delay(1);
            }
        })))];

        double[] all = [.. (await Task.WhenAll(writers)).SelectMany(times => times).Order()];
        await Task.WhenAll(running);
        double[] seen = delays.Sorted();

        return new(
            At(all, 0.5), At(all, 0.99), all.Length / Duration.TotalSeconds,
            reads == 0 ? 0 : (double)hits / reads, reads / Duration.TotalSeconds, At(seen, 0.5), At(seen, 0.99));
    }

    private static double At(double[] sorted, double share) => sorted.Length == 0 ? 0 : sorted[(int)((sorted.Length - 1) * share)];

    /// <summary>The values of <c>camus.query_cache.watch.delay</c> from the start of the object.</summary>
    private sealed class Delays : IDisposable
    {
        private readonly MeterListener listener = new();

        private readonly List<double> values = [];

        private readonly bool enabled = ServerDiagnostics.Enabled;

        internal Delays()
        {
            ServerDiagnostics.Enabled = true;
            listener.InstrumentPublished = (instrument, self) =>
            {
                if (instrument.Name == "camus.query_cache.watch.delay")
                    self.EnableMeasurementEvents(instrument);
            };
            listener.SetMeasurementEventCallback<double>((_, value, _, _) =>
            {
                lock (values)
                    values.Add(value);
            });
            listener.Start();
        }

        internal double[] Sorted()
        {
            lock (values)
                return [.. values.Order()];
        }

        public void Dispose()
        {
            listener.Dispose();
            ServerDiagnostics.Enabled = enabled;
        }
    }
}
