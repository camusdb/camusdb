/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;
using Kommander.Time;

using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cluster;

/// <summary>One answer of a node: its rows, the outcome of the result cache and the snapshot of the rows.</summary>
internal sealed record CachedAnswer(string Rows, CacheMetadataHolder Cache, HLCTimestamp Snapshot)
{
    internal bool IsHit => Cache.Status == QueryCacheStatus.Hit;
}

/// <summary>Runs cached statements on one node of a cluster, for the fixtures of the cluster-wide eviction.</summary>
internal static class ResultCacheClusterStatements
{
    /// <summary>
    /// How long a write may take to reach the entry of another node. The hints of these tests have a TTL far above it,
    /// so the expiry of an entry cannot hide a write that was not reported.
    /// </summary>
    internal static readonly TimeSpan PropagationLimit = TimeSpan.FromSeconds(20);

    /// <summary>Runs one statement and commits it; returns its commit time.</summary>
    internal static async Task<HLCTimestamp> WriteAsync(InProcessSchemaCluster.Node node, string db, params string[] statements)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();

        try
        {
            foreach (string sql in statements)
                await ClusterStatements.Write(node, tx, db, sql);

            await node.Database.Transactions.CommitAsync(tx);
            return tx.CommitTimestamp;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs one autocommit SELECT, as a transport does.</summary>
    internal static async Task<CachedAnswer> SelectAsync(InProcessSchemaCluster.Node node, string db, string sql, KvTransaction? snapshot = null)
    {
        CacheMetadataHolder cache = new();
        KvTransaction tx = snapshot ?? node.Database!.Transactions.BeginReadOnly();

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor
            .ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null), cache)
            .WaitAsync(TimeSpan.FromSeconds(30));

        List<string> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(string.Join("/", row.Row.Values.Select(value => value.StrValue ?? value.LongValue.ToString())));

        return new(string.Join(",", rows), cache, cache.CachedAtHlc ?? tx.ReadTimestamp);
    }

    /// <summary>
    /// Repeats a cached statement on a node until it shows <paramref name="rows"/>, then checks that the entry with
    /// these rows is the one that stays.
    /// </summary>
    internal static async Task ExpectAsync(InProcessSchemaCluster.Node node, string db, string sql, string rows, string what = "")
    {
        CachedAnswer answer = await SelectAsync(node, db, sql);
        await UntilAsync(async () =>
        {
            if (answer.Rows != rows)
                answer = await SelectAsync(node, db, sql);

            return answer.Rows == rows;
        }, () => $"node {node.Index} shows '{answer.Rows}', expected '{rows}' {what}");

        await UntilAsync(async () =>
        {
            answer = await SelectAsync(node, db, sql);
            Assert.That(answer.Rows, Is.EqualTo(rows), $"node {node.Index} went back to an older result {what}");
            return answer.IsHit;
        }, () => $"node {node.Index} does not keep the result: {answer.Cache.Status} {answer.Cache.BypassReason} {what}");
    }

    internal static async Task UntilAsync(Func<Task<bool>> condition, Func<string> what)
    {
        DateTime deadline = DateTime.UtcNow + PropagationLimit;

        while (!await condition())
        {
            if (DateTime.UtcNow > deadline)
                throw new AssertionException(what());

            await Task.Delay(10);
        }
    }

    /// <summary>
    /// Collects why the watches of the result caches ended. The meter belongs to the process, so only a fixture that
    /// runs alone can use it.
    /// </summary>
    internal sealed class WatchCloses : IDisposable
    {
        private readonly MeterListener listener = new();

        private readonly bool enabled = CamusDB.Core.Diagnostics.ServerDiagnostics.Enabled;

        internal ConcurrentQueue<string> Reasons { get; } = new();

        internal WatchCloses()
        {
            CamusDB.Core.Diagnostics.ServerDiagnostics.Enabled = true;

            listener.InstrumentPublished = (instrument, self) =>
            {
                if (instrument.Name == "camus.query_cache.watch.closes")
                    self.EnableMeasurementEvents(instrument);
            };

            listener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
            {
                foreach (KeyValuePair<string, object?> tag in tags)
                {
                    if (tag.Key == "reason")
                        Reasons.Enqueue((string)tag.Value!);
                }
            });

            listener.Start();
        }

        public void Dispose()
        {
            listener.Dispose();
            CamusDB.Core.Diagnostics.ServerDiagnostics.Enabled = enabled;
        }
    }
}
