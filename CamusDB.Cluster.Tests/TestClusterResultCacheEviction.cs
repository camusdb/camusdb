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
using Kommander.Time;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Transactions;
using CamusDB.Tests.Cache;
using static CamusDB.Tests.Cluster.ResultCacheClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A write on one node of a cluster evicts the cached results of the others. Every hint has a TTL of ten minutes, so
/// only the eviction can bring a new row to a node that holds an entry.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterResultCacheEviction
{
    private const string AllOrders = "SELECT id, amount FROM orders {cache=all_orders, ttl=10m} ORDER BY id";

    private const string OneOrder = "SELECT amount FROM orders {cache=one_order, ttl=10m} WHERE id = 'a'";

    private const string Joined = "SELECT o.id, c.name FROM orders o {cache=joined, ttl=10m} JOIN customers c ON c.id = o.id ORDER BY o.id";

    private InProcessSchemaCluster cluster = null!;

    private string db = "";

    [OneTimeSetUp]
    public async Task StartCluster()
    {
        cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, partitions: 3, wireLeaderForwarder: true, resultCaches: true);
        db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE orders (id STRING NOT NULL PRIMARY KEY, amount INT64 NOT NULL)", ddl: true);
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE customers (id STRING NOT NULL PRIMARY KEY, name STRING NOT NULL)", ddl: true);
        await cluster.WaitForSchemaConvergenceAsync(db, 2);
    }

    [OneTimeTearDown]
    public async Task StopCluster() => await cluster.DisposeAsync();

    [SetUp]
    public async Task ResetRows()
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.ResultCache!.ApplyOptions(CamusDBOptions.Default);

        await WriteAsync(cluster.Nodes[0], db, "DELETE FROM orders WHERE amount >= 0", "DELETE FROM customers WHERE id != ''");
        await WriteAsync(cluster.Nodes[0], db,
            "INSERT INTO orders (id, amount) VALUES ('a', 1), ('b', 2)", "INSERT INTO customers (id, name) VALUES ('a', 'Ana'), ('b', 'Bo')");
    }

    [Test]
    public async Task AWriteOfAnyNode_ReachesTheEntriesOfEveryNode([Values(0, 1, 2)] int writer)
    {
        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2");

        for (int value = 100; value < 120; value++)
        {
            await WriteAsync(cluster.Nodes[writer], db, $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            await ExpectOnEveryNodeAsync(AllOrders, $"a/{value},b/2");
        }
    }

    [Test]
    public async Task EachKindOfWrite_ReachesTheEntriesOfEveryNode()
    {
        InProcessSchemaCluster.Node writer = cluster.Nodes[1];
        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2");
        await ExpectOnEveryNodeAsync(Joined, "a/Ana,b/Bo");

        await WriteAsync(writer, db, "INSERT INTO orders (id, amount) VALUES ('c', 3)");
        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2,c/3", "after the insert");

        await WriteAsync(writer, db, "INSERT INTO customers (id, name) VALUES ('c', 'Cy')", "UPDATE orders SET amount = 9 WHERE id = 'b'");
        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/9,c/3", "after the transaction on two tables");
        await ExpectOnEveryNodeAsync(Joined, "a/Ana,b/Bo,c/Cy", "after the transaction on two tables");

        await WriteAsync(writer, db, "DELETE FROM orders WHERE id = 'a'");
        await ExpectOnEveryNodeAsync(AllOrders, "b/9,c/3", "after the delete");
        await ExpectOnEveryNodeAsync(Joined, "b/Bo,c/Cy", "after the delete");
    }

    [Test]
    public async Task AHit_SaysThatEveryWriteEvictsIt()
    {
        await ExpectOnEveryNodeAsync(OneOrder, "1");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            Assert.That((await SelectAsync(node, db, OneOrder)).Cache.SeesEveryWrite, Is.True, $"node {node.Index}");
    }

    /// <summary>
    /// Cached reads on each node beside a writer. A result, cached or not, must show the latest commit at its snapshot,
    /// and after the last write each node must come to the last value. One reader has a clock that is ahead, so its
    /// snapshots are above the clock of the node that fixes the commit time.
    /// </summary>
    [Test]
    public async Task CachedReadsOfEveryNodeBesideWrites_LeaveNoStaleEntry([Values(0, 1, 2)] int writer, [Values] bool watchesCloseAllTheTime)
    {
        SnapshotHistory history = new();
        history.Commits.Add((await WriteAsync(cluster.Nodes[writer], db, "UPDATE orders SET amount = 0 WHERE id = 'a'"), 0));
        InProcessSchemaCluster.Node fast = cluster.Nodes[(writer + 1) % 3];
        using CancellationTokenSource done = new();
        int hits = 0;

        if (watchesCloseAllTheTime)
        {
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                node.ResultCache!.ApplyOptions(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 0 });
        }

        Task[] readers = [.. cluster.Nodes.Select(node => Task.Run(async () =>
        {
            while (!done.IsCancellationRequested)
            {
                if (node == fast)
                    MoveClockAhead(node);

                CachedAnswer answer = await SelectAsync(node, db, OneOrder);
                history.AddRead(answer.Snapshot, long.Parse(answer.Rows));

                if (answer.IsHit)
                    Interlocked.Increment(ref hits);
            }
        }))];

        Task sweeps = Task.Run(async () =>
        {
            while (watchesCloseAllTheTime && !done.IsCancellationRequested)
            {
                foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                {
                    // With no entry left, the watch has no use and the sweep closes it.
                    node.ResultCache!.InvalidateCacheName(node.Database!.Id, "one_order");
                    node.ResultCache.Sweep();
                }

                await Task.Delay(5);
            }
        });

        try
        {
            for (int value = 1; value <= 100; value++)
                history.Commits.Add((await WriteAsync(cluster.Nodes[writer], db, $"UPDATE orders SET amount = {value} WHERE id = 'a'"), value));
        }
        finally
        {
            done.Cancel();
            await Task.WhenAll([.. readers, sweeps]);
        }

        history.AssertEveryReadShowsTheLatestCommit();
        Assert.That(hits, Is.Positive);
        await ExpectOnEveryNodeAsync(OneOrder, "100", "after the last write");
    }

    [Test]
    public async Task ADroppedTable_LeavesNoWatch()
    {
        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "CREATE TABLE short (id STRING NOT NULL PRIMARY KEY)", ddl: true);
        InProcessSchemaCluster.Node node = cluster.Nodes[2];
        await UntilAsync(async () =>
        {
            try { return (await SelectAsync(node, db, "SELECT id FROM short {cache=short, ttl=10m}")).IsHit; }
            catch (CamusDBException) { return false; }
        }, () => "the new table is not cached");

        await ClusterStatements.AutocommitAsync(cluster.Nodes[0], db, "DROP TABLE short", ddl: true);
        node.ResultCache!.ApplyOptions(CamusDBOptions.Default with { QueryResultCacheWatchIdleCloseMs = 0 });

        await UntilAsync(() =>
        {
            node.ResultCache.Sweep();
            return Task.FromResult(node.ResultCache.Watches!.OpenWatchCount == 0);
        }, () => $"{node.ResultCache.Watches!.OpenWatchCount} watches are open");
    }

    [Test]
    public async Task SchemaChangesBesideWrites_LeaveNoStaleEntry()
    {
        InProcessSchemaCluster.Node ddl = cluster.Nodes[0];
        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2");

        // The truncation gives the table a new key space, so the watch of the old one reports nothing any more.
        await ClusterStatements.AutocommitAsync(ddl, db, "TRUNCATE TABLE orders", ddl: true);
        await ExpectOnEveryNodeAsync(AllOrders, "", "after TRUNCATE");
        await WriteAsync(cluster.Nodes[1], db, "INSERT INTO orders (id, amount) VALUES ('n', 5)");
        await ExpectOnEveryNodeAsync(AllOrders, "n/5", "after a write to the new contents");

        await ClusterStatements.AutocommitAsync(ddl, db, "ALTER TABLE orders ADD COLUMN note STRING", ddl: true);
        await WriteAsync(cluster.Nodes[2], db, "UPDATE orders SET amount = 6 WHERE id = 'n'");
        await ExpectOnEveryNodeAsync(AllOrders, "n/6", "after ADD COLUMN");
    }

    /// <summary>
    /// No write goes to a dropped index, so no watch reports a write that matches the entry. The table is empty: with a
    /// key in the index, the removal of its key space would evict the entry some time later.
    /// </summary>
    [Test]
    public async Task ADroppedIndex_LeavesNoStaleEntryOnAnyNode([Values(0, 1, 2)] int ddl)
    {
        InProcessSchemaCluster.Node leader = cluster.Nodes[ddl];
        string table = "notes" + ddl;
        string count = $"SELECT COUNT(*) AS total FROM {table} {{cache=notes, ttl=10m}} WHERE tag = 'z'";
        await ClusterStatements.AutocommitAsync(leader, db, $"CREATE TABLE {table} (id STRING NOT NULL PRIMARY KEY, tag STRING)", ddl: true);
        await ClusterStatements.AutocommitAsync(leader, db, $"CREATE INDEX {table}_tag ON {table} (tag)", ddl: true);
        await UntilAsync(async () =>
        {
            try { return (await Task.WhenAll(cluster.Nodes.Select(node => SelectAsync(node, db, count)))).All(answer => answer is { IsHit: true, Rows: "0" }); }
            catch (CamusDBException) { return false; }
        }, () => "the count is not cached on every node");

        await ClusterStatements.AutocommitAsync(leader, db, $"DROP INDEX {table}_tag ON {table}", ddl: true);
        await WriteAsync(cluster.Nodes[(ddl + 1) % 3], db, $"INSERT INTO {table} (id, tag) VALUES ('n', 'z')");
        await ExpectOnEveryNodeAsync(count, "1", "after the write");

        await ClusterStatements.AutocommitAsync(leader, db, $"DROP TABLE {table}", ddl: true);
    }

    [Test]
    public async Task ARefreshedView_ShowsItsNewContentsOnEveryNode()
    {
        const string view = "SELECT id, amount FROM order_copy {cache=copy, ttl=10m} ORDER BY id";
        InProcessSchemaCluster.Node ddl = cluster.Nodes[0];
        await ClusterStatements.AutocommitAsync(ddl, db, "CREATE MATERIALIZED VIEW order_copy AS SELECT id, amount FROM orders", ddl: true);
        await UntilAsync(async () =>
        {
            try { return (await Task.WhenAll(cluster.Nodes.Select(node => SelectAsync(node, db, view)))).All(answer => answer.Rows == "a/1,b/2"); }
            catch (CamusDBException) { return false; }
        }, () => "the view is not on every node");

        for (int value = 10; value < 13; value++)
        {
            await WriteAsync(cluster.Nodes[1], db, $"UPDATE orders SET amount = {value} WHERE id = 'a'");
            await ClusterStatements.AutocommitAsync(ddl, db, "REFRESH MATERIALIZED VIEW order_copy", ddl: true);
            await ExpectOnEveryNodeAsync(view, $"a/{value},b/2", "after the refresh");
        }

        await ClusterStatements.AutocommitAsync(ddl, db, "DROP MATERIALIZED VIEW order_copy", ddl: true);
    }

    // ── EVICT CACHE ───────────────────────────────────────────────────────────

    [Test]
    public async Task EvictCache_EvictsOneNameOnEveryNode([Values(0, 1, 2)] int node)
    {
        // Two times, because the second statement writes the marker that the first one left.
        for (int round = 0; round < 2; round++)
        {
            await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2");
            await ExpectOnEveryNodeAsync(OneOrder, "1");

            await WriteAsync(cluster.Nodes[node], db, "EVICT CACHE 'All_Orders'");

            foreach (InProcessSchemaCluster.Node other in cluster.Nodes)
            {
                await UntilEvictedAsync(other, "all_orders");
                Assert.That((await SelectAsync(other, db, OneOrder)).IsHit, Is.True, $"node {other.Index} keeps the other name");
            }
        }
    }

    [Test]
    public async Task EvictCacheAll_EvictsTheDatabaseOnEveryNode_AndNoOther()
    {
        string other = cluster.NextSchemaLogDatabaseName();
        DatabaseOf[] databases = [];

        await cluster.Nodes[0].Executor.CreateDatabase(new(other, ifNotExists: false));
        databases = [.. await Task.WhenAll(cluster.Nodes.Select(async node => new DatabaseOf(node, await node.Executor.OpenDatabase(other))))];

        KvTransaction ddl = await databases[0].Database.Transactions.BeginAsync();
        await ClusterStatements.Ddl(cluster.Nodes[0], ddl, other, "CREATE TABLE things (id STRING NOT NULL PRIMARY KEY)");
        await databases[0].Database.Transactions.CommitAsync(ddl);

        InProcessSchemaCluster.Node reader = cluster.Nodes[1];
        await UntilAsync(async () =>
        {
            try { return (await SelectAsync(reader, other, "SELECT id FROM things {cache=things, ttl=10m}")).IsHit; }
            catch (CamusDBException) { return false; }
        }, () => "the other database is not cached");

        await ExpectOnEveryNodeAsync(AllOrders, "a/1,b/2");
        await ExpectOnEveryNodeAsync(OneOrder, "1");
        await WriteAsync(cluster.Nodes[2], db, "EVICT CACHE ALL");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            await UntilEvictedAsync(node, "all_orders");
            await UntilEvictedAsync(node, "one_order");
        }

        Assert.That((await SelectAsync(reader, other, "SELECT id FROM things {cache=things, ttl=10m}")).IsHit, Is.True);
    }

    [Test]
    public async Task AMarker_IsNoPartOfTheSchema()
    {
        InProcessSchemaCluster.Node node = cluster.Nodes[0];
        await WriteAsync(node, db, "EVICT CACHE 'a/name|with: odd~characters'", "EVICT CACHE ALL");
        Assert.That(await CountMarkersAsync(node, node.Database!.Id), Is.EqualTo(2));

        await cluster.ReopenDatabaseAsync(1, db);
        Assert.That((await SelectAsync(cluster.Nodes[1], db, AllOrders)).Rows, Is.EqualTo("a/1,b/2"));

        string branch = cluster.NextSchemaLogDatabaseName();
        await ClusterStatements.AutocommitAsync(node, db, $"CREATE DATABASE {branch} BRANCH FROM {db}", ddl: true);
        string branchId = (await node.Executor.OpenDatabase(branch)).Id;
        Assert.That(await CountMarkersAsync(node, branchId), Is.Zero, "a branch takes no marker");
        Assert.That((await SelectAsync(node, branch, AllOrders)).Rows, Is.EqualTo("a/1,b/2"));

        await ClusterStatements.AutocommitAsync(node, branch, "EVICT CACHE ALL", ddl: false);
        Assert.That(await CountMarkersAsync(node, branchId), Is.EqualTo(1));
        await node.Executor.DropDatabase(new(branch));
        Assert.That(await CountMarkersAsync(node, branchId), Is.Zero, "a dropped database leaves no marker");
    }

    // ── Helpers ───────────────────────────────────────────────────────────────

    private sealed record DatabaseOf(InProcessSchemaCluster.Node Node, CamusDB.Core.CommandsExecutor.Models.DatabaseDescriptor Database);

    private static Task<int> CountMarkersAsync(InProcessSchemaCluster.Node node, string databaseId) =>
        ClusterStatements.CountKeysAsync(node.Database!, MetaKeys.MetaBucketPrefix(databaseId), MetaKeys.CacheEvictionKeyPrefix(databaseId));

    private static Task UntilEvictedAsync(InProcessSchemaCluster.Node node, string cacheName) =>
        UntilAsync(
            () => Task.FromResult(node.ResultCache!.GetFirstFingerprintByCacheName(node.Database!.Id, cacheName) is null),
            () => $"node {node.Index} keeps an entry of {cacheName}");

    private async Task ExpectOnEveryNodeAsync(string sql, string rows, string what = "")
    {
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            await ExpectAsync(node, db, sql, rows, what);
    }

    /// <summary>Moves the clock of the node ahead of the wall clock, as the clock of a fast machine is.</summary>
    private static void MoveClockAhead(InProcessSchemaCluster.Node node)
    {
        int id = node.Kahuna.Raft.GetLocalNodeId();
        node.Kahuna.Raft.HybridLogicalClock.ReceiveEvent(id, new HLCTimestamp(id, DateTimeOffset.UtcNow.ToUnixTimeMilliseconds() + 150, 0));
    }
}
