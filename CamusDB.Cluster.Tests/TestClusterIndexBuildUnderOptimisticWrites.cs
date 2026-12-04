/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// <c>CREATE INDEX</c> on a table that optimistic single-row UPDATEs and two-row transfers keep
/// changing from every node of a three-node cluster, at Read Committed: the production shape in
/// which an index came out with entries at values its rows no longer held. Writers run from before
/// the statement starts until after the index is Public, so some are in flight across the
/// <c>DeleteOnly → WriteOnly</c> step and across every backfill batch. Afterwards every node must
/// hold exactly one entry per row, at the row's current value.
/// </summary>
[TestFixture]
public sealed class TestClusterIndexBuildUnderOptimisticWrites
{
    private const int Rows = 600;

    private const int WritersPerNode = 2;

    private const long SeedBalance = 1_000_000;

    [Test]
    public async Task IndexBuiltUnderOptimisticWritesHoldsOneEntryPerRowAtItsCurrentValueOnEveryNode()
    {
        CamusDBOptions options = CamusDBOptions.Default with
        {
            DefaultTransactionLocking = KeyValueTransactionLocking.Optimistic,
            DefaultIsolationLevel = CamusIsolationLevel.ReadCommitted,
        };

        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, wireLeaderForwarder: true, options: options);
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);
        await SeedAsync(cluster, db);

        ConcurrentDictionary<long, long> applied = new();
        ConcurrentDictionary<long, int> unresolved = new();
        ConcurrentDictionary<string, int> refusals = new();
        using CancellationTokenSource stop = new();

        List<Task> writers = [];
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            for (int w = 0; w < WritersPerNode; w++)
            {
                int seed = node.Index * 100 + w;
                writers.Add(Task.Run(() => WriteUntilStopped(node, db, seed, applied, unresolved, refusals, stop.Token)));
            }
        }

        try
        {
            // Writers are already running when the statement starts, so some are in flight across
            // the first state steps; they keep running through the backfill and past Public.
            await Task.Delay(500);

            InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await DdlAsync(leader, db, "CREATE INDEX acct_balance ON accounts (balance) INCLUDE (version)");
            await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(60));

            await Task.Delay(500);
        }
        finally
        {
            stop.Cancel();
            await Task.WhenAll(writers);
        }

        TestContext.Progress.WriteLine($"applied {applied.Values.Sum()} updates, unresolved {unresolved.Values.Sum()}, refusals {string.Join(", ", refusals.Select(kv => $"{kv.Key}={kv.Value}"))}");
        Assert.That(applied.Values.Sum(), Is.GreaterThan(0), "the writers must have run");

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            Dictionary<ObjectIdValue, (long id, long balance)> rows = await TableRowsAsync(node, db);
            Assert.That(rows, Has.Count.EqualTo(Rows), $"node {node.Index}: every row is there");

            foreach ((long id, long balance) in rows.Values)
            {
                long expected = SeedBalance + id + applied.GetValueOrDefault(id);
                long slack = unresolved.GetValueOrDefault(id);
                Assert.That(balance, Is.InRange(expected - slack, expected + slack), $"node {node.Index}: row {id} holds every committed transfer");
            }

            List<(long balance, ObjectIdValue rowId)> entries = await IndexEntriesAsync(node, db);
            Assert.That(entries, Has.Count.EqualTo(Rows), $"node {node.Index}: one entry per row, no stale entry");
            Assert.That(entries.Select(e => e.rowId).Distinct().Count(), Is.EqualTo(Rows), $"node {node.Index}: no row is indexed twice");

            foreach ((long balance, ObjectIdValue rowId) in entries)
            {
                Assert.That(rows.ContainsKey(rowId), Is.True, $"node {node.Index}: an entry names a row that exists");
                Assert.That(balance, Is.EqualTo(rows[rowId].balance), $"node {node.Index}: the entry of row {rows[rowId].id} holds its current balance");
            }

            // And the index answers a lookup for a current value with the row, once.
            (long id, long balance) probe = rows.Values.First();
            Assert.That(await IdsAsync(node, db, $"SELECT id FROM accounts@{{FORCE_INDEX=acct_balance}} WHERE balance = {probe.balance}"), Does.Contain(probe.id), $"node {node.Index}");
        }
    }

    /// <summary>
    /// A node is cut off from the others while it holds its schema lease. The others create an index. The
    /// leader may go on without the node only after the node's lease ran out, and the node may run
    /// statements again only after it took the lease back and reloaded the schema.
    ///
    /// <para>Then the partition heals for the data and not yet for the schema log, which is the moment in
    /// which such a node used to write rows with its old schema: the row kept its old index entry, and the
    /// next update of it by another node added a second one ("601 entries for 600 rows"). Now a statement
    /// of the node maintains the index, and the index holds one entry per row at its current value.</para>
    /// </summary>
    [Test]
    public async Task ANodeThatMissedTheCreationOfAnIndexMustNotWriteRowsWithoutIt()
    {
        CamusDBOptions options = CamusDBOptions.Default with
        {
            DefaultTransactionLocking = KeyValueTransactionLocking.Optimistic,
            DefaultIsolationLevel = CamusIsolationLevel.ReadCommitted,

            // The sweep would reload the schema of the node from the checkpoint during the test. Without it
            // the node stays where a node is in the moment after a partition healed: it reaches the data,
            // and has not received the schema log yet.
            SchemaFreshnessCheckIntervalMs = 0,
        };

        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, wireLeaderForwarder: true, options: options);
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);
        await SeedAsync(cluster, db);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            node.Kahuna.SchemaAckLiveNodeLease = TimeSpan.FromSeconds(3);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node cutOff = cluster.Nodes.First(n => n.Index != leader.Index);
        string leaderEndpoint = leader.Kahuna.Raft.GetLocalEndpoint();

        // The node that will be cut off leads no partition, so its statements reach the data through the
        // leaders of the other nodes.
        foreach (Kommander.System.RaftPartitionRange range in leader.Kahuna.Raft.GetPartitionMap())
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (await cutOff.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
            {
                Assert.That(waited.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)), $"partition {range.PartitionId} did not move");
                await cutOff.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, leaderEndpoint);
                await Task.Delay(200);
            }
        }

        // The node ran a statement, so it holds its schema lease when it is cut off.
        await RowsAsync(cutOff, db, "SELECT id FROM accounts WHERE id = 1");
        Assert.That(cutOff.Database!.SchemaLease.IsValidNow, Is.True, "the node holds its schema lease before the cut");

        cluster.PauseDelivery(cutOff.Index);
        cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: true);
        cluster.SetSchemaCallsReachable(cutOff.Index, reachable: false);
        try
        {
            leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            Assert.That(leader.Index, Is.Not.EqualTo(cutOff.Index));

            // Waits for the lease of the node to run out, then goes on without it.
            await DdlAsync(leader, db, "CREATE INDEX acct_balance ON accounts (balance) INCLUDE (version)");

            Assert.That(cutOff.Database!.Schema.Tables["accounts"].Indexes?.Exists(ix => ix.Name == "acct_balance") == true, Is.False, "the node that is cut off has not heard of the index");
            Assert.That(cutOff.Database.SchemaLease.IsValidNow, Is.False, "the leader went on only after the lease of the node ran out");

            // The partition heals. The node reaches the data partitions again before the schema log reaches it.
            cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: false);

            // A new statement takes the lease back, reloads the schema, and then writes the row with its entry.
            await DmlAsync(cutOff, db, "UPDATE accounts SET balance = balance + 1000, version = version + 1 WHERE id = 1").WaitAsync(TimeSpan.FromSeconds(30));

            Assert.That(cutOff.Database!.Schema.Tables["accounts"].Indexes?.Exists(ix => ix.Name == "acct_balance") == true, Is.True, "the node reloaded the schema before it wrote");

            await DmlAsync(leader, db, "UPDATE accounts SET balance = balance + 1, version = version + 1 WHERE id = 1");
        }
        finally
        {
            cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: false);
            cluster.SetSchemaCallsReachable(cutOff.Index, reachable: true);
            cluster.ResumeDelivery(cutOff.Index);
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(60));

        Dictionary<ObjectIdValue, (long id, long balance)> rows = await TableRowsAsync(leader, db);
        List<(long balance, ObjectIdValue rowId)> entries = await IndexEntriesAsync(leader, db);

        List<string> wrong = [];
        foreach ((long balance, ObjectIdValue rowId) in entries)
        {
            if (rows.TryGetValue(rowId, out (long id, long balance) row) && row.balance != balance)
                wrong.Add($"row {row.id} holds {row.balance}, entry at {balance}");
        }

        Assert.That(wrong, Is.Empty, $"{entries.Count} entries for {rows.Count} rows; {string.Join("; ", wrong)}");
        Assert.That(entries, Has.Count.EqualTo(Rows));

        (long id, long balance) first = rows.Values.First(r => r.id == 1);
        Assert.That(first.balance, Is.EqualTo(SeedBalance + 1 + 1001), "both updates of row 1 are there");
    }

    /// <summary>
    /// With the strict lease (<c>schema_ack_live_node_lease_ms: -1</c>) the schema leader never stops
    /// waiting for a node of the roster. An index is then not built while a node is cut off, so that node
    /// cannot write a row without it; the build runs after the node is back, and the index is exact.
    /// </summary>
    [Test]
    public async Task WithTheStrictLease_AnIndexIsNotBuiltWhileANodeIsCutOff()
    {
        CamusDBOptions options = CamusDBOptions.Default with
        {
            DefaultTransactionLocking = KeyValueTransactionLocking.Optimistic,
            DefaultIsolationLevel = CamusIsolationLevel.ReadCommitted,
            SchemaFreshnessCheckIntervalMs = 0,
        };

        await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(nodeCount: 3, wireLeaderForwarder: true, options: options);
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);
        await SeedAsync(cluster, db);

        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            node.Kahuna.SchemaAckLiveNodeLease = Timeout.InfiniteTimeSpan;
            node.Kahuna.SchemaAckWaitTimeout = TimeSpan.FromSeconds(3);
        }

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        InProcessSchemaCluster.Node cutOff = cluster.Nodes.First(n => n.Index != leader.Index);
        string leaderEndpoint = leader.Kahuna.Raft.GetLocalEndpoint();

        foreach (Kommander.System.RaftPartitionRange range in leader.Kahuna.Raft.GetPartitionMap())
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (await cutOff.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
            {
                Assert.That(waited.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)), $"partition {range.PartitionId} did not move");
                await cutOff.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, leaderEndpoint);
                await Task.Delay(200);
            }
        }

        cluster.PauseDelivery(cutOff.Index);
        cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: true);
        cluster.SetSchemaCallsReachable(cutOff.Index, reachable: false);
        try
        {
            await Task.Delay(TimeSpan.FromSeconds(4));

            leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

            Assert.CatchAsync<CamusDBException>(
                async () => await DdlAsync(leader, db, "CREATE INDEX acct_balance ON accounts (balance) INCLUDE (version)"),
                "the build must not go on without the node that is cut off");

            TableIndexSchema? left = leader.Database!.Schema.Tables["accounts"].Indexes?.Find(ix => ix.Name == "acct_balance");
            Assert.That(left is null || left.State != SchemaElementState.Public, "no index may be Public that a node of the roster has not heard of");
        }
        finally
        {
            cluster.SetKahunaLinksBlocked(cutOff.Index, blocked: false);
            cluster.SetSchemaCallsReachable(cutOff.Index, reachable: true);
            cluster.ResumeDelivery(cutOff.Index);
        }

        // The node is back. The build runs, on the first try or once the leftovers of the refused one are gone.
        Stopwatch retried = Stopwatch.StartNew();
        while (true)
        {
            try
            {
                leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

                if (leader.Database!.Schema.Tables["accounts"].Indexes?.Exists(ix => ix.Name == "acct_balance" && ix.State == SchemaElementState.Public) == true)
                    break;

                await DdlAsync(leader, db, "CREATE INDEX acct_balance ON accounts (balance) INCLUDE (version)");
                break;
            }
            catch (CamusDBException) when (retried.Elapsed < TimeSpan.FromSeconds(60))
            {
                await Task.Delay(500);
            }
        }

        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(60));

        await DmlAsync(cutOff, db, "UPDATE accounts SET balance = balance + 1000, version = version + 1 WHERE id = 1");
        await DmlAsync(leader, db, "UPDATE accounts SET balance = balance + 1, version = version + 1 WHERE id = 1");

        Dictionary<ObjectIdValue, (long id, long balance)> rows = await TableRowsAsync(leader, db);
        List<(long balance, ObjectIdValue rowId)> entries = await IndexEntriesAsync(leader, db);

        Assert.That(entries, Has.Count.EqualTo(Rows));
        foreach ((long balance, ObjectIdValue rowId) in entries)
            Assert.That(balance, Is.EqualTo(rows[rowId].balance), $"the entry of row {rows[rowId].id} holds its current balance");
    }

    /// <summary>
    /// An autocommit statement counts the entries of an index and the rows of its table at one snapshot,
    /// while transfers change the indexed column from every node and the leadership of every partition
    /// moves between the nodes. The two counts must be equal in every answer.
    ///
    /// <para>The nodes keep their data on disk, as a server does. A newly promoted leader holds none of
    /// the rows it applied as a follower in memory, so it reads them from its storage engine and from the
    /// writes still queued for that engine. A scan of such a leader returned an index entry that was
    /// deleted up to a second earlier, or missed one written that recently, when a flush of the queue
    /// completed while the scan read a page. With the data in memory the counts never differ.</para>
    /// </summary>
    [Test]
    [Explicit("Fails with the pinned Kahuna package: a read of the storage engine takes the queued writes after the disk page, and a flush between the two hides a committed write.")]
    public async Task IndexAndRowCountsOfOneStatementAgreeWhileLeadershipMoves()
    {
        const int rows = 3000;

        CamusDBOptions options = CamusDBOptions.Default with
        {
            DefaultTransactionLocking = KeyValueTransactionLocking.Optimistic,
            DefaultIsolationLevel = CamusIsolationLevel.ReadCommitted,
        };

        string dataRoot = Path.Combine(Path.GetTempPath(), "camusdb-index-count-" + Guid.NewGuid().ToString("N"));

        try
        {
            await using InProcessSchemaCluster cluster = await InProcessSchemaCluster.StartAsync(
                nodeCount: 3, wireLeaderForwarder: true, options: options,
                configureNode: node =>
                {
                    string data = Path.Combine(dataRoot, $"node{node.NodeId}");

                    node.Storage = "rocksdb";
                    node.StoragePath = Path.Combine(data, "kv");
                    node.WalStorage = "rocksdb";
                    node.WalPath = Path.Combine(data, "wal");

                    Directory.CreateDirectory(node.StoragePath);
                    Directory.CreateDirectory(node.WalPath);
                });

            string db = cluster.NextSchemaLogDatabaseName();
            await cluster.OpenDatabaseOnAllNodesAsync(db);
            await SeedAsync(cluster, db, rows);

            InProcessSchemaCluster.Node schemaLeader = await cluster.WaitForSchemaLeaderNodeAsync(db);
            await DdlAsync(schemaLeader, db, "CREATE INDEX acct_balance ON accounts (balance)");
            await cluster.WaitForSchemaConvergenceAsync(db, schemaLeader.Database!.Schema.SchemaVersion, timeout: TimeSpan.FromSeconds(60));

            ConcurrentDictionary<long, long> applied = new();
            ConcurrentDictionary<long, int> unresolved = new();
            ConcurrentDictionary<string, int> refusals = new();
            ConcurrentQueue<string> mismatches = new();
            int reads = 0, moves = 0;
            using CancellationTokenSource stop = new();
            Stopwatch clock = Stopwatch.StartNew();

            List<Task> work = [];
            foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
            {
                for (int w = 0; w < WritersPerNode; w++)
                {
                    int seed = node.Index * 100 + w;
                    work.Add(Task.Run(() => WriteUntilStopped(node, db, seed, applied, unresolved, refusals, stop.Token, rows)));
                }

                work.Add(Task.Run(async () =>
                {
                    while (!stop.IsCancellationRequested)
                    {
                        double sent = clock.Elapsed.TotalSeconds;

                        try
                        {
                            QueryResultRow answer = (await AutocommitRowsAsync(node, db,
                                "SELECT (SELECT COUNT(*) FROM accounts@{FORCE_INDEX=acct_balance} WHERE balance > 0) AS entries, (SELECT COUNT(*) FROM accounts) AS n"))[0];
                            long entries = answer.Row["entries"].LongValue, n = answer.Row["n"].LongValue;

                            Interlocked.Increment(ref reads);
                            if (entries != rows || n != rows)
                                mismatches.Enqueue($"node {node.Index}, sent {sent:F3} s, answered {clock.Elapsed.TotalSeconds:F3} s: {entries} entries for {n} rows");
                        }
                        catch (CamusDBException ex) when (SerializableRetryHelper.IsRetryable(ex))
                        {
                            // A read that a leadership move refused is sent again.
                        }
                    }
                }));
            }

            work.Add(Task.Run(async () =>
            {
                // Each turn moves every partition to the next node, or to the one after it, so every node
                // leads in turn and a node is promoted again soon after it lost a leadership.
                for (int turn = 1; !stop.IsCancellationRequested; turn++)
                {
                    await Task.Delay(700);

                    foreach (Kommander.System.RaftPartitionRange range in cluster.Nodes[0].Kahuna.Raft.GetPartitionMap())
                    {
                        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
                        {
                            if (!await node.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
                                continue;

                            InProcessSchemaCluster.Node target = cluster.Nodes[(node.Index + 1 + turn % 2) % cluster.Nodes.Length];

                            try
                            {
                                await node.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, target.Kahuna.Raft.GetLocalEndpoint());
                                Interlocked.Increment(ref moves);
                            }
                            catch (Exception)
                            {
                                // A move that is refused is tried again on the next turn.
                            }

                            break;
                        }
                    }
                }
            }));

            await Task.Delay(TimeSpan.FromSeconds(20));
            stop.Cancel();
            await Task.WhenAll(work);

            TestContext.Progress.WriteLine($"reads {reads}, leadership moves {moves}, updates {applied.Values.Sum(Math.Abs)}, refusals {string.Join(", ", refusals.Select(kv => $"{kv.Key}={kv.Value}"))}");

            Assert.That(reads, Is.GreaterThan(100), "the readers must have run");
            Assert.That(moves, Is.GreaterThan(10), "the leadership must have moved");
            Assert.That(applied.Values.Sum(Math.Abs), Is.GreaterThan(0), "the writers must have run");
            Assert.That(mismatches, Is.Empty);
        }
        finally
        {
            if (Directory.Exists(dataRoot))
                Directory.Delete(dataRoot, recursive: true);
        }
    }

    /// <summary>
    /// Alternates single-row increments and two-row transfers between random rows, one transaction at a
    /// time, until stopped. A retryable refusal is run again; a commit whose outcome is unknown is
    /// counted as possibly applied, on both rows of a transfer.
    /// </summary>
    private static async Task WriteUntilStopped(
        InProcessSchemaCluster.Node node, string db, int seed,
        ConcurrentDictionary<long, long> applied, ConcurrentDictionary<long, int> unresolved,
        ConcurrentDictionary<string, int> refusals, CancellationToken stop, int rows = Rows)
    {
        Random random = new(seed);
        bool transfer = false;

        while (!stop.IsCancellationRequested)
        {
            transfer = !transfer;
            long a = random.Next(1, rows + 1);
            long b = random.Next(1, rows + 1);
            if (transfer && a == b)
                continue;

            KvTransaction tx = await node.Database!.Transactions.BeginAsync();
            try
            {
                if (transfer)
                {
                    await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"UPDATE accounts SET balance = balance - 1, version = version + 1 WHERE id = {a}", null));
                    await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"UPDATE accounts SET balance = balance + 1, version = version + 1 WHERE id = {b}", null));
                }
                else
                {
                    await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, $"UPDATE accounts SET balance = balance + 1, version = version + 1 WHERE id = {a}", null));
                }

                await node.Database.Transactions.CommitAsync(tx);

                if (transfer)
                {
                    applied.AddOrUpdate(a, -1, static (_, n) => n - 1);
                    applied.AddOrUpdate(b, 1, static (_, n) => n + 1);
                }
                else
                {
                    applied.AddOrUpdate(a, 1, static (_, n) => n + 1);
                }
            }
            catch (CamusDBException ex) when (SerializableRetryHelper.IsRetryable(ex))
            {
                refusals.AddOrUpdate(ex.Code, 1, static (_, n) => n + 1);
                await Task.Delay(1);
            }
            catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.TransactionFinalizeUnresolved)
            {
                refusals.AddOrUpdate(ex.Code, 1, static (_, n) => n + 1);
                unresolved.AddOrUpdate(a, 1, static (_, n) => n + 1);
                if (transfer)
                    unresolved.AddOrUpdate(b, 1, static (_, n) => n + 1);
            }
            finally
            {
                await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }
    }

    private static async Task SeedAsync(InProcessSchemaCluster cluster, string db, int rows = Rows)
    {
        long version = 0;

        await cluster.RunOnSchemaLeaderAsync(db, async leader =>
        {
            await DdlAsync(leader, db, "CREATE TABLE accounts (id INT64 PRIMARY KEY NOT NULL, balance INT64 NOT NULL, version INT64 NOT NULL)");

            const int rowsPerStatement = 200;
            for (int start = 1; start <= rows; start += rowsPerStatement)
            {
                int end = Math.Min(rows, start + rowsPerStatement - 1);
                string values = string.Join(", ", Enumerable.Range(start, end - start + 1).Select(i => $"({i}, {SeedBalance + i}, 0)"));
                await DmlAsync(leader, db, "INSERT INTO accounts (id, balance, version) VALUES " + values);
            }

            version = leader.Database!.Schema.SchemaVersion;
        });

        await cluster.WaitForSchemaConvergenceAsync(db, version, timeout: TimeSpan.FromSeconds(30));
    }

    private static Task DdlAsync(InProcessSchemaCluster.Node node, string db, string sql) =>
        node.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: null!, database: db, sql: sql, parameters: null))
            .WaitAsync(TimeSpan.FromSeconds(180));

    private static async Task DmlAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();
        try
        {
            await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: db, sql: sql, parameters: null));
            await node.Database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<QueryResultRow>> RowsAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

            List<QueryResultRow> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(row);
            return rows;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// Runs a SELECT as an autocommit statement does: every read of it is served as of one local
    /// timestamp, with no transaction on the store.
    /// </summary>
    private static async Task<List<QueryResultRow>> AutocommitRowsAsync(InProcessSchemaCluster.Node node, string db, string sql)
    {
        KvTransaction tx = node.Database!.Transactions.BeginReadOnly();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);
        return rows;
    }

    private static async Task<List<long>> IdsAsync(InProcessSchemaCluster.Node node, string db, string sql)
        => (await RowsAsync(node, db, sql)).Select(r => r.Row["id"].LongValue).ToList();

    /// <summary>Every row of the table as this node reads it, by row id.</summary>
    private static async Task<Dictionary<ObjectIdValue, (long id, long balance)>> TableRowsAsync(InProcessSchemaCluster.Node node, string db)
        => (await RowsAsync(node, db, "SELECT id, balance FROM accounts")).ToDictionary(r => r.RowId, r => (r.Row["id"].LongValue, r.Row["balance"].LongValue));

    /// <summary>Every entry of the new index as this node's store holds it.</summary>
    private static async Task<List<(long balance, ObjectIdValue rowId)>> IndexEntriesAsync(InProcessSchemaCluster.Node node, string db)
    {
        TableIndexSchema index = node.Database!.Schema.Tables["accounts"].Indexes!.First(ix => ix.Name == "acct_balance");
        TableDescriptor table = await node.Executor.OpenTable(new OpenTableTicket(db, "accounts"));

        KvTransaction tx = await node.Database.Transactions.BeginAsync();
        try
        {
            List<(long, ObjectIdValue)> entries = [];
            await foreach ((CompositeColumnValue key, ObjectIdValue rowId, _) in table.Store.ScanIndex(tx, index.KvId, [ColumnType.Integer64], from: null, to: null, unique: false))
                entries.Add((key.Values[0].LongValue, rowId));
            return entries;
        }
        finally
        {
            await node.Database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }
}
