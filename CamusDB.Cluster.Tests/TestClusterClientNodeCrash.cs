/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;
using static CamusDB.Tests.Cluster.ClusterStatements;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A client node runs an open transaction whose storage session lives on another node, and the client node
/// crashes. The session node is alive and can not tell, so before the client lease it kept the session and its
/// locks until the transaction lifetime (an hour), and every write to the rows failed. With the lease, the
/// session node rolls the session back once the renewals of the client node stop, and a write through a live
/// node succeeds within 30 s. Meanwhile <c>SHOW CLUSTER TRANSACTIONS</c> lists the session as having no client
/// node, and <c>KILL TRANSACTION</c> ends it at once.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestClusterClientNodeCrash
{
    private static readonly TimeSpan FreedWithin = TimeSpan.FromSeconds(30);

    private static readonly TimeSpan StatementLimit = TimeSpan.FromSeconds(30);

    private static readonly string[] Seed =
    [
        "CREATE TABLE wallets (id int64 PRIMARY KEY, currency string, balance int64)",
        "INSERT INTO wallets (id, currency, balance) VALUES (1, 'gold', 100), (2, 'gold', 100), (3, 'silver', 100), (4, 'gold', 100)",
    ];

    /// <summary>
    /// <c>Client</c> runs the transaction and crashes. <c>SessionNode</c> leads every partition, so it holds the
    /// storage session of the transaction. <c>Writer</c> is the third node.
    /// </summary>
    private sealed record Scenario(
        InProcessSchemaCluster Cluster,
        string Db,
        InProcessSchemaCluster.Node Client,
        InProcessSchemaCluster.Node SessionNode,
        InProcessSchemaCluster.Node Writer);

    private static Task<InProcessSchemaCluster> StartClusterAsync(int leaseMs) =>
        InProcessSchemaCluster.StartAsync(
            nodeCount: 3,
            partitions: 3,
            wireLeaderForwarder: true,
            options: CamusDBOptions.Default with { TransactionClientLeaseMs = leaseMs });

    private static async Task<Scenario> PrepareAsync(InProcessSchemaCluster cluster)
    {
        string db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        InProcessSchemaCluster.Node leader = await cluster.WaitForSchemaLeaderNodeAsync(db);

        foreach (string sql in Seed)
            await AutocommitAsync(leader, db, sql, ddl: !sql.StartsWith("INSERT", StringComparison.Ordinal));

        leader = await cluster.WaitForSchemaLeaderNodeAsync(db);
        await cluster.WaitForSchemaConvergenceAsync(db, leader.Database!.Schema.SchemaVersion);

        InProcessSchemaCluster.Node sessionNode = leader;
        InProcessSchemaCluster.Node[] others = [.. cluster.Nodes.Where(n => n.Index != sessionNode.Index)];
        string sessionEndpoint = sessionNode.Kahuna.Raft.GetLocalEndpoint();

        // Every partition is led by the session node, so the session of a transaction that the client node runs
        // lives there, whichever partition its coordinator key hashes to.
        foreach (Kommander.System.RaftPartitionRange range in sessionNode.Kahuna.Raft.GetPartitionMap())
        {
            Stopwatch waited = Stopwatch.StartNew();
            while (!await sessionNode.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
            {
                Assert.That(waited.Elapsed, Is.LessThan(TimeSpan.FromSeconds(30)), $"partition {range.PartitionId} did not move");

                foreach (InProcessSchemaCluster.Node other in others)
                {
                    if (await other.Kahuna.Raft.AmILeaderQuick(range.PartitionId))
                        await other.Kahuna.Raft.TransferLeadershipAsync(range.PartitionId, sessionEndpoint);
                }

                await Task.Delay(200);
            }
        }

        return new Scenario(cluster, db, Client: others[0], SessionNode: sessionNode, Writer: others[1]);
    }

    /// <summary>
    /// Begins a transaction on the client node as a client's <c>BEGIN</c> does (the session starts at the first
    /// statement, anchored to the table it touches) and runs <paramref name="update"/> in it, then checks that the
    /// session lives on the session node and that the update's locks refuse a writer on another node.
    /// </summary>
    private static async Task<KvTransaction> HoldRowsAsync(Scenario scenario, string update, string contender)
    {
        KvTransaction tx = await scenario.Client.Database!.Transactions.BeginAsync(deferStart: true);
        tx.MarkSessionOwned();
        await Write(scenario.Client, tx, scenario.Db, update);

        Assert.That(
            scenario.SessionNode.Kahuna.Kahuna.GetLocalTransactionSessions().Any(s => s.TransactionId == tx.TransactionId),
            Is.True,
            "the session of the transaction must live on the session node, not on the client node");

        Assert.That(
            async () => await AutocommitAsync(scenario.Writer, scenario.Db, contender, ddl: false).WaitAsync(StatementLimit),
            Throws.InstanceOf<CamusDBException>(),
            "the open transaction's locks must refuse another writer before the crash");

        return tx;
    }

    /// <summary>
    /// True when the row names the scenario's database: by name when the session node's registry knows it, and by
    /// its id otherwise (a database of the test cluster is opened on each node without a registry entry).
    /// </summary>
    private static bool NamesTheDatabase(Scenario scenario, Dictionary<string, ColumnValue> row) =>
        row["database_name"].StrValue is { } name && (name == scenario.Db || name == scenario.SessionNode.Database!.Id);

    /// <summary>The rows of <c>SHOW CLUSTER TRANSACTIONS</c> on <paramref name="node"/> for sessions with no client node.</summary>
    private static async Task<List<Dictionary<string, ColumnValue>>> SessionsWithoutClientAsync(InProcessSchemaCluster.Node node)
    {
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) =
            await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(null!, "", "SHOW CLUSTER TRANSACTIONS", null));

        List<Dictionary<string, ColumnValue>> rows = [];
        await foreach (QueryResultRow row in cursor)
        {
            if (row.Row.TryGetValue("state", out ColumnValue? state) && state.StrValue == TransactionActivityStates.NoClient)
                rows.Add(new Dictionary<string, ColumnValue>(row.Row));
        }

        return rows;
    }

    /// <summary>
    /// Runs <paramref name="contender"/> on the writer node until it commits, and returns how long that took. On
    /// each refusal it also lists the sessions with no client node on the session node, and reports whether the
    /// crashed transaction's session was listed before the write went through.
    /// </summary>
    private static async Task<(TimeSpan Freed, bool Listed)> WriteUntilFreedAsync(Scenario scenario, string contender)
    {
        string clientEndpoint = scenario.Client.Kahuna.Raft.GetLocalEndpoint();
        Stopwatch timer = Stopwatch.StartNew();
        bool listed = false;

        while (true)
        {
            try
            {
                await AutocommitAsync(scenario.Writer, scenario.Db, contender, ddl: false).WaitAsync(StatementLimit);
                return (timer.Elapsed, listed);
            }
            catch (Exception ex) when (ex is CamusDBException or TimeoutException && timer.Elapsed < FreedWithin + TimeSpan.FromSeconds(10))
            {
                foreach (Dictionary<string, ColumnValue> row in await SessionsWithoutClientAsync(scenario.SessionNode))
                {
                    if (row["client_address"].StrValue == clientEndpoint && NamesTheDatabase(scenario, row))
                        listed = true;
                }

                await TestContext.Progress.WriteLineAsync($"{timer.ElapsedMilliseconds} ms: {ex.GetType().Name} {ex.Message}");
                await Task.Delay(250);
            }
        }
    }

    [TestCase("UPDATE wallets SET balance = balance + 5000 WHERE id = 1", "UPDATE wallets SET balance = balance + 1 WHERE id = 1", TestName = "PointUpdate")]
    [TestCase("UPDATE wallets SET balance = balance + 5000 WHERE currency = 'gold'", "UPDATE wallets SET balance = balance + 1 WHERE currency = 'gold'", TestName = "ScanUpdate")]
    public async Task UpdateOfACrashedClientNode_FreesItsRowsWithin30Seconds(string update, string contender)
    {
        await using InProcessSchemaCluster cluster = await StartClusterAsync(leaseMs: 10_000);
        Scenario scenario = await PrepareAsync(cluster);

        KvTransaction tx = await HoldRowsAsync(scenario, update, contender);

        await cluster.KillNodeAsync(scenario.Client.Index);

        (TimeSpan freed, bool listed) = await WriteUntilFreedAsync(scenario, contender);
        await TestContext.Progress.WriteLineAsync($"the rows were free {freed.TotalMilliseconds:F0} ms after the crash");

        Assert.That(freed, Is.LessThan(FreedWithin));
        Assert.That(listed, Is.True, "SHOW CLUSTER TRANSACTIONS did not list the session while it held the rows");
        Assert.That(
            scenario.SessionNode.Kahuna.Kahuna.GetLocalTransactionSessions().Any(s => s.TransactionId == tx.TransactionId),
            Is.False);

        // The crashed transaction committed nothing: only the writer's increment is there.
        List<Dictionary<string, ColumnValue>> rows = await QueryAsync(scenario.Writer, scenario.Db, "SELECT balance FROM wallets WHERE id = 1");
        Assert.That(rows.Single()["balance"].LongValue, Is.EqualTo(101));
    }

    /// <summary>
    /// With a lease long enough that the session node would hold the rows for a minute, an operator finds the
    /// session in <c>SHOW CLUSTER TRANSACTIONS</c> and ends it with <c>KILL TRANSACTION</c> on the node that holds
    /// it (the test cluster has no activity transport between nodes); the rows are free at once.
    /// </summary>
    [Test]
    public async Task KillTransaction_EndsTheSessionOfACrashedClientNode()
    {
        const int leaseMs = 60_000;

        await using InProcessSchemaCluster cluster = await StartClusterAsync(leaseMs);
        Scenario scenario = await PrepareAsync(cluster);

        const string update = "UPDATE wallets SET balance = balance + 5000 WHERE id = 2";
        const string contender = "UPDATE wallets SET balance = balance + 1 WHERE id = 2";

        await HoldRowsAsync(scenario, update, contender);
        await cluster.KillNodeAsync(scenario.Client.Index);

        string clientEndpoint = scenario.Client.Kahuna.Raft.GetLocalEndpoint();
        Stopwatch timer = Stopwatch.StartNew();
        Dictionary<string, ColumnValue>? row = null;

        // Listed once two renewals are missed: half the lease.
        while (row is null)
        {
            Assert.That(timer.Elapsed, Is.LessThan(TimeSpan.FromMilliseconds(leaseMs * 0.9)), "the session was not listed");

            row = (await SessionsWithoutClientAsync(scenario.SessionNode))
                .FirstOrDefault(r => r["client_address"].StrValue == clientEndpoint);

            if (row is null)
                await Task.Delay(500);
        }

        Assert.That(NamesTheDatabase(scenario, row), Is.True, $"database_name is '{row["database_name"].StrValue}'");
        Assert.That(row["transport"].StrValue, Is.EqualTo("storage"));

        string id = row["transaction_id"].StrValue!;
        await scenario.SessionNode.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", $"KILL TRANSACTION '{id}'", null));

        Stopwatch freed = Stopwatch.StartNew();
        await AutocommitAsync(scenario.Writer, scenario.Db, contender, ddl: false).WaitAsync(StatementLimit);
        Assert.That(freed.Elapsed, Is.LessThan(TimeSpan.FromSeconds(5)));
        Assert.That(timer.Elapsed, Is.LessThan(TimeSpan.FromMilliseconds(leaseMs)), "the lease, not the kill, freed the rows");

        Assert.That(await SessionsWithoutClientAsync(scenario.SessionNode), Is.Empty);
    }
}
