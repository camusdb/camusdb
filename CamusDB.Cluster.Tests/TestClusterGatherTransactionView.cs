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
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

using Kommander.Time;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A statement of an explicit transaction reads the view of that transaction on every span, also on
/// a span whose leader is another node. The view has two parts: the transaction's own uncommitted
/// writes, and one read timestamp for the whole statement at Read Committed.
///
/// <para>A span that runs on a peer reads with no transaction identity, so it returns committed rows
/// only. A transaction with uncommitted writes therefore reads every span through its own session.
/// A transaction without them sends the statement timestamp with each span, so a commit that lands
/// while the statement runs is visible on every span or on none.</para>
///
/// <para>Each row of <c>accounts</c> starts with <c>balance = 100</c>. The tests that commit move an
/// amount between two rows, so the total stays at <see cref="Total"/>.</para>
///
/// <para>The table has two spans, and the setup puts their leaders on two nodes. Two nodes therefore
/// lead one span each and read the other span through a peer, and the third node reads both spans
/// through peers.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterGatherTransactionView
{
    private const int Partitions = 2;
    private const int RowCount = 200;
    private const long StartBalance = 100;
    private const long Total = RowCount * StartBalance;

    private const string PendingWritesReason =
        "distributed=no (transaction has uncommitted writes (a peer reads committed rows only))";

    // The build side is the series: the planner knows that it has four rows, so it builds on it and
    // probes the table. Each row of the table has one match, so the join returns every row.
    private const string JoinSql =
        "SELECT r.num, r.balance FROM accounts r JOIN generate_series(0, 3) AS k ON r.bucket = k";

    // The alias makes each aggregate a partial aggregate: every remote span computes its part on its
    // leader. Without an alias the aggregate runs on the coordinator over the gathered rows.
    private const string SumSql = "SELECT SUM(balance) AS total FROM accounts";
    private const string CountSql = "SELECT COUNT(*) AS n FROM accounts";

    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger =
        sharedLoggerFactory.CreateLogger<ICamusDB>();

    private InProcessSchemaCluster? cluster;

    private string db = "";

    private string keySpace = "";

    /// <summary>The row ids in insert order: the row at index <c>i</c> has <c>num = i</c>.</summary>
    private readonly List<string> ids = new(RowCount);

    /// <summary>How many transfers the fixture committed. Each transfer uses a pair of rows of its own.</summary>
    private int transferCount;

    private InProcessSchemaCluster Cluster => cluster!;

    private InProcessSchemaCluster.RecordingFragmentTransport Transport => cluster!.FragmentTransport!;

    [OneTimeSetUp]
    public async Task SetUp()
    {
        cluster = await InProcessSchemaCluster.StartAsync(
            nodeCount: 3, partitions: Partitions,
            loggerFactory: sharedLoggerFactory, logger: logger,
            options: CamusDBOptions.Default with
            {
                KeyRangeShardingEnabled = true,
                DistributedQueryExecutionEnabled = true,
            });

        db = cluster.NextSchemaLogDatabaseName();
        await cluster.OpenDatabaseOnAllNodesAsync(db);

        await cluster.RunOnSchemaLeaderAsync(db, leader => leader.Executor.CreateTable(new CreateTableTicket(
            databaseName: db,
            tableName: "accounts",
            columns:
            [
                new ColumnInfo("id", ColumnType.Id),
                new ColumnInfo("num", ColumnType.Integer64, notNull: true),
                new ColumnInfo("balance", ColumnType.Integer64, notNull: true),
                new ColumnInfo("bucket", ColumnType.Integer64, notNull: true),
            ],
            constraints:
            [
                new ConstraintInfo(ConstraintType.PrimaryKey, "~pk",
                    [new ColumnIndexInfo("id", OrderType.Ascending)])
            ],
            ifNotExists: false
        )).WaitAsync(TimeSpan.FromSeconds(20)));

        await cluster.WaitForSchemaConvergenceAsync(db, version: 1);

        InProcessSchemaCluster.Node writer = cluster.Nodes[0];
        KvTransaction tx = await writer.Database!.Transactions.BeginAsync();

        for (int i = 0; i < RowCount; i++)
        {
            string id = ObjectIdGenerator.Generate().ToString();
            ids.Add(id);

            await InsertAsync(writer, tx, id, num: i, balance: StartBalance, bucket: i % 4);
        }

        await writer.Database.Transactions.CommitAsync(tx);

        TableDescriptor table = await cluster.Nodes[0].Database!.TableDescriptors["accounts"];
        keySpace = table.Store.RowKeySpace;

        await KeyRangeSplitHarness.SplitAtAsync(
            cluster, keySpace, KeyRangeSplitHarness.MedianRowKey(table, ids.Select(ObjectId.ToValue).ToList()));

        // A remote dispatch needs the endpoint of the span's leader, so wait until every node knows
        // the two spans and their leaders.
        await WaitForPlacementAsync(_ => true, "the placement must report two spans with known leaders");

        // The tests need both kinds of coordinator: a node that leads one span and reads the other
        // through a peer, and a node that reads both spans through peers. With one leader for both
        // spans, move the leader of the second span to another node.
        PlacementSpan[] spans = cluster.Nodes[0].Kahuna.GetPlacement(keySpace).Spans.ToArray();

        if (spans[0].LeaderEndpoint == spans[1].LeaderEndpoint)
        {
            InProcessSchemaCluster.Node from = cluster.Nodes.First(n => n.Kahuna.Raft.GetLocalEndpoint() == spans[1].LeaderEndpoint);
            InProcessSchemaCluster.Node to = cluster.Nodes.First(n => !ReferenceEquals(n, from));

            await from.Kahuna.Raft.TransferLeadershipAsync(spans[1].PartitionId, to.Kahuna.Raft.GetLocalEndpoint());
        }

        await WaitForPlacementAsync(
            placement => placement.Spans[0].LeaderEndpoint != placement.Spans[1].LeaderEndpoint,
            "the two spans must have their leaders on two nodes");

        await ClusterStatements.SeedRowCountOnAllNodesAsync(cluster, db, "accounts", RowCount);
    }

    /// <summary>
    /// Waits until each node reports the two spans of the table with known leaders and
    /// <paramref name="ready"/> holds for its placement.
    /// </summary>
    private async Task WaitForPlacementAsync(Func<TablePlacement, bool> ready, string expectation)
    {
        foreach (InProcessSchemaCluster.Node node in Cluster.Nodes)
        {
            bool reached = false;

            for (int attempt = 0; attempt < 100 && !reached; attempt++)
            {
                node.Kahuna.InvalidatePlacement(keySpace);
                TablePlacement placement = node.Kahuna.GetPlacement(keySpace);

                reached = placement.IsKeyRange
                    && placement.Spans.Count == 2
                    && placement.Spans.All(s => s.LeaderEndpoint is not null)
                    && ready(placement);

                if (!reached)
                    await Task.Delay(200);
            }

            Assert.IsTrue(reached, $"Node {node.Index}: {expectation}");
        }
    }

    [OneTimeTearDown]
    public async Task TearDown()
    {
        if (cluster is not null)
            await cluster.DisposeAsync();
    }

    [SetUp]
    public void ResetTransport()
    {
        Transport.BeforeExecute = null;
        Transport.AfterExecute = null;
        Transport.ResetExecuted();
        Transport.FailNextFragments(0);
    }

    [TearDown]
    public void RemoveTransportHooks()
    {
        Transport.BeforeExecute = null;
        Transport.AfterExecute = null;
    }

    private IReadOnlyList<PlacementSpan> SpansOn(InProcessSchemaCluster.Node node) =>
        node.Kahuna.GetPlacement(keySpace).Spans;

    private static bool IsRemote(PlacementSpan span) => !span.LeaderIsLocal && span.LeaderEndpoint is not null;

    /// <summary>The <c>num</c> of each row whose id is inside <paramref name="span"/>, in ascending order.</summary>
    private List<int> NumsIn(PlacementSpan span)
    {
        Assert.IsTrue(GatherNode.TryParseRowIdBound(span.StartKey, out ObjectIdValue? from));
        Assert.IsTrue(GatherNode.TryParseRowIdBound(span.EndKey, out ObjectIdValue? until));

        string? fromHex = from?.ToString();
        string? untilHex = until?.ToString();
        List<int> nums = [];

        for (int i = 0; i < ids.Count; i++)
        {
            if ((fromHex is null || string.CompareOrdinal(ids[i], fromHex) >= 0)
                && (untilHex is null || string.CompareOrdinal(ids[i], untilHex) < 0))
                nums.Add(i);
        }

        return nums;
    }

    /// <summary>
    /// A node and the <c>num</c> of a row whose span has its leader on another node, as that node's
    /// placement reports it. Three nodes hold two span leaders, so one node leads no span.
    /// </summary>
    private (InProcessSchemaCluster.Node Coordinator, int Num) PickRowReadThroughAPeer()
    {
        foreach (InProcessSchemaCluster.Node node in Cluster.Nodes)
        {
            foreach (PlacementSpan span in SpansOn(node))
            {
                if (IsRemote(span) && NumsIn(span) is { Count: > 0 } nums)
                    return (node, nums[0]);
            }
        }

        Assert.Fail("No node sees a span with a remote leader; the fixture cannot exercise a remote read");
        throw new InvalidOperationException();
    }

    /// <summary>A node for which the last span, where a new row id lands, has its leader on another node.</summary>
    private InProcessSchemaCluster.Node PickNodeThatReadsNewRowsThroughAPeer()
    {
        foreach (InProcessSchemaCluster.Node node in Cluster.Nodes)
        {
            if (IsRemote(SpansOn(node)[^1]))
                return node;
        }

        Assert.Fail("No node sees the last span with a remote leader");
        throw new InvalidOperationException();
    }

    private async Task InsertAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string id, long num, long balance, long bucket)
    {
        await node.Executor.Insert(new InsertTicket(
            txnState: tx, databaseName: db, tableName: "accounts",
            values: new() { new() {
                { "id", new(ColumnType.Id, id) },
                { "num", new(ColumnType.Integer64, num) },
                { "balance", new(ColumnType.Integer64, balance) },
                { "bucket", new(ColumnType.Integer64, bucket) },
            }}));
    }

    private async Task<List<QueryResultRow>> QueryInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: tx, database: db, sql: sql, parameters: null));

        return await cursor.ToListAsync();
    }

    private async Task<long> ScalarInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql) =>
        (await QueryInAsync(node, tx, sql)).Single().Row.Values.Single().LongValue;

    private async Task<List<string>> ExplainInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql)
    {
        List<QueryResultRow> rows = await QueryInAsync(node, tx, "EXPLAIN " + sql);

        return rows.SelectMany(r => r.Row.Values).Select(v => v.StrValue).OfType<string>().ToList();
    }

    private Task WriteInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql) =>
        node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, sql, null));

    /// <summary>
    /// A pessimistic Read Committed transaction whose Kahuna session is not open yet, as <c>BEGIN</c>
    /// over a client connection gives.
    /// </summary>
    private static async Task<KvTransaction> BeginAsync(InProcessSchemaCluster.Node node)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync(
            isolationLevel: CamusIsolationLevel.ReadCommitted, deferStart: true);

        Assert.AreEqual(HLCTimestamp.Zero, tx.TransactionId, "The session of a deferred transaction must be closed at begin");
        return tx;
    }

    private async Task<long> CommittedBalanceAsync(InProcessSchemaCluster.Node node, int num) =>
        (await ClusterStatements.QueryAsync(node, db, $"SELECT balance FROM accounts WHERE num = {num}")).Single()["balance"].LongValue;

    /// <summary>
    /// Asserts that the transaction's statements stay on the coordinator after its first write:
    /// <c>EXPLAIN</c> gives the reason, and no fragment ran since the last transport reset.
    /// </summary>
    private async Task AssertReadsStayLocalAsync(InProcessSchemaCluster.Node coordinator, KvTransaction tx, string sql)
    {
        Assert.AreEqual(0, Transport.ExecutedCount,
            "No span of a transaction with uncommitted writes may run on a peer: a peer reads committed rows only");

        List<string> explain = await ExplainInAsync(coordinator, tx, sql);

        CollectionAssert.Contains(explain, PendingWritesReason, "Got: " + string.Join(" | ", explain));
        Assert.IsFalse(explain.Any(v => v.Contains("gather")), "A transaction with uncommitted writes must not plan a gather");
    }

    [Test]
    public async Task ReadsAfterOwnUpdate_ReturnTheNewValue()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = PickRowReadThroughAPeer();
        long committed = await CommittedBalanceAsync(coordinator, num);
        long changed = committed + 677;
        string byNum = $"SELECT num, balance FROM accounts WHERE num = {num}";

        KvTransaction tx = await BeginAsync(coordinator);

        try
        {
            // Before the write, this node reads the row through a remote span.
            List<QueryResultRow> before = await QueryInAsync(coordinator, tx, byNum);

            Assert.AreEqual(committed, before.Single().Row["balance"].LongValue);
            Assert.Greater(Transport.ExecutedCount, 0, "A transaction with no write must read the chosen row through a remote span on this node");

            List<string> explainBefore = await ExplainInAsync(coordinator, tx, byNum);
            Assert.IsTrue(explainBefore.Any(v => v.Contains("gather")),
                "A transaction with no write must plan a gather. Got: " + string.Join(" | ", explainBefore));

            await WriteInAsync(coordinator, tx, $"UPDATE accounts SET balance = {changed} WHERE num = {num}");
            Transport.ResetExecuted();

            List<QueryResultRow> byNewValue = await QueryInAsync(
                coordinator, tx, $"SELECT num, balance FROM accounts WHERE balance = {changed}");

            Assert.AreEqual(1, byNewValue.Count, "A filter on the new value must find the row the transaction updated");
            Assert.AreEqual(num, byNewValue[0].Row["num"].LongValue);

            List<QueryResultRow> byOtherColumn = await QueryInAsync(coordinator, tx, byNum);

            Assert.AreEqual(changed, byOtherColumn.Single().Row["balance"].LongValue,
                "A filter on another column must return the value the transaction wrote");

            Assert.AreEqual(Total + 677, await ScalarInAsync(coordinator, tx, SumSql),
                "An aggregate must include the value the transaction wrote");

            await AssertReadsStayLocalAsync(coordinator, tx, byNum);
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(committed, await CommittedBalanceAsync(coordinator, num), "The rollback must leave the committed value");
    }

    [Test]
    public async Task ReadsAfterOwnInsert_ReturnTheNewRow()
    {
        InProcessSchemaCluster.Node coordinator = PickNodeThatReadsNewRowsThroughAPeer();
        const long newNum = 1_000_001;
        string byNum = $"SELECT num, balance FROM accounts WHERE num = {newNum}";

        string newId = ObjectIdGenerator.Generate().ToString();
        Assert.Greater(string.CompareOrdinal(newId, ids[^1]), 0, "A new row id must sort after every stored id, into the last span");

        KvTransaction tx = await BeginAsync(coordinator);

        try
        {
            await InsertAsync(coordinator, tx, newId, newNum, balance: 5, bucket: 0);
            Transport.ResetExecuted();

            List<QueryResultRow> inserted = await QueryInAsync(coordinator, tx, byNum);

            Assert.AreEqual(1, inserted.Count, "The transaction must read the row it inserted");
            Assert.AreEqual(5, inserted[0].Row["balance"].LongValue);

            Assert.AreEqual(RowCount + 1, await ScalarInAsync(coordinator, tx, CountSql),
                "An aggregate must count the row the transaction inserted");

            await AssertReadsStayLocalAsync(coordinator, tx, byNum);
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(0, (await ClusterStatements.QueryAsync(coordinator, db, byNum)).Count, "The rollback must leave no row");
    }

    [Test]
    public async Task ReadsAfterOwnDelete_DoNotReturnTheRow()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = PickRowReadThroughAPeer();
        long committed = await CommittedBalanceAsync(coordinator, num);
        string byNum = $"SELECT num, balance FROM accounts WHERE num = {num}";

        KvTransaction tx = await BeginAsync(coordinator);

        try
        {
            await WriteInAsync(coordinator, tx, $"DELETE FROM accounts WHERE num = {num}");
            Transport.ResetExecuted();

            Assert.AreEqual(0, (await QueryInAsync(coordinator, tx, byNum)).Count,
                "The transaction must not read the row it deleted");

            Assert.AreEqual(RowCount - 1, await ScalarInAsync(coordinator, tx, CountSql),
                "An aggregate must not count the row the transaction deleted");

            await AssertReadsStayLocalAsync(coordinator, tx, byNum);
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(committed, await CommittedBalanceAsync(coordinator, num), "The rollback must leave the row");
    }

    [Test]
    public async Task BroadcastJoinAfterOwnUpdate_ReturnsTheNewValue()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = PickRowReadThroughAPeer();
        long committed = await CommittedBalanceAsync(coordinator, num);
        long changed = committed + 677;

        KvTransaction tx = await BeginAsync(coordinator);

        try
        {
            // Before the write, the join runs as a broadcast probe on this node.
            Assert.AreEqual(RowCount, (await QueryInAsync(coordinator, tx, JoinSql)).Count);
            Assert.Greater(Transport.ExecutedJoinCount, 0,
                "A transaction with no write must run this join as a broadcast probe on this node");

            await WriteInAsync(coordinator, tx, $"UPDATE accounts SET balance = {changed} WHERE num = {num}");
            Transport.ResetExecuted();

            List<QueryResultRow> joined = await QueryInAsync(coordinator, tx, JoinSql);

            Assert.AreEqual(RowCount, joined.Count);
            Assert.AreEqual(changed, joined.Single(r => r.Row["num"].LongValue == num).Row["balance"].LongValue,
                "The probe side of the join must return the value the transaction wrote");
            Assert.AreEqual(0, Transport.ExecutedCount,
                "No probe span of a transaction with uncommitted writes may run on a peer");
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(committed, await CommittedBalanceAsync(coordinator, num), "The rollback must leave the committed value");
    }

    /// <summary>
    /// One statement of a Read Committed transaction reads two spans while a transfer between a row of
    /// each span commits. The statement must return both rows as they were before the transfer, or
    /// both as they are after it.
    ///
    /// <para>The transfer commits at a fixed point of the statement: after every other span was read,
    /// and before the last remote span is read. On a node that leads one of the two spans, the local
    /// span is the other span: it reads at the statement timestamp, which is before the transfer. On
    /// a node that leads no span, the first remote span ends before the transfer starts. A span that
    /// reads the latest committed value, and not the value at the statement timestamp, therefore
    /// returns one row from after the transfer next to one row from before it.</para>
    /// </summary>
    /// <param name="shape">The name of the statement shape, for the assertion messages.</param>
    /// <param name="remoteSpans">How many of the two spans the coordinator reads through a peer: 1 or 2.</param>
    /// <param name="sqlFor">The statement, from the <c>num</c> of the two rows of the transfer.</param>
    /// <param name="assertOneView">Asserts that the rows of the statement are of one view.</param>
    private async Task AssertStatementReadsOneViewAsync(
        string shape, int remoteSpans, Func<int, int, string> sqlFor, Action<List<QueryResultRow>, Transfer> assertOneView)
    {
        InProcessSchemaCluster.Node? picked =
            Cluster.Nodes.FirstOrDefault(n => SpansOn(n).Count == 2 && SpansOn(n).Count(IsRemote) == remoteSpans);

        Assert.IsNotNull(picked, $"{shape}: no node reads exactly {remoteSpans} of the two spans through a peer");

        InProcessSchemaCluster.Node coordinator = picked!;
        IReadOnlyList<PlacementSpan> spans = SpansOn(coordinator);

        // A pair of rows no other transfer used, one in each span.
        int pair = transferCount++;
        int from = NumsIn(spans[0])[pair];
        int to = NumsIn(spans[1])[pair];
        const long amount = 50;

        long fromBefore = await CommittedBalanceAsync(coordinator, from);
        long toBefore = await CommittedBalanceAsync(coordinator, to);

        InProcessSchemaCluster.Node other = Cluster.Nodes.First(n => n.Index != coordinator.Index);

        int started = 0, finished = 0, transfers = 0;
        TaskCompletionSource othersRead = new(TaskCreationOptions.RunContinuationsAsynchronously);

        if (remoteSpans == 1)
            othersRead.SetResult();

        Transport.AfterExecute = _ =>
        {
            if (Interlocked.Increment(ref finished) == remoteSpans - 1)
                othersRead.TrySetResult();
        };

        Transport.BeforeExecute = async _ =>
        {
            if (Interlocked.Increment(ref started) != remoteSpans)
                return;

            await othersRead.Task.WaitAsync(TimeSpan.FromSeconds(30));

            KvTransaction transfer = await other.Database!.Transactions.BeginAsync();

            try
            {
                await WriteInAsync(other, transfer, $"UPDATE accounts SET balance = balance - {amount} WHERE num = {from}");
                await WriteInAsync(other, transfer, $"UPDATE accounts SET balance = balance + {amount} WHERE num = {to}");
                await other.Database.Transactions.CommitAsync(transfer);
                Interlocked.Increment(ref transfers);
            }
            finally
            {
                await other.Database.Transactions.RollbackIfNotCompletedAsync(transfer);
            }
        };

        KvTransaction tx = await BeginAsync(coordinator);

        try
        {
            // The reads of the committed balances above ran fragments of their own.
            Transport.ResetExecuted();

            List<QueryResultRow> rows = await QueryInAsync(coordinator, tx, sqlFor(from, to));

            Assert.AreEqual(remoteSpans, Transport.ExecutedCount, $"{shape}: each remote span must run as one fragment");
            Assert.AreEqual(1, transfers, $"{shape}: the transfer must commit while the statement runs");

            assertOneView(rows, new Transfer(shape, from, to, fromBefore, toBefore, amount));
        }
        finally
        {
            Transport.BeforeExecute = null;
            Transport.AfterExecute = null;
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }

        Assert.AreEqual(fromBefore - amount, await CommittedBalanceAsync(coordinator, from), $"{shape}: the transfer must stand");
        Assert.AreEqual(toBefore + amount, await CommittedBalanceAsync(coordinator, to), $"{shape}: the transfer must stand");
    }

    /// <summary>The two rows of a transfer, their balances before it, and the amount it moves.</summary>
    private sealed record Transfer(string Shape, int From, int To, long FromBefore, long ToBefore, long Amount);

    /// <summary>Asserts that <paramref name="rows"/> hold both rows of the transfer as they were before it, or both as they are after it.</summary>
    private static void AssertBothRowsAreOfOneView(List<QueryResultRow> rows, Transfer transfer)
    {
        (long From, long To) seen =
            (rows.Single(r => r.Row["num"].LongValue == transfer.From).Row["balance"].LongValue,
             rows.Single(r => r.Row["num"].LongValue == transfer.To).Row["balance"].LongValue);

        Assert.That(seen,
            Is.EqualTo((transfer.FromBefore, transfer.ToBefore))
                .Or.EqualTo((transfer.FromBefore - transfer.Amount, transfer.ToBefore + transfer.Amount)),
            $"{transfer.Shape}: the statement must read both rows before the transfer, or both after it");
    }

    // remoteSpans = 1: the coordinator leads one span and reads the other through a peer.
    // remoteSpans = 2: the coordinator reads both spans through peers.

    [TestCase(1)]
    [TestCase(2)]
    public Task GatheredScan_ReadsOneViewWhileATransferCommits(int remoteSpans) =>
        AssertStatementReadsOneViewAsync(
            "scan", remoteSpans,
            (from, to) => $"SELECT num, balance FROM accounts WHERE num = {from} OR num = {to}",
            AssertBothRowsAreOfOneView);

    [TestCase(1)]
    [TestCase(2)]
    public Task GatheredGroupedAggregate_ReadsOneViewWhileATransferCommits(int remoteSpans) =>
        AssertStatementReadsOneViewAsync(
            "grouped aggregate", remoteSpans,
            // One group for each of the two rows: the sum of a group is the balance of its row.
            (from, to) => $"SELECT num, SUM(balance) AS balance FROM accounts WHERE num = {from} OR num = {to} GROUP BY num",
            AssertBothRowsAreOfOneView);

    [TestCase(1)]
    [TestCase(2)]
    public Task GatheredSum_IsTheTotalWhileATransferCommits(int remoteSpans) =>
        AssertStatementReadsOneViewAsync(
            "sum", remoteSpans,
            (_, _) => SumSql,
            // The transfer keeps the total, so a sum over one view is the total before it and after it.
            (rows, transfer) => Assert.AreEqual(Total, rows.Single().Row.Values.Single().LongValue,
                $"{transfer.Shape}: the sum must be the total, because the transfer moves an amount between two rows"));

    [TestCase(1)]
    [TestCase(2)]
    public Task BroadcastJoin_ReadsOneViewWhileATransferCommits(int remoteSpans) =>
        AssertStatementReadsOneViewAsync("join", remoteSpans, (_, _) => JoinSql, AssertBothRowsAreOfOneView);

    /// <summary>
    /// The rows of a statement whose dependencies are collected all come through this node. A peer returns
    /// rows and no record of what it read, so a result with rows of a peer would have an unknown dependency.
    /// The nested shapes plan on their own, and each plan must find the collector.
    /// </summary>
    [TestCase("SELECT num, balance FROM accounts WHERE num >= 50 AND num < 150")]
    [TestCase(SumSql)]
    [TestCase("SELECT bucket, SUM(balance) AS total FROM accounts GROUP BY bucket")]
    [TestCase(JoinSql)]
    [TestCase("SELECT d.num FROM (SELECT num FROM accounts WHERE num >= 50 LIMIT 500) AS d")]
    [TestCase("SELECT d.total FROM (SELECT SUM(balance) AS total FROM accounts) AS d")]
    [TestCase("SELECT num FROM accounts WHERE num = (SELECT MAX(num) AS m FROM accounts WHERE num < 77)")]
    [TestCase("WITH c AS (SELECT num FROM accounts WHERE num < 20) SELECT num FROM c")]
    [TestCase("SELECT num FROM accounts WHERE num < 10 UNION ALL SELECT num FROM accounts WHERE num >= 190")]
    public async Task AStatementWithADependencyCollector_ReadsEverySpanOnItsOwnNode(string sql)
    {
        (InProcessSchemaCluster.Node coordinator, _) = PickRowReadThroughAPeer();
        TableDescriptor table = await coordinator.Database!.TableDescriptors["accounts"];

        List<string> expected = Render(await QueryInAsync(coordinator, coordinator.Database.Transactions.BeginReadOnly(), sql));
        Assert.Greater(Transport.ExecutedCount, 0, "Without a collector the statement must read a span through a peer");

        Transport.ResetExecuted();
        KvTransaction tx = coordinator.Database.Transactions.BeginReadOnly();
        QueryDependencyCollector collector = new(new CachePublishGate(), tx.ReadTimestamp, coordinator.Database.Options);
        tx.BeginDependencyCapture(collector);

        List<string> collected = Render(await QueryInAsync(coordinator, tx, sql));

        CollectionAssert.AreEquivalent(expected, collected);
        Assert.AreEqual(0, Transport.ExecutedCount, "A statement with a collector must send no fragment");
        Assert.IsTrue(collector.HasTouched(table.Store));
        Assert.IsNull(collector.UnrecordedRead);
    }

    private static List<string> Render(List<QueryResultRow> rows) => rows
        .Select(row => string.Join(", ", row.Row.OrderBy(cell => cell.Key, StringComparer.Ordinal).Select(cell => $"{cell.Key}={cell.Value}")))
        .ToList();
}
