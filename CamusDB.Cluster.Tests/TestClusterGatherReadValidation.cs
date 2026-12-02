/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;
using Microsoft.Extensions.Logging;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.Cluster;

/// <summary>
/// A transaction that validates its reads at commit must read every row through its own coordinator
/// session, also in its first statement. An explicit transaction opens its session on the first read,
/// so the planner and the broadcast join gate decide before the session exists. A span that runs on a
/// peer reads with no transaction identity, and the commit does not check the rows it returns.
///
/// <para>Each test starts a deferred transaction, as <c>BEGIN</c> over a client connection does, and
/// makes the statement under test the first one. The coordinator node and the row are chosen so that
/// the row's span has its leader on another node: a pessimistic transaction reads that row through a
/// remote fragment, which each test first proves on the same node.</para>
/// </summary>
[TestFixture]
public sealed class TestClusterGatherReadValidation
{
    private const int Partitions = 2;
    private const int RowCount = 200;

    private const string ScanSql = "SELECT id, num, ratio FROM readings WHERE num = ";

    private const string ValidatesReadsReason =
        "distributed=no (transaction folds reads (optimistic read-set needs one session stream))";

    private static readonly ILoggerFactory sharedLoggerFactory = LoggerFactory.Create(builder =>
        builder.AddFilter("Camus", LogLevel.Warning).AddConsole());

    private static readonly ILogger<ICamusDB> logger =
        sharedLoggerFactory.CreateLogger<ICamusDB>();

    private InProcessSchemaCluster? cluster;

    private string db = "";

    /// <summary>The row ids in insert order: the row at index <c>i</c> has <c>num = i</c>.</summary>
    private readonly List<string> ids = new(RowCount);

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
            tableName: "readings",
            columns:
            [
                new ColumnInfo("id", ColumnType.Id),
                new ColumnInfo("num", ColumnType.Integer64, notNull: true),
                new ColumnInfo("ratio", ColumnType.Float64, notNull: true),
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

            await writer.Executor.Insert(new InsertTicket(
                txnState: tx, databaseName: db, tableName: "readings",
                values: new() { new() {
                    { "id", new(ColumnType.Id, id) },
                    { "num", new(ColumnType.Integer64, (long)i) },
                    { "ratio", new(ColumnType.Float64, i * 0.1) },
                    { "bucket", new(ColumnType.Integer64, (long)(i % 4)) },
                }}));
        }

        await writer.Database.Transactions.CommitAsync(tx);

        TableDescriptor table = await cluster.Nodes[0].Database!.TableDescriptors["readings"];
        string keySpace = table.Store.RowKeySpace;

        await KeyRangeSplitHarness.SplitAtAsync(
            cluster, keySpace, KeyRangeSplitHarness.MedianRowKey(table, ids.Select(ObjectId.ToValue).ToList()));

        // A remote dispatch needs the endpoint of the span's leader, so wait until every node knows
        // the two spans and their leaders.
        foreach (InProcessSchemaCluster.Node node in cluster.Nodes)
        {
            TablePlacement? placement = null;

            for (int attempt = 0; attempt < 100; attempt++)
            {
                node.Kahuna.InvalidatePlacement(keySpace);
                placement = node.Kahuna.GetPlacement(keySpace);

                if (placement.IsKeyRange && placement.Spans.Count >= 2 && placement.Spans.All(s => s.LeaderEndpoint is not null))
                    break;

                await Task.Delay(200);
            }

            Assert.IsTrue(
                placement!.IsKeyRange && placement.Spans.Count >= 2 && placement.Spans.All(s => s.LeaderEndpoint is not null),
                $"Node {node.Index}: the placement must report two spans with known leaders");
        }

        await ClusterStatements.SeedRowCountOnAllNodesAsync(cluster, db, "readings", RowCount);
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
        Transport.ResetExecuted();
        Transport.FailNextFragments(0);
    }

    /// <summary>
    /// A node and the <c>num</c> of a row whose span has its leader on another node, as that node's
    /// placement reports it. Three nodes hold two span leaders, so one node leads no span.
    /// </summary>
    private async Task<(InProcessSchemaCluster.Node Coordinator, int Num)> PickRowReadThroughAPeerAsync()
    {
        TableDescriptor table = await Cluster.Nodes[0].Database!.TableDescriptors["readings"];
        string keySpace = table.Store.RowKeySpace;

        foreach (InProcessSchemaCluster.Node node in Cluster.Nodes)
        {
            foreach (PlacementSpan span in node.Kahuna.GetPlacement(keySpace).Spans)
            {
                if (span.LeaderIsLocal || span.LeaderEndpoint is null)
                    continue;

                Assert.IsTrue(GatherNode.TryParseRowIdBound(span.StartKey, out ObjectIdValue? from));
                Assert.IsTrue(GatherNode.TryParseRowIdBound(span.EndKey, out ObjectIdValue? until));

                string? fromHex = from?.ToString();
                string? untilHex = until?.ToString();

                for (int i = 0; i < ids.Count; i++)
                {
                    if ((fromHex is null || string.CompareOrdinal(ids[i], fromHex) >= 0)
                        && (untilHex is null || string.CompareOrdinal(ids[i], untilHex) < 0))
                        return (node, i);
                }
            }
        }

        Assert.Fail("No node sees a span with a remote leader; the fixture cannot exercise a remote read");
        throw new InvalidOperationException();
    }

    private async Task<List<QueryResultRow>> QueryInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await node.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: tx, database: db, sql: sql, parameters: null));

        return await cursor.ToListAsync();
    }

    private async Task<List<string>> ExplainInAsync(InProcessSchemaCluster.Node node, KvTransaction tx, string sql)
    {
        List<QueryResultRow> rows = await QueryInAsync(node, tx, "EXPLAIN " + sql);

        return rows.SelectMany(r => r.Row.Values).Select(v => v.StrValue).OfType<string>().ToList();
    }

    /// <summary>A transaction whose Kahuna session is not open yet, as <c>BEGIN</c> over a client connection gives.</summary>
    private static async Task<KvTransaction> BeginDeferredAsync(
        InProcessSchemaCluster.Node node,
        KeyValueTransactionLocking? locking = null,
        ReadValidation? readValidation = null)
    {
        KvTransaction tx = await node.Database!.Transactions.BeginAsync(
            isolationLevel: CamusIsolationLevel.ReadCommitted,
            locking: locking,
            readValidation: readValidation,
            deferStart: true);

        Assert.AreEqual(HLCTimestamp.Zero, tx.TransactionId, "The session of a deferred transaction must be closed at begin");
        return tx;
    }

    /// <summary>
    /// Runs <paramref name="sql"/> as the first statement of a deferred pessimistic transaction and
    /// returns how many fragments ran on a peer. It proves that the statement is one a transaction
    /// without read validation distributes on this node, so a run with no fragment is the effect of
    /// the transaction and not of the statement or the placement.
    /// </summary>
    private async Task<int> RemoteFragmentsOfPessimisticRunAsync(InProcessSchemaCluster.Node node, string sql, int expectedRows)
    {
        KvTransaction tx = await BeginDeferredAsync(node);

        try
        {
            Transport.ResetExecuted();
            Assert.AreEqual(expectedRows, (await QueryInAsync(node, tx, sql)).Count);
            return Transport.ExecutedCount;
        }
        finally
        {
            await node.Database!.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// Transaction A (deferred, optimistic, Read Committed) runs <paramref name="sql"/> as its first
    /// statement, and the result holds the row <c>num = <paramref name="num"/></c>. Another transaction
    /// changes that row and commits. A then writes a different row, with a value computed from the row
    /// it read, and commits. A holds no lock on the row it read, so only the read set can refuse the
    /// commit.
    /// </summary>
    private async Task AssertFirstReadIsValidatedAtCommitAsync(
        InProcessSchemaCluster.Node coordinator, string sql, int num, int expectedRows, long newNum)
    {
        KvTransaction a = await BeginDeferredAsync(coordinator, KeyValueTransactionLocking.Optimistic);

        try
        {
            Transport.ResetExecuted();

            List<QueryResultRow> read = await QueryInAsync(coordinator, a, sql);

            Assert.AreEqual(expectedRows, read.Count);

            QueryResultRow observed = read.Single(r => r.Row["num"].LongValue == num);
            Assert.AreEqual(0, Transport.ExecutedCount,
                "No span of a transaction that validates its reads may run on a peer: a peer reads with no transaction identity");
            Assert.AreNotEqual(HLCTimestamp.Zero, a.TransactionId, "The read must open the session");

            InProcessSchemaCluster.Node other = Cluster.Nodes.First(n => n.Index != coordinator.Index);
            string changedRatio = (5000.5 + newNum).ToString("0.0", CultureInfo.InvariantCulture);

            await ClusterStatements.AutocommitAsync(
                other, db, $"UPDATE readings SET ratio = {changedRatio} WHERE num = {num}", ddl: false);

            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () =>
            {
                await coordinator.Executor.Insert(new InsertTicket(
                    txnState: a, databaseName: db, tableName: "readings",
                    values: new() { new() {
                        { "id", new(ColumnType.Id, ObjectIdGenerator.Generate().ToString()) },
                        { "num", new(ColumnType.Integer64, newNum) },
                        { "ratio", new(ColumnType.Float64, observed.Row["ratio"].FloatValue + 1) },
                        { "bucket", new(ColumnType.Integer64, 0L) },
                    }}));

                await coordinator.Database!.Transactions.CommitAsync(a);
            }, "The row A read changed before A committed, so the commit must be refused");

            Assert.That(refused!.Code,
                Is.AnyOf(CamusDBErrorCodes.TransactionConflict, CamusDBErrorCodes.TransactionMustRetry),
                "The refusal must be a retryable conflict. Message: " + refused.Message);
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(a);
        }

        // The write of A is not visible, and the change of the other transaction is.
        List<Dictionary<string, ColumnValue>> written =
            await ClusterStatements.QueryAsync(coordinator, db, $"SELECT id FROM readings WHERE num = {newNum}");
        Assert.AreEqual(0, written.Count, "The refused transaction must leave no row");

        List<Dictionary<string, ColumnValue>> changed =
            await ClusterStatements.QueryAsync(coordinator, db, ScanSql + num);
        Assert.AreEqual(5000.5 + newNum, changed.Single()["ratio"].FloatValue, 1e-9, "The other transaction's change must stand");
    }

    [Test]
    public async Task FirstScanOfDeferredTransaction_IsDistributedOnlyWithoutReadValidation()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = await PickRowReadThroughAPeerAsync();
        string sql = ScanSql + num;

        // The client form: BEGIN, then SET TRANSACTION LOCKING OPTIMISTIC, then the statement.
        KvTransaction optimistic = await BeginDeferredAsync(coordinator);

        try
        {
            await coordinator.Executor.ExecuteNonSQLQuery(
                new ExecuteSQLTicket(optimistic, db, "SET TRANSACTION LOCKING OPTIMISTIC", null));

            Assert.AreEqual(HLCTimestamp.Zero, optimistic.TransactionId, "SET TRANSACTION must not open the session");

            List<string> explain = await ExplainInAsync(coordinator, optimistic, sql);

            CollectionAssert.Contains(explain, ValidatesReadsReason, "Got: " + string.Join(" | ", explain));
            Assert.IsFalse(explain.Any(v => v.Contains("gather")), "An optimistic transaction must not plan a gather");
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(optimistic);
        }

        KvTransaction validating = await BeginDeferredAsync(coordinator, readValidation: ReadValidation.TrackAndValidate);

        try
        {
            List<string> explain = await ExplainInAsync(coordinator, validating, sql);

            CollectionAssert.Contains(explain, ValidatesReadsReason, "Got: " + string.Join(" | ", explain));
            Assert.IsFalse(explain.Any(v => v.Contains("gather")), "A transaction with read validation must not plan a gather");
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(validating);
        }

        // A transaction that does not validate its reads keeps the gather.
        KvTransaction pessimistic = await BeginDeferredAsync(coordinator);

        try
        {
            List<string> explain = await ExplainInAsync(coordinator, pessimistic, sql);

            Assert.IsTrue(explain.Any(v => v.Contains("gather")),
                "A pessimistic transaction must plan a gather. Got: " + string.Join(" | ", explain));
            CollectionAssert.Contains(explain, "distributed=yes", "Got: " + string.Join(" | ", explain));
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(pessimistic);
        }
    }

    [Test]
    public async Task FirstScanOfDeferredOptimisticTransaction_IsValidatedAtCommit()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = await PickRowReadThroughAPeerAsync();
        string sql = ScanSql + num;

        Assert.Greater(await RemoteFragmentsOfPessimisticRunAsync(coordinator, sql, expectedRows: 1), 0,
            "A pessimistic transaction must read the chosen row through a remote span on this node");

        await AssertFirstReadIsValidatedAtCommitAsync(coordinator, sql, num, expectedRows: 1, newNum: 1_000_001);
    }

    [Test]
    public async Task FirstBroadcastJoinOfDeferredOptimisticTransaction_IsValidatedAtCommit()
    {
        (InProcessSchemaCluster.Node coordinator, int num) = await PickRowReadThroughAPeerAsync();

        // The build side is the series: the planner knows that it has four rows, so it builds on it and
        // probes the 200 rows of the table. The series reads no table, so the session is still closed
        // when the join decides between a broadcast probe and a local one. Each row of the table has one
        // match, so the join returns every row.
        const string sql =
            "SELECT r.id, r.num, r.ratio FROM readings r JOIN generate_series(0, 3) AS k ON r.bucket = k";

        KvTransaction control = await BeginDeferredAsync(coordinator);

        try
        {
            Transport.ResetExecuted();
            Assert.AreEqual(RowCount, (await QueryInAsync(coordinator, control, sql)).Count);
            Assert.Greater(Transport.ExecutedJoinCount, 0,
                "A pessimistic transaction must run this join as a broadcast probe on this node");
        }
        finally
        {
            await coordinator.Database!.Transactions.RollbackIfNotCompletedAsync(control);
        }

        await AssertFirstReadIsValidatedAtCommitAsync(coordinator, sql, num, expectedRows: RowCount, newNum: 1_000_002);
    }
}
