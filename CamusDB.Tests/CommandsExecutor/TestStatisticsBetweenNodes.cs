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
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Statistics;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Transactions;

using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// What one node learns about the statistics that another node stored. The two nodes are two engines over
/// one Kahuna node: each has its own statistics cache, and both read and write the same stored blob.
///
/// <para>Scheduled flushes are off, so each test decides which node flushes and when. The refresh of an old
/// copy is off too, except in the tests about it, so a value that arrives can only come from a flush. Most
/// tests report row changes to the statistics directly: the arithmetic between the nodes is what they
/// check, and the rows themselves play no part in it.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestStatisticsBetweenNodes : SharedNodeBaseTest
{
    private const string ItemsTable = "CREATE TABLE items (id int64 PRIMARY KEY, rarity string)";

    private const string ItemsIndex = "CREATE INDEX items_rarity ON items (rarity)";

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { StatsFlushIntervalMs = -1, StatsRefreshIntervalMs = 0 };

    /// <summary>Options under which every planner call finds the copy of the node old.</summary>
    private CamusDBOptions AlwaysRefresh => Options with { StatsRefreshIntervalMs = 1 };

    /// <summary>One node: an engine with its own view of the database and of the table.</summary>
    private sealed record Node(CommandExecutor Executor, DatabaseDescriptor Database, TableDescriptor Table)
    {
        internal StatisticsManager Statistics => Executor.Statistics;

        internal long? Rows => Statistics.GetRowCountEstimate(Database, Table);

        internal long Mutations => Statistics.GetMutationsSinceAnalyze(Database, Table);

        internal long Generation => Statistics.GetAnalyzeGeneration(Database, Table);

        internal HLCTimestamp Clock => Database.Kahuna.Raft.HybridLogicalClock.SendOrLocalEvent(Database.Kahuna.Raft.GetLocalNodeId());

        internal void Insert(int rows) => Statistics.TrackInsert(Database, Table, rows);

        internal void Delete(int rows) => Statistics.TrackDelete(Database, Table, rows);

        internal Task FlushAsync() => Statistics.FlushAsync(Database, Table);

        internal Task<StatisticsManager.AnalyzeBaseline> BaselineAsync() => Statistics.CaptureAnalyzeBaselineAsync(Database, Table);

        /// <summary>Publishes an ANALYZE whose scan counted <paramref name="rows"/> rows in a snapshot at <paramref name="at"/>.</summary>
        internal Task PublishAsync(StatisticsManager.AnalyzeBaseline baseline, long rows, HLCTimestamp at, long rarityNdv = 3) =>
            Statistics.PublishAsync(
                Database, Table,
                scannedRowCount: rows,
                scannedMinMax: [],
                scannedIndexCounts: new Dictionary<string, long> { { "items_rarity", rows } },
                histograms: [],
                columnNdv: new Dictionary<string, long> { { "rarity", rarityNdv } },
                keyNdv: null,
                baseline,
                analyzedAt: at);
    }

    private async Task<(string dbname, Node a, Node b)> StartTwoNodesAsync(CamusDBOptions? options = null)
    {
        CamusDBOptions effective = options ?? Options;

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(effective);
        await ExecDdl(executor, database, dbname, ItemsTable);
        await ExecDdl(executor, database, dbname, ItemsIndex);

        CommandExecutor other = CreateCommandExecutor(effective);
        TrackDatabase(dbname, other);

        return (dbname, await OpenOnAsync(executor, dbname), await OpenOnAsync(other, dbname));
    }

    private static async Task<Node> OpenOnAsync(CommandExecutor executor, string dbname)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(dbname, "items"));
        await executor.Statistics.LoadByIdAsync(database, table.Id);
        return new(executor, database, table);
    }

    private static async Task ExecDdl(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task ExecNonQuery(Node node, string dbname, string sql)
    {
        KvTransaction tx = await node.Database.Transactions.BeginAsync();
        _ = await node.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        await node.Database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> ExecQuery(Node node, string dbname, string sql)
    {
        KvTransaction tx = await node.Database.Transactions.BeginAsync(transactionMode: CamusTransactionMode.ReadOnly);
        (_, IAsyncEnumerable<QueryResultRow> cursor) =
            await node.Executor.ExecuteSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await node.Database.Transactions.CommitAsync(tx);
        return rows;
    }

    private async Task<TableStatistics?> ReadStoredAsync(string dbId, string tableId)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await SharedKahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, $"{dbId}:stats:{tableId}", -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, CancellationToken.None);

        return type == KeyValueResponseType.Get && entry?.Value is not null
            ? MetaJsonSerializer.DeserializeCompat(entry.Value, MetaJsonContext.Default.TableStatistics)
            : null;
    }

    private async Task WriteStoredAsync(string dbId, string tableId, TableStatistics stats) =>
        await SharedKahuna.LocateAndTrySetKeyValue(
            HLCTimestamp.Zero, $"{dbId}:stats:{tableId}",
            MetaJsonSerializer.Serialize(stats, MetaJsonContext.Default.TableStatistics), null, -1,
            KeyValueFlags.Set, 0, KeyValueDurability.Persistent, CancellationToken.None);

    private static async Task<bool> WaitForAsync(Func<bool> condition, int timeoutMs = 10_000)
    {
        Stopwatch elapsed = Stopwatch.StartNew();
        while (elapsed.ElapsedMilliseconds < timeoutMs)
        {
            if (condition())
                return true;

            await Task.Delay(20);
        }

        return condition();
    }

    /// <summary>
    /// Three shares of one load, flushed one after the other: a node that flushes ends with everything that is
    /// stored, and not with its own share.
    /// </summary>
    [Test]
    public async Task AFlushTakesOverWhatTheOtherNodeStored()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(3_000);
        await a.FlushAsync();
        Assert.AreEqual(3_000, a.Rows);

        b.Insert(4_000);
        Assert.AreEqual(4_000, b.Rows, "before its flush the node knows its own rows only");
        await b.FlushAsync();
        Assert.AreEqual(7_000, b.Rows);
        Assert.AreEqual(7_000, b.Mutations);

        a.Insert(3_000);
        await a.FlushAsync();
        Assert.AreEqual(10_000, a.Rows);
        Assert.AreEqual(10_000, a.Mutations);
        Assert.AreEqual(10_000, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);

        await a.FlushAsync();
        Assert.AreEqual(10_000, a.Rows, "a flush with no new change must not add anything again");
        Assert.AreEqual(10_000, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
    }

    /// <summary>Index entry counts and the bounds of a column reach the other node with the row count.</summary>
    [Test]
    public async Task AFlushTakesOverIndexCountsAndBounds()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Statistics.TrackInsert(a.Database, a.Table, 2, [Item(1, "common"), Item(2, "epic")]);
        await a.FlushAsync();

        b.Statistics.TrackInsert(b.Database, b.Table, 1, [Item(3, "rare")]);
        await b.FlushAsync();

        Assert.AreEqual(3, b.Statistics.GetIndexEntryCount(b.Database, b.Table, "items_rarity"));

        ColumnMinMax bounds = b.Statistics.GetColumnMinMax(b.Database, b.Table, "rarity")!;
        Assert.AreEqual("common", bounds.Min!.StrValue);
        Assert.AreEqual("rare", bounds.Max!.StrValue);

        static Dictionary<string, ColumnValue> Item(long id, string rarity) => new()
        {
            { "id", new(ColumnType.Integer64, id) },
            { "rarity", new(ColumnType.String, rarity) },
        };
    }

    /// <summary>
    /// Row changes, flushes and refreshes of both nodes at the same time: no change is lost and none is
    /// counted twice, on either node and in the stored blob.
    /// </summary>
    [Test]
    public async Task ConcurrentChangesAndFlushesOfTwoNodesAddUp()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        const int WritersPerNode = 4;
        const int ChangesPerWriter = 2_000;

        List<Task> writers = [];
        foreach (Node node in new[] { a, b })
        {
            for (int w = 0; w < WritersPerNode; w++)
            {
                writers.Add(Task.Run(async () =>
                {
                    for (int i = 0; i < ChangesPerWriter; i++)
                    {
                        node.Insert(3);
                        node.Delete(1);

                        if (i % 50 == 0)
                            await Task.Delay(1);
                    }
                }));
            }
        }

        using CancellationTokenSource stop = new();
        Task[] flushers = [.. new[] { a, b }.Select(node => Task.Run(async () =>
        {
            while (!stop.IsCancellationRequested)
            {
                await node.FlushAsync();
                _ = node.Rows; // starts a refresh
            }
        }))];

        await Task.WhenAll(writers);
        stop.Cancel();
        await Task.WhenAll(flushers);

        await a.FlushAsync();
        await b.FlushAsync();
        await a.FlushAsync();

        const long Expected = 2L * WritersPerNode * ChangesPerWriter * 2;
        Assert.AreEqual(Expected, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
        Assert.IsTrue(await WaitForAsync(() => a.Rows == Expected), $"node A ends at {a.Rows}");
        Assert.IsTrue(await WaitForAsync(() => b.Rows == Expected), $"node B ends at {b.Rows}");
        Assert.AreEqual(2L * WritersPerNode * ChangesPerWriter * 4, a.Mutations);
    }

    /// <summary>
    /// Each change reaches the stored blob without a later change that flushes it. A change that commits
    /// while a flush runs finds that flush pending and starts none of its own.
    /// </summary>
    [Test]
    public async Task TheLastChangeOfALoadIsFlushed()
    {
        (_, Node a, _) = await StartTwoNodesAsync(Options with { StatsFlushIntervalMs = 0 });

        for (int round = 1; round <= 15; round++)
        {
            for (int i = 0; i < 20; i++)
            {
                a.Insert(1);
                Thread.SpinWait(round * 400);
            }

            Stopwatch elapsed = Stopwatch.StartNew();
            long stored = 0;
            while (elapsed.Elapsed < TimeSpan.FromSeconds(5) && stored != round * 20)
            {
                await Task.Delay(10);
                stored = (await ReadStoredAsync(a.Database.Id, a.Table.Id))?.RowCount ?? 0;
            }

            Assert.AreEqual(round * 20, stored, $"round {round}: changes were left on the node");
        }
    }

    /// <summary>
    /// A node deletes rows that another node inserted. Its own count goes below zero, and the deletes must
    /// still come off the stored count.
    /// </summary>
    [Test]
    public async Task DeletesOfRowsThatAnotherNodeInsertedComeOffTheCount()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(1_000);
        await a.FlushAsync();

        b.Delete(400);
        Assert.AreEqual(0, b.Rows, "a node that deleted more rows than it knows shows none");
        await b.FlushAsync();

        Assert.AreEqual(600, b.Rows);
        Assert.AreEqual(600, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
    }

    /// <summary>
    /// The node that deletes flushes before the node that inserted. The stored count cannot go below zero, so
    /// the rest of the deletes waits on the node until the inserts arrive.
    /// </summary>
    [Test]
    public async Task DeletesThatAreFlushedBeforeTheInsertsAreNotLost()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(1_000);
        b.Delete(400);

        await b.FlushAsync();
        Assert.AreEqual(0, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);

        await a.FlushAsync();
        Assert.AreEqual(1_000, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);

        await b.FlushAsync();
        Assert.AreEqual(600, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
        Assert.AreEqual(600, b.Rows);
    }

    /// <summary>
    /// A node that only reads a table learns the rows of the other node from the refresh. The call that finds
    /// the old copy returns at once with the old value.
    /// </summary>
    [Test]
    public async Task ANodeThatOnlyReadsLearnsTheRowsOfTheOther()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        a.Insert(5_000);
        await a.FlushAsync();

        TaskCompletionSource slowRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Statistics.LoadGateForTesting = slowRead.Task;
        await Task.Delay(20);

        Assert.AreEqual(0, b.Rows, "the planner gets the values the node has and does not wait for the read");

        slowRead.SetResult();
        Assert.IsTrue(await WaitForAsync(() => b.Rows == 5_000), $"the node still counts {b.Rows} rows");
    }

    /// <summary>
    /// An <c>ANALYZE</c> that ends a load reaches the other node after about one flush interval, although the
    /// other node refreshed before it and found nothing new.
    /// </summary>
    [Test]
    public async Task AfterALoadTheAnalyzeOfTheOtherNodeArrivesBeforeTheFullInterval()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(Options with { StatsFlushIntervalMs = 1_000, StatsRefreshIntervalMs = 60_000 });

        b.Insert(5_000);
        await b.FlushAsync();

        // One refresh with no news.
        await Task.Delay(1_100);
        Assert.AreEqual(5_000, b.Rows);
        await Task.Delay(500);

        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        await a.PublishAsync(baseline, rows: 5_000, at: a.Clock);

        Assert.IsTrue(
            await WaitForAsync(() => b.Rows == 5_000 && b.Statistics.GetColumnNdv(b.Database, b.Table, "rarity") == 3),
            "the node waits for the full interval");
    }

    /// <summary>A failed refresh leaves the node with the values it has, and a later one succeeds.</summary>
    [Test]
    public async Task AFailedRefreshIsTriedAgain()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        a.Insert(5_000);
        await a.FlushAsync();

        b.Statistics.LoadGateForTesting = Task.FromException(new InvalidOperationException("stats read failed"));
        for (int i = 0; i < 5; i++)
        {
            await Task.Delay(10);
            Assert.AreEqual(0, b.Rows);
        }

        b.Statistics.LoadGateForTesting = null;
        Assert.IsTrue(await WaitForAsync(() => b.Rows == 5_000), $"the node still counts {b.Rows} rows");
    }

    [Test]
    public async Task WithTheRefreshOffANodeKeepsItsCopy()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(5_000);
        await a.FlushAsync();

        Assert.IsFalse(await WaitForAsync(() => b.Rows != 0, timeoutMs: 300));
    }

    /// <summary><c>SHOW STATISTICS</c> reads the stored values first when the copy of the node is old.</summary>
    [Test]
    public async Task ShowStatisticsWaitsForTheStoredValues()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        a.Insert(5_000);
        await a.FlushAsync();
        await Task.Delay(20);

        TableStatisticsView? view = await b.Statistics.ReadForDisplayAsync(b.Database, b.Table, CancellationToken.None);
        Assert.AreEqual(5_000, view!.RowCount);
    }

    /// <summary>
    /// An <c>ANALYZE</c> on one node changes the plan that another node cached. The other node runs no
    /// <c>ANALYZE</c>, writes nothing to the table and does not restart: it only repeats its statement.
    /// </summary>
    [Test]
    public async Task AnAnalyzeOfTheOtherNodeReplacesTheCachedPlan()
    {
        const string Query = "SELECT id FROM items WHERE rarity = 'common' AND id > 0";

        (string dbname, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh with { PlanCacheEnabled = true });

        IEnumerable<string> values = Enumerable.Range(1, 2_000).Select(i => $"({i}, '{(i % 10 < 7 ? "common" : $"r{i % 10}")}')");
        await ExecNonQuery(a, dbname, $"INSERT INTO items (id, rarity) VALUES {string.Join(", ", values)}");
        await a.FlushAsync();
        Assert.IsTrue(await WaitForAsync(() => b.Rows == 2_000));

        _ = await ExecQuery(b, dbname, Query);
        Assert.IsNull(b.Statistics.GetColumnNdv(b.Database, b.Table, "rarity"));

        long misses = b.Executor.PlanCache.Misses;
        _ = await ExecQuery(b, dbname, Query);
        Assert.AreEqual(misses, b.Executor.PlanCache.Misses, "the plan is cached");

        _ = await ExecQuery(a, dbname, "ANALYZE items");

        // The statement is all that runs on the other node, as in a server that repeats one statement.
        Stopwatch elapsed = Stopwatch.StartNew();
        while (b.Executor.PlanCache.Misses == misses && elapsed.Elapsed < TimeSpan.FromSeconds(10))
        {
            await Task.Delay(20);
            _ = await ExecQuery(b, dbname, Query);
        }

        Assert.AreEqual(misses + 1, b.Executor.PlanCache.Misses, "the cached plan is replaced one time");
        Assert.AreEqual(4, b.Statistics.GetColumnNdv(b.Database, b.Table, "rarity"));
        Assert.IsNotNull(b.Statistics.GetColumnHistogram(b.Database, b.Table, "rarity"));
        Assert.IsTrue(b.Statistics.HasAnalyzedStatistics(b.Database, b.Table));
        Assert.AreEqual(2_000, b.Rows);
        Assert.AreEqual(0, b.Mutations);

        Assert.AreEqual(await ExplainAsync(a, dbname, Query), await ExplainAsync(b, dbname, Query), "both nodes have the same statistics");
    }

    private static async Task<string> ExplainAsync(Node node, string dbname, string sql) =>
        string.Join(" | ", (await ExecQuery(node, dbname, "EXPLAIN " + sql)).Select(row =>
            $"{row.Row["node"].StrValue}({(row.Row.TryGetValue("detail", out ColumnValue? detail) ? detail.StrValue : "")})"));

    /// <summary>
    /// Cached plans are dropped when the rows of the other nodes change the size of the table by a clear
    /// factor. The changes of this node and a small change of another one keep them.
    /// </summary>
    [Test]
    public async Task OnlyAClearChangeByOtherNodesDropsCachedPlans()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        long generation = a.Generation;
        for (int i = 0; i < 6; i++)
        {
            a.Insert(1_000);
            await a.FlushAsync();
        }

        Assert.AreEqual(generation, a.Generation, "a node that writes alone keeps its plans at every flush");

        b.Insert(1_000);
        await b.FlushAsync();
        await a.FlushAsync();
        Assert.AreEqual(7_000, a.Rows);
        Assert.AreEqual(generation, a.Generation, "one seventh more rows is no reason to plan again");

        b.Insert(5_000);
        await b.FlushAsync();
        await a.FlushAsync();
        Assert.AreEqual(12_000, a.Rows);
        Assert.AreNotEqual(generation, a.Generation, "the small steps add up: the others doubled the table");

        generation = a.Generation;
        b.Delete(11_000);
        await b.FlushAsync();
        await a.FlushAsync();
        Assert.AreEqual(1_000, a.Rows);
        Assert.AreNotEqual(generation, a.Generation, "a table that another node emptied needs new plans");
    }

    /// <summary>
    /// A load through two nodes with an <c>ANALYZE</c> on one of them before the other flushed. The scan
    /// counted the rows of both, so the late flush must not add its share again.
    /// </summary>
    [Test]
    public async Task RowsThatAnAnalyzeCountedAreNotAddedByALateFlush()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(3_000);
        await a.FlushAsync();
        b.Insert(7_000);

        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        await Task.Delay(5);
        await a.PublishAsync(baseline, rows: 10_000, at: a.Clock);
        Assert.AreEqual(10_000, a.Rows);

        await Task.Delay(5);
        await b.FlushAsync();
        Assert.AreEqual(10_000, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
        Assert.AreEqual(10_000, b.Rows);
        Assert.AreEqual(3, b.Statistics.GetColumnNdv(b.Database, b.Table, "rarity"), "the flush also brings the analysis");

        b.Insert(50);
        await b.FlushAsync();
        await a.FlushAsync();
        Assert.AreEqual(10_050, a.Rows, "rows that came after the scan count");
    }

    /// <summary>The same as above for a node that refreshes and does not flush.</summary>
    [Test]
    public async Task RowsThatAnAnalyzeCountedAreNotAddedByARefresh()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        b.Insert(7_000);
        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        await Task.Delay(5);
        await a.PublishAsync(baseline, rows: 7_000, at: a.Clock);

        Assert.IsTrue(await WaitForAsync(() => b.Statistics.GetColumnNdv(b.Database, b.Table, "rarity") == 3 || b.Rows < 0));
        Assert.AreEqual(7_000, b.Rows);

        await b.FlushAsync();
        Assert.AreEqual(7_000, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
    }

    /// <summary>
    /// The analyzing node takes over the rows of the other node while its scan runs. The scan counted them,
    /// so the correction at the end must not contain them a second time.
    /// </summary>
    [Test]
    public async Task RowsTakenOverDuringAScanAreNotCountedTwice()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        b.Insert(4_000);
        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        Assert.AreEqual(0, baseline.RowCount);
        HLCTimestamp snapshot = a.Clock;

        await b.FlushAsync();
        a.Insert(10);
        await a.FlushAsync();
        Assert.AreEqual(4_010, a.Rows, "the flush brought the rows of the other node");

        await a.PublishAsync(baseline, rows: 4_000, at: snapshot);
        Assert.AreEqual(4_010, a.Rows, "what the scan counted, and the rows this node wrote after its snapshot");
        Assert.AreEqual(4_010, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
        Assert.AreEqual(10, a.Mutations);
    }

    /// <summary>
    /// A scan that runs longer than the flushes of the other nodes keeps what they wrote while it ran.
    /// </summary>
    [Test]
    public async Task RowsThatTheOtherNodeWritesDuringALongScanSurviveThePublish()
    {
        // The engines schedule their own flushes here: with flushes off, a baseline never settles.
        (_, Node a, Node b) = await StartTwoNodesAsync(Options with { StatsFlushIntervalMs = 1_000 });

        b.Insert(4_000);
        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        HLCTimestamp snapshot = a.Clock;

        await a.Statistics.SettleAnalyzeBaselineAsync(a.Database, a.Table, baseline);
        Assert.IsNull(baseline.SettledOthers, "rows from before the scan can still arrive");

        await b.FlushAsync();

        Stopwatch elapsed = Stopwatch.StartNew();
        while (baseline.SettledOthers is null && elapsed.Elapsed < TimeSpan.FromSeconds(20))
        {
            await Task.Delay(100);
            await a.Statistics.SettleAnalyzeBaselineAsync(a.Database, a.Table, baseline);
        }

        Assert.AreEqual(4_000, baseline.SettledOthers?.Rows);

        b.Insert(500);
        await b.FlushAsync();
        a.Insert(20);

        await a.PublishAsync(baseline, rows: 4_000, at: snapshot);
        Assert.AreEqual(4_520, a.Rows);
        Assert.AreEqual(520, a.Mutations);
        Assert.AreEqual(4_520, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);
    }

    /// <summary>
    /// Two nodes analyze the same table at the same time. The result with the later snapshot stays, in
    /// whatever order they finish.
    /// </summary>
    [Test]
    public async Task OfTwoAnalysesTheOneWithTheLaterSnapshotStays()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        StatisticsManager.AnalyzeBaseline baselineOfA = await a.BaselineAsync();
        HLCTimestamp early = a.Clock;
        StatisticsManager.AnalyzeBaseline baselineOfB = await b.BaselineAsync();
        await Task.Delay(5);
        HLCTimestamp late = b.Clock;

        await b.PublishAsync(baselineOfB, rows: 200, at: late, rarityNdv: 20);
        await a.PublishAsync(baselineOfA, rows: 100, at: early, rarityNdv: 10);

        TableStatistics stored = (await ReadStoredAsync(a.Database.Id, a.Table.Id))!;
        Assert.AreEqual(200, stored.RowCount);
        Assert.AreEqual(late, stored.LastAnalyzedAt);
        Assert.AreEqual(200, a.Rows, "the node that lost takes the stored result over");
        Assert.AreEqual(20, a.Statistics.GetColumnNdv(a.Database, a.Table, "rarity"));
    }

    /// <summary>
    /// The write of a finished <c>ANALYZE</c> fails. The node keeps the result, a refresh does not undo it
    /// with the stored values, and the result is stored as soon as the node uses the table again.
    /// </summary>
    [Test]
    public async Task AnAnalyzeWhoseWriteFailedIsStoredLater()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        b.Insert(300);
        await b.FlushAsync();

        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        a.Statistics.FailFlushForTesting = true;
        await a.PublishAsync(baseline, rows: 5_000, at: a.Clock);

        for (int i = 0; i < 5; i++)
        {
            Assert.AreEqual(5_000, a.Rows);
            await Task.Delay(10);
        }

        Assert.AreEqual(300, (await ReadStoredAsync(a.Database.Id, a.Table.Id))!.RowCount);

        a.Statistics.FailFlushForTesting = false;
        Assert.IsTrue(await WaitForAsync(() => a.Rows == 5_000 && b.Rows == 5_000), $"the other node counts {b.Rows} rows");
    }

    /// <summary>
    /// A TRUNCATE replaces the contents of the table. A stored blob of other contents is not taken over, and an
    /// <c>ANALYZE</c> that read the old contents is not published.
    /// </summary>
    [Test]
    public async Task StatisticsOfReplacedContentsAreNotTakenOver()
    {
        (string dbname, Node a, _) = await StartTwoNodesAsync(AlwaysRefresh);

        a.Insert(9_000);
        await a.FlushAsync();
        StatisticsManager.AnalyzeBaseline baseline = await a.BaselineAsync();
        HLCTimestamp snapshot = a.Clock;
        TableStatistics ofOldContents = (await ReadStoredAsync(a.Database.Id, a.Table.Id))!;

        await ExecDdl(a.Executor, a.Database, dbname, "TRUNCATE TABLE items");
        a = await OpenOnAsync(a.Executor, dbname);
        a.Insert(5);

        await a.PublishAsync(baseline, rows: 9_000, at: snapshot);
        Assert.AreEqual(5, a.Rows, "the scan counted rows that are gone");

        await WriteStoredAsync(a.Database.Id, a.Table.Id, ofOldContents);
        for (int i = 0; i < 10; i++)
        {
            Assert.AreEqual(5, a.Rows, "the stored blob describes rows that are gone");
            await Task.Delay(10);
        }

        await a.FlushAsync();
        TableStatistics stored = (await ReadStoredAsync(a.Database.Id, a.Table.Id))!;
        Assert.AreEqual(5, stored.RowCount);
        Assert.AreEqual(a.Table.Schema.ContentsGeneration, stored.ContentsGeneration);
    }

    /// <summary>
    /// A dropped table's statistics are not written back by a node whose refresh or flush was on its way.
    /// </summary>
    [Test]
    public async Task ARefreshOfADroppedTableChangesNothing()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync(AlwaysRefresh);

        a.Insert(100);
        await a.FlushAsync();

        TaskCompletionSource slowRead = new(TaskCreationOptions.RunContinuationsAsynchronously);
        b.Statistics.LoadGateForTesting = slowRead.Task;
        await Task.Delay(20);
        Assert.AreEqual(0, b.Rows);

        b.Statistics.EvictTableStats(b.Database, b.Table.Id);
        slowRead.SetResult();
        await Task.Delay(100);

        Assert.AreEqual(0, b.Statistics.CachedTableCount, "a refresh must not bring the entry back");
    }

    /// <summary>
    /// The one node that looks for stale tables has the table open and saw none of the changes. It must find
    /// the table from what the other node stored.
    /// </summary>
    [Test]
    public async Task TheStalenessCheckSeesTheMutationsOfTheOtherNode()
    {
        (_, Node a, Node b) = await StartTwoNodesAsync();

        a.Insert(600);
        await a.FlushAsync();
        b.Insert(300);
        Assert.AreEqual(300, b.Mutations);

        Assert.IsTrue(await IsStaleOnB(minStaleRows: 500));
        Assert.IsTrue(await IsStaleOnB(minStaleRows: 900), "its own changes count too before it flushes them");
        Assert.IsFalse(await IsStaleOnB(minStaleRows: 901));

        Task<bool> IsStaleOnB(long minStaleRows) => b.Statistics.IsStaleWithoutCachingAsync(
            SharedNode, b.Database.Id, b.Table.Id, fractionStaleRows: 0, minStaleRows, CancellationToken.None);
    }

    /// <summary>
    /// The counts of a refreshed materialized view reach the stored blob, which is where the other nodes
    /// read them from.
    /// </summary>
    [Test]
    public async Task ARefreshedMaterializedViewStoresItsRowCount()
    {
        (string dbname, Node a, _) = await StartTwoNodesAsync();

        await ExecNonQuery(a, dbname, "INSERT INTO items (id, rarity) VALUES (1, 'common'), (2, 'rare')");
        await ExecDdl(a.Executor, a.Database, dbname, "CREATE MATERIALIZED VIEW item_ids AS SELECT id FROM items");
        await ExecNonQuery(a, dbname, "INSERT INTO items (id, rarity) VALUES (3, 'epic')");
        await ExecDdl(a.Executor, a.Database, dbname, "REFRESH MATERIALIZED VIEW item_ids");

        TableDescriptor view = await a.Executor.OpenTable(new OpenTableTicket(dbname, "item_ids"));
        TableStatistics? stored = await ReadStoredAsync(a.Database.Id, view.Id);

        Assert.IsNotNull(stored, "the refresh must store what it counted");
        Assert.AreEqual(3, stored!.RowCount);
        Assert.AreEqual(view.Schema.ContentsGeneration, stored.ContentsGeneration);
        Assert.AreEqual(3, a.Statistics.GetRowCountEstimate(a.Database, view));
    }

    [Test]
    public void TheShareOfChangesAfterAScanFollowsTheirTimes()
    {
        HLCTimestamp scan = new(1, 1_000, 0);

        Assert.AreEqual(1, StatisticsManager.ShareCommittedAfter(1_001, 2_000, scan), "all changes came after the scan");
        Assert.AreEqual(0, StatisticsManager.ShareCommittedAfter(500, 1_000, scan), "all changes came before the scan");
        Assert.AreEqual(0.25, StatisticsManager.ShareCommittedAfter(400, 1_200, scan), 1e-9, "the scan ran between the first and the last");
        Assert.AreEqual(0, StatisticsManager.ShareCommittedAfter(0, 5_000, scan), "there is no change");
    }
}
