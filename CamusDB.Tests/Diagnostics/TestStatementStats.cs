/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.SQLParser;

namespace CamusDB.Tests.Diagnostics;

/// <summary>
/// Unit coverage for the parts of statement statistics and index usage that do not need an engine:
/// the shape fingerprint, the table's totals and bounds, and the rule that decides when an index
/// starts being tracked.
/// </summary>
[TestFixture]
internal sealed class TestStatementStats
{
    private static string Shape(string sql) => StatementShape.Of(SQLParserProcessor.Parse(sql));

    // ─── Shape ──────────────────────────────────────────────────────────────

    [Test]
    public void LiteralsAndPlaceholdersDoNotChangeTheShape()
    {
        string shape = Shape("SELECT name FROM robots WHERE year = 2001 AND name = 'a'");

        Assert.AreEqual(shape, Shape("SELECT name FROM robots WHERE year = 1999 AND name = 'zzz'"));
        Assert.AreEqual(shape, Shape("SELECT name FROM robots WHERE year = @y AND name = @n"));
        Assert.AreEqual(shape, Shape("select NAME from ROBOTS where YEAR = 7 and NAME = 'q'"), "identifiers are case-insensitive");
    }

    [Test]
    public void ColumnsOperatorsAndTablesDoChangeTheShape()
    {
        string shape = Shape("SELECT name FROM robots WHERE year = 2001");

        Assert.AreNotEqual(shape, Shape("SELECT name FROM robots WHERE id = 2001"));
        Assert.AreNotEqual(shape, Shape("SELECT name FROM robots WHERE year > 2001"));
        Assert.AreNotEqual(shape, Shape("SELECT name FROM androids WHERE year = 2001"));
        Assert.AreNotEqual(shape, Shape("SELECT year FROM robots WHERE year = 2001"));
    }

    [Test]
    public void ConstantListsCollapseWhateverTheirLength()
    {
        Assert.AreEqual(
            Shape("SELECT * FROM robots WHERE year IN (1, 2)"),
            Shape("SELECT * FROM robots WHERE year IN (1, 2, 3, 4, 5, 6, 7)"));

        Assert.AreEqual(
            Shape("INSERT INTO robots (id, name) VALUES (1, 'a')"),
            Shape("INSERT INTO robots (id, name) VALUES (1, 'a'), (2, 'b'), (3, 'c')"));
    }

    [Test]
    public void AVeryLongInListDoesNotOverflowTheStack()
    {
        string values = string.Join(", ", Enumerable.Range(0, 20_000));

        Assert.AreEqual(
            Shape("SELECT * FROM robots WHERE year IN (1, 2)"),
            Shape($"SELECT * FROM robots WHERE year IN ({values})"));
    }

    [Test]
    public void OnlyTheWorkloadKindsAreRecorded()
    {
        Assert.AreEqual("select", StatementShape.KindOf(NodeType.Select));
        Assert.AreEqual("insert", StatementShape.KindOf(NodeType.Insert));
        Assert.AreEqual("insert", StatementShape.KindOf(NodeType.InsertSelect));
        Assert.AreEqual("update", StatementShape.KindOf(NodeType.Update));
        Assert.AreEqual("delete", StatementShape.KindOf(NodeType.Delete));
        Assert.IsNull(StatementShape.KindOf(NodeType.ShowStatementStats));
        Assert.IsNull(StatementShape.KindOf(NodeType.CreateTable));
    }

    // ─── Table ──────────────────────────────────────────────────────────────

    private static void Record(StatementStatsTable table, string shape, double ms, bool failed = false, bool retryable = false, ulong plan = 1)
        => table.Record("db", shape, "select", "SELECT 1", DateTime.UtcNow, ms, rowsRead: 10, rowsReturned: 1,
            fullScan: false, spilled: false, failed: failed, retryable: retryable, planFingerprint: plan);

    [Test]
    public void TotalsAndDerivedValuesAreRight()
    {
        StatementStatsTable table = new(capacity: 10, maxSqlLength: 100);

        Record(table, "s", 10);
        Record(table, "s", 30);

        StatementStatsSnapshot row = table.Snapshot().Single();

        Assert.AreEqual(2, row.Calls);
        Assert.AreEqual(40, row.TotalMs, 1e-9);
        Assert.AreEqual(1000, row.SumSqMs, 1e-9);
        Assert.AreEqual(10, row.MinMs, 1e-9);
        Assert.AreEqual(30, row.MaxMs, 1e-9);
        Assert.AreEqual(20, row.MeanMs, 1e-9);
        Assert.AreEqual(10, row.StddevMs, 1e-9);
        Assert.AreEqual(0.5, row.Cv, 1e-9);
        Assert.AreEqual(20, row.RowsRead);
    }

    [Test]
    public void ErrorsRetriesAndPlanChangesAreCounted()
    {
        StatementStatsTable table = new(capacity: 10, maxSqlLength: 100);

        Record(table, "s", 1, plan: 7);
        Record(table, "s", 1, plan: 7);
        Record(table, "s", 1, plan: 9);
        Record(table, "s", 1, failed: true, retryable: true, plan: 0);
        Record(table, "s", 1, failed: true, plan: 9);

        StatementStatsSnapshot row = table.Snapshot().Single();

        Assert.AreEqual(2, row.Errors);
        Assert.AreEqual(1, row.Retries);
        Assert.AreEqual(1, row.PlanChanges, "a run with no plan is not a plan change");
        Assert.AreEqual(9UL, row.LastPlan);
    }

    [Test]
    public void TheSampleIsRedactedAndTruncated()
    {
        StatementStatsTable table = new(capacity: 10, maxSqlLength: 30);

        table.Record("db", "s", "select", "CREATE USER bob IDENTIFIED BY 'secret-password' AND MORE TEXT", DateTime.UtcNow,
            1, 0, 0, false, false, false, false, 0);

        string sample = table.Snapshot().Single().SampleSql;
        Assert.LessOrEqual(sample.Length, 30);
        StringAssert.DoesNotContain("secret", sample);
    }

    // ─── Eviction ───────────────────────────────────────────────────────────

    private static readonly DateTime Start = new(2026, 1, 1, 0, 0, 0, DateTimeKind.Utc);

    private static void RecordAt(StatementStatsTable table, string shape, DateTime at, int calls = 1)
    {
        for (int i = 0; i < calls; i++)
        {
            table.Record("db", shape, "select", "SELECT 1", at, 1, rowsRead: 0, rowsReturned: 0,
                fullScan: false, spilled: false, failed: false, retryable: false, planFingerprint: 0);
        }
    }

    private static HashSet<string> Shapes(StatementStatsTable table)
        => table.Snapshot().Select(row => row.ShapeId).ToHashSet();

    /// <summary>
    /// A dump runs many shapes once each, more than the table holds. The shapes of regular work stay
    /// although they are idle during the dump, and the table takes new shapes when the dump is over.
    /// </summary>
    [Test]
    public void ABurstOfOneCallShapesKeepsRegularShapesAndDoesNotBlockLaterOnes()
    {
        StatementStatsTable table = new(capacity: 100, maxSqlLength: 100);

        for (int i = 0; i < 40; i++)
            RecordAt(table, $"work{i}", Start, calls: 10);

        // Two days later, so no regular shape is protected by a recent call.
        DateTime dump = Start.AddDays(2);
        for (int i = 0; i < 500; i++)
            RecordAt(table, $"dump{i}", dump.AddSeconds(i));

        RecordAt(table, "new", dump.AddSeconds(501));

        HashSet<string> held = Shapes(table);
        Assert.AreEqual(40, held.Count(shape => shape.StartsWith("work", StringComparison.Ordinal)));
        Assert.That(held, Does.Contain("new"));
        Assert.That(held, Does.Contain("dump499"));
        Assert.That(held, Does.Not.Contain("dump0"), "the oldest one-call shape goes first");
        Assert.AreEqual(0, table.Dropped);
        Assert.AreEqual(541 - table.Count, table.Evicted);
        Assert.LessOrEqual(table.Count, 100);
        Assert.IsTrue(table.Snapshot().Where(row => row.ShapeId.StartsWith("work", StringComparison.Ordinal)).All(row => row.Calls == 10));
    }

    /// <summary>
    /// With every shape in use the working set is larger than the table. The totals held stay correct
    /// and the refused executions are counted.
    /// </summary>
    [Test]
    public void AShapeInUseIsNotEvictedAndTheRefusedExecutionIsCounted()
    {
        StatementStatsTable table = new(capacity: 3, maxSqlLength: 100);

        foreach (string shape in new[] { "a", "b", "c" })
            RecordAt(table, shape, Start, calls: 2);

        RecordAt(table, "d", Start.AddMinutes(59), calls: 4);

        CollectionAssert.AreEquivalent(new[] { "a", "b", "c" }, Shapes(table));
        Assert.AreEqual(4, table.Dropped);
        Assert.AreEqual(0, table.Evicted);

        // Idle for the whole window, the shapes no longer hold the table.
        RecordAt(table, "d", Start + StatementStatsTable.ActiveWindow);

        Assert.That(Shapes(table), Does.Contain("d"));
        Assert.AreEqual(3, table.Count);
        Assert.AreEqual(4, table.Dropped);
        Assert.AreEqual(1, table.Evicted);
    }

    /// <summary>
    /// Many calls keep an idle shape for days, not forever. A shape that left the workload gives its
    /// place to a one-call shape that is newer by more than its calls are worth.
    /// </summary>
    [Test]
    public void AShapeThatLeftTheWorkloadGoesBeforeARecentOneCallShape()
    {
        StatementStatsTable table = new(capacity: 2, maxSqlLength: 100);

        RecordAt(table, "old", Start, calls: 16); // four doublings: worth four days
        RecordAt(table, "once", Start.AddDays(3));
        RecordAt(table, "next", Start.AddDays(3).AddHours(1));
        CollectionAssert.AreEquivalent(new[] { "old", "next" }, Shapes(table), "after three days the regular shape stays");

        RecordAt(table, "later", Start.AddDays(5));
        CollectionAssert.AreEquivalent(new[] { "old", "later" }, Shapes(table));

        RecordAt(table, "last", Start.AddDays(5).AddHours(1));
        CollectionAssert.AreEquivalent(new[] { "later", "last" }, Shapes(table), "after five days it does not");
    }

    /// <summary>A reader sees from first_seen_at that the totals of a shape started again.</summary>
    [Test]
    public void AnEvictedShapeStartsAgainWithANewFirstSeen()
    {
        StatementStatsTable table = new(capacity: 1, maxSqlLength: 100);

        RecordAt(table, "a", Start, calls: 5);
        RecordAt(table, "b", Start.AddDays(10));
        RecordAt(table, "a", Start.AddDays(11));

        StatementStatsSnapshot row = table.Snapshot().Single();
        Assert.AreEqual("a", row.ShapeId);
        Assert.AreEqual(1, row.Calls);
        Assert.AreEqual(Start.AddDays(11), row.FirstSeenAt);
        Assert.AreEqual(2, table.Evicted);
        Assert.AreEqual(6, table.EvictedCalls);
    }

    /// <summary>
    /// A pass that finds nothing reads every entry, so the next one waits for a batch of refusals. The
    /// table must still find the shapes that become idle in the meantime.
    /// </summary>
    [Test]
    public void AFullTableOfShapesInUseLooksAgainAfterABatchOfRefusals()
    {
        // One batch is five shapes.
        StatementStatsTable table = new(capacity: 100, maxSqlLength: 100);

        for (int i = 0; i < 100; i++)
            RecordAt(table, $"work{i}", Start, calls: 2);

        RecordAt(table, "refused", Start.AddMinutes(1));
        Assert.AreEqual(1, table.Dropped);

        DateTime idle = Start.AddDays(3);
        for (int i = 0; i < 4; i++)
            RecordAt(table, "waits", idle);

        Assert.AreEqual(5, table.Dropped);
        Assert.That(Shapes(table), Does.Not.Contain("waits"));

        RecordAt(table, "waits", idle);

        Assert.AreEqual(5, table.Dropped);
        Assert.AreEqual(5, table.Evicted);
        Assert.That(Shapes(table), Does.Contain("waits"));
    }

    /// <summary>The capacity follows the published options in both directions, and a lower one holds at once.</summary>
    [Test]
    public void TheCapacityFollowsThePublishedOptions()
    {
        StatementStatsTable table = new(capacity: 2, maxSqlLength: 100);

        RecordAt(table, "a", Start, calls: 2);
        RecordAt(table, "b", Start, calls: 4);
        RecordAt(table, "c", Start);
        Assert.AreEqual(1, table.Dropped);

        table.ApplyOptions(new CamusDBOptions { StatementStatsMaxShapes = 4 });
        RecordAt(table, "c", Start);
        RecordAt(table, "d", Start, calls: 8);
        Assert.AreEqual(4, table.Capacity);
        CollectionAssert.AreEquivalent(new[] { "a", "b", "c", "d" }, Shapes(table));

        table.ApplyOptions(new CamusDBOptions { StatementStatsMaxShapes = 2 });
        Assert.AreEqual(2, table.Capacity);
        Assert.AreEqual(2, table.Count);
        CollectionAssert.AreEquivalent(new[] { "b", "d" }, Shapes(table), "the shapes with the fewest calls go");
        Assert.AreEqual(2, table.Evicted);
    }

    /// <summary>
    /// Threads evict the shapes that other threads record. Every execution is in the table, in the
    /// refused count, or in the calls of an evicted shape: none is lost with an entry that was removed
    /// after another thread looked it up.
    /// </summary>
    [Test]
    public async Task NoExecutionIsLostWhenShapesAreEvictedWhileTheyRun()
    {
        const int threads = 16;
        const int perThread = 20_000;

        StatementStatsTable table = new(capacity: 8, maxSqlLength: 100);

        await Task.WhenAll(Enumerable.Range(0, threads).Select(i => Task.Run(() =>
        {
            Random random = new(i);

            // Each step moves the clock past the window, so shapes with many calls are evicted too.
            for (int j = 0; j < perThread; j++)
                RecordAt(table, $"shape{random.Next(32)}", Start.AddHours(j));
        })));

        List<StatementStatsSnapshot> rows = table.Snapshot();

        Assert.LessOrEqual(table.Count, 8);
        Assert.AreEqual(table.Count, rows.Count);
        Assert.Greater(table.Evicted, 0);
        Assert.AreEqual((long)threads * perThread, rows.Sum(row => row.Calls) + table.Dropped + table.EvictedCalls);
    }

    /// <summary>Concurrent capacity changes and new shapes leave the count equal to the shapes held.</summary>
    [Test]
    public async Task TheCountStaysRightWhenTheCapacityChangesUnderLoad()
    {
        StatementStatsTable table = new(capacity: 50, maxSqlLength: 100);

        Task[] writers = Enumerable.Range(0, 8).Select(i => Task.Run(() =>
        {
            for (int j = 0; j < 5_000; j++)
                RecordAt(table, $"shape{i}-{j}", Start.AddSeconds(j));
        })).ToArray();

        for (int i = 0; i < 200; i++)
            table.ApplyOptions(new CamusDBOptions { StatementStatsMaxShapes = i % 2 == 0 ? 5 : 50 });

        await Task.WhenAll(writers);
        table.ApplyOptions(new CamusDBOptions { StatementStatsMaxShapes = 5 });

        Assert.AreEqual(5, table.Count);
        Assert.AreEqual(5, table.Snapshot().Count);
        Assert.AreEqual(8 * 5_000, table.Snapshot().Sum(row => row.Calls) + table.Dropped + table.EvictedCalls);
    }

    // ─── Index usage tracking ───────────────────────────────────────────────

    [Test]
    public async Task AnIndexThatAppearsOnATrackedTableStartsCountingWhenItAppears()
    {
        IndexUsageRegistry registry = new(new CamusDBOptions());

        TableIndexUsage usage = registry.Track("db", "t", ["~pk", "a"]);
        await Task.Delay(30);
        registry.Track("db", "t", ["~pk", "a", "b"]);

        Assert.AreEqual(registry.StartedAtUtc, usage.Find("a")!.TrackedSince);
        Assert.Greater(usage.Find("b")!.TrackedSince, registry.StartedAtUtc.AddMilliseconds(20));
        Assert.AreSame(usage, registry.Find("db", "t"), "a descriptor rebuild keeps the same counters");
    }

    [Test]
    public void CountingStopsWhenDisabled()
    {
        IndexUsageRegistry registry = new(new CamusDBOptions());
        TableIndexUsage usage = registry.Track("db", "t", ["a"]);

        Assert.IsNotNull(usage.BeginRead("a"));
        registry.ApplyOptions(new CamusDBOptions { IndexUsageEnabled = false });
        Assert.IsNull(usage.BeginRead("a"));

        Assert.AreEqual(1, usage.Find("a")!.Reads, "what was counted is kept");
    }
}
