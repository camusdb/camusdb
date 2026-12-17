/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading.Tasks;

using NUnit.Framework;
using Nito.AsyncEx;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>ANALYZE</c> builds a histogram and a list of most common values for a <c>uuid</c> column, as
/// for the other ordered types, so the estimates see the skew of a uuid foreign key. Each table has
/// 1,000 rows: one popular owner holds 200 rows, and 100 other owners hold 8 rows each. The distinct
/// count alone prices every owner at 1,000 / 101, about 10 rows.
///
/// <para>The owner ids spread over the whole uuid range, so half of them have the top bit of the high
/// half set. A signed compare of the halves sorts those first; the canonical string order, which is
/// the SQL order, sorts them last.</para>
/// </summary>
[TestFixture]
public sealed class TestUuidColumnStatistics : BaseTest
{
    private sealed record Db(string Name, DatabaseDescriptor Database, CommandExecutor Executor);

    private const int Rows = 1000;
    private const int PopularRows = 200;
    private const int OtherOwners = 100;
    private const int RowsPerOtherOwner = 8;

    /// <summary>The popular owner; its high half has the top bit set.</summary>
    private static readonly Guid Popular = Owner(0);

    [Test]
    public async Task Analyze_BuildsAHistogramAndTheCommonValues_ForAUuidColumn()
    {
        Db db = await CreateTables(Options);

        ColumnHistogram? histogram = await Histogram(db, "items", "owner_id");
        Assert.That(histogram, Is.Not.Null, "ANALYZE must build a histogram for a uuid column");
        Assert.That(histogram!.TotalRows, Is.EqualTo(Rows));
        Assert.That(histogram.Buckets, Is.Not.Empty);

        List<ColumnTopValue>? top = histogram.TopValues;
        Assert.That(top, Is.Not.Null, "the popular owner is a common value");
        Assert.That(top!.Select(v => (Text(v.Value!), v.Rows)), Is.EqualTo(new[] { (Popular.ToString("D"), (long)PopularRows) }),
            "only the popular owner holds more than 1.25 times the average rows");

        // The bounds are in the SQL order of the values, the ordinal order of the canonical strings.
        List<string> bounds = histogram.Buckets.Select(b => Text(b.UpperBound!)).ToList();
        Assert.That(bounds, Is.Ordered.Using((IComparer<string>)StringComparer.Ordinal), "buckets ascend in SQL order");

        List<string> owners = AllOwners().Select(g => g.ToString("D")).OrderBy(s => s, StringComparer.Ordinal).ToList();
        Assert.That(Text(histogram.MinValue!), Is.EqualTo(owners[0]), "the lowest owner in SQL order");
        Assert.That(bounds[^1], Is.EqualTo(owners[^1]), "the highest owner in SQL order");
    }

    [Test]
    public async Task ShowStatistics_ListsTheHistogramOfAUuidColumn()
    {
        Db db = await CreateTables(Options);

        List<QueryResultRow> rows = await Query(db, "SHOW STATISTICS FOR items");
        QueryResultRow owner = rows.Single(r => r.Row["kind"].StrValue == "column" && r.Row["target"].StrValue == "owner_id");

        Assert.That(owner.Row["histogram_buckets"].Type, Is.EqualTo(ColumnType.Integer64));
        Assert.That(owner.Row["histogram_buckets"].LongValue, Is.GreaterThan(0));
        Assert.That(owner.Row["distinct_count"].LongValue, Is.EqualTo(1 + OtherOwners));
    }

    [Test]
    public async Task Equality_OnTheCommonUuid_ReadsItsRows()
    {
        Db db = await CreateTables(Options);

        // A filter: seller_id has the same values as owner_id and no index.
        Assert.That(await FilterEstimate(db, $"SELECT id FROM items WHERE seller_id = '{Popular:D}'"), Is.InRange(180, 220),
            "200 rows; the distinct count alone says 10");
        Assert.That(await FilterEstimate(db, $"SELECT id FROM items WHERE seller_id = '{Owner(7):D}'"), Is.InRange(6, 10),
            "an owner outside the list: the residual, 800 rows over 100 owners");
    }

    [Test]
    public async Task IndexScan_OnTheCommonUuid_ReadsItsRows()
    {
        Db db = await CreateTables(Options);

        // With the right estimate, a table scan can cost less than the index; the forced index keeps
        // the index scan in the plan, so its estimate is the one the test reads.
        List<QueryResultRow> plan = await Query(db, $"EXPLAIN SELECT id FROM items@{{FORCE_INDEX=items_owner}} WHERE owner_id = '{Popular:D}'");
        List<long> scans = plan
            .Where(r => (r.Row["node"].StrValue ?? "").StartsWith("index", StringComparison.Ordinal))
            .Where(r => r.Row.TryGetValue("estimated_rows", out ColumnValue? rows) && rows.Type == ColumnType.Integer64)
            .Select(r => r.Row["estimated_rows"].LongValue)
            .ToList();

        Assert.That(scans, Is.Not.Empty, "the plan must read the owner index:\n" + PlanText(plan));
        Assert.That(scans.Max(), Is.InRange(180, 220), "200 rows; the distinct count alone says 10\n" + PlanText(plan));
    }

    [Test]
    public async Task Join_OfTwoUuidColumnsSkewedOnTheSameValues_IsSizedFromTheLists()
    {
        Db db = await CreateTables(Options);

        // 200 × 200 + 100 × 8 × 8 = 46,400 rows; the textbook 1,000 × 1,000 / 101 = 9,901.
        Assert.That(await JoinEstimate(db), Is.InRange(40_000, 53_000));
    }

    [Test]
    public async Task Statistics_SurviveAReload_WithBothHalvesOfTheUuid()
    {
        Db db = await CreateTables(Options);
        TableDescriptor table = await Table(db, "items");

        db.Executor.Statistics.EvictForTesting(db.Database, table);
        await db.Executor.Statistics.LoadByIdAsync(db.Database, table.Id);

        ColumnHistogram? histogram = db.Executor.Statistics.GetColumnHistogram(db.Database, table, "owner_id");
        Assert.That(histogram, Is.Not.Null, "the histogram is persisted");
        Assert.That(histogram!.TopValues, Is.Not.Null);
        Assert.That(histogram.TopValues!.Select(v => Text(v.Value!)), Is.EqualTo(new[] { Popular.ToString("D") }),
            "the reloaded common value is the same uuid, both halves");

        Assert.That(await FilterEstimate(db, $"SELECT id FROM items WHERE seller_id = '{Popular:D}'"), Is.InRange(180, 220));
    }

    [Test]
    [NonParallelizable]
    public async Task BackgroundAnalyze_BuildsTheUuidHistogram()
    {
        CamusDBOptions options = Options with
        {
            AutoAnalyzeEnabled = true,
            AutoAnalyzeFractionStaleRows = 0.0,
            AutoAnalyzeMinStaleRows = 5,
        };

        Db db = await CreateTables(options, analyze: false);
        TableDescriptor table = await Table(db, "items");

        int analyzed = await db.Executor.RunAutoAnalyzeForTestsAsync();
        Assert.That(analyzed, Is.GreaterThanOrEqualTo(1), "the sweep must analyze the new tables");

        ColumnHistogram? histogram = db.Executor.Statistics.GetColumnHistogram(db.Database, table, "owner_id");
        Assert.That(histogram, Is.Not.Null, "the background path must build a histogram for a uuid column");
        Assert.That(histogram!.TopValues?.Select(v => (Text(v.Value!), v.Rows)), Is.EqualTo(new[] { (Popular.ToString("D"), (long)PopularRows) }));
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    /// <summary>
    /// Owner <paramref name="n"/>: a uuid whose first 32 bits are spread over the whole range by a
    /// multiplicative hash, so about half of the owners have the top bit of the high half set.
    /// </summary>
    private static Guid Owner(int n)
    {
        uint head = unchecked((uint)(n + 1) * 0x9E3779B1u);
        if (n == 0)
            head |= 0x8000_0000u;

        return Guid.Parse($"{head:x8}-{n:x4}-7000-8000-{n:x12}");
    }

    private static IEnumerable<Guid> AllOwners() => Enumerable.Range(0, OtherOwners + 1).Select(Owner);

    /// <summary>The owner of row <paramref name="i"/>: the first 200 rows go to the popular owner, then 8 rows per other owner.</summary>
    private static Guid OwnerOfRow(int i) => i < PopularRows ? Popular : Owner(1 + (i - PopularRows) / RowsPerOtherOwner);

    private static string Text(ScalarBound bound) =>
        new ColumnValue(ColumnType.Uuid, bound.UuidHigh, bound.LongValue).UuidValue!;

    private async Task<Db> CreateTables(CamusDBOptions options, bool analyze = true)
    {
        (string name, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(options with { CostBasedJoinOrderEnabled = true, PlanCacheEnabled = false });
        Db db = new(name, database, executor);

        await Ddl(db, "CREATE TABLE items (id int64 primary key, owner_id uuid, seller_id uuid)");
        await Ddl(db, "CREATE INDEX items_owner ON items (owner_id)");
        await Ddl(db, "CREATE TABLE trades (id int64 primary key, owner_id uuid)");
        await Ddl(db, "CREATE INDEX trades_owner ON trades (owner_id)");

        Assert.That(Enumerable.Range(0, Rows).Select(OwnerOfRow).Distinct().Count(), Is.EqualTo(1 + OtherOwners), "the data has 101 owners");
        Assert.That((Popular.ToByteArray(bigEndian: true)[0] & 0x80) != 0, Is.True, "the popular owner has the top bit set");

        List<string> items = new(Rows);
        List<string> trades = new(Rows);
        for (int i = 0; i < Rows; i++)
        {
            Guid owner = OwnerOfRow(i);
            items.Add($"({i}, CAST('{owner:D}' AS UUID), CAST('{owner:D}' AS UUID))");
            trades.Add($"({i}, CAST('{owner:D}' AS UUID))");
        }

        for (int start = 0; start < Rows; start += 250)
        {
            await Exec(db, "INSERT INTO items (id, owner_id, seller_id) VALUES " + string.Join(", ", items.Skip(start).Take(250)));
            await Exec(db, "INSERT INTO trades (id, owner_id) VALUES " + string.Join(", ", trades.Skip(start).Take(250)));
        }

        if (analyze)
        {
            await Query(db, "ANALYZE items");
            await Query(db, "ANALYZE trades");
        }

        return db;
    }

    private static async Task<TableDescriptor> Table(Db db, string table)
    {
        if (!db.Database.TableDescriptors.TryGetValue(table, out AsyncLazy<TableDescriptor>? lazy))
            throw new InvalidOperationException($"table '{table}' not found");

        return await lazy;
    }

    private static async Task<ColumnHistogram?> Histogram(Db db, string table, string column) =>
        db.Executor.Statistics.GetColumnHistogram(db.Database, await Table(db, table), column);

    private static async Task Ddl(Db db, string sql)
    {
        KvTransaction txn = await db.Database.Transactions.BeginAsync();
        await db.Executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: txn, database: db.Name, sql: sql, parameters: null));
        await db.Database.Transactions.CommitAsync(txn);
    }

    private static async Task Exec(Db db, string sql)
    {
        KvTransaction txn = await db.Database.Transactions.BeginAsync();
        await db.Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: txn, database: db.Name, sql: sql, parameters: null));
        await db.Database.Transactions.CommitAsync(txn);
    }

    /// <summary>The largest <c>estimated_rows</c> of the filter nodes of the plan of <paramref name="sql"/>.</summary>
    private static async Task<long> FilterEstimate(Db db, string sql)
    {
        List<QueryResultRow> plan = await Query(db, "EXPLAIN " + sql);
        List<long> filters = plan
            .Where(r => r.Row.TryGetValue("node", out ColumnValue? node) && node.StrValue == "filter")
            .Where(r => r.Row.TryGetValue("estimated_rows", out ColumnValue? rows) && rows.Type == ColumnType.Integer64)
            .Select(r => r.Row["estimated_rows"].LongValue)
            .ToList();

        Assert.IsNotEmpty(filters, "the plan must filter the column without an index:\n" + PlanText(plan));
        return filters.Max();
    }

    /// <summary>The join-order search's row estimate of the join of the two tables on their owners.</summary>
    private static async Task<long> JoinEstimate(Db db)
    {
        List<QueryResultRow> plan = await Query(db, "EXPLAIN (ANALYZE) SELECT i.id FROM items i, trades t WHERE i.owner_id = t.owner_id");

        foreach (QueryResultRow row in plan)
        {
            string node = row.Row["node"].StrValue ?? "";
            Match match = Regex.Match(row.Row["detail"].StrValue ?? "", @"join-order-est-rows=(\d+)");
            if (node.Contains("join") && match.Success)
                return long.Parse(match.Groups[1].Value);
        }

        Assert.Fail("no join node with a search estimate:\n" + PlanText(plan));
        return 0;
    }

    private static string PlanText(List<QueryResultRow> plan) =>
        string.Join("\n", plan.Select(r => r.Row["node"].StrValue + " " + r.Row["detail"].StrValue +
            (r.Row.TryGetValue("estimated_rows", out ColumnValue? rows) ? " est=" + rows.LongValue : "")));

    private static async Task<List<QueryResultRow>> Query(Db db, string sql)
    {
        KvTransaction txn = await db.Database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: txn, database: db.Name, sql: sql, parameters: null));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        await db.Database.Transactions.CommitAsync(txn);
        return rows;
    }
}
