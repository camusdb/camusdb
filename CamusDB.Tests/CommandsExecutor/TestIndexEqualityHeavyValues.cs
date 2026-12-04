/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using CamusDB.Core.Transactions.Models;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An index scan on an equality reads the share of the value from the statistics, as the filter
/// estimate does, so a common value and a rare one get different estimates through an index too.
///
/// <para>The table <c>items</c> has 2,000 rows. Row <c>i</c> has <c>r = i % 50</c> and
/// <c>q = i / 50</c> (0 to 39). <c>rarity</c> holds <c>common</c> on 70 percent of the rows,
/// <c>rare</c> on 20, <c>epic</c> on 8 and <c>legendary</c> on 2. <c>kind</c> (<c>k0</c> to
/// <c>k4</c>, from <c>q</c>) and <c>grade</c> (<c>q</c>) do not depend on <c>rarity</c>. <c>code</c>
/// has 200 values of 10 rows each, so its statistics keep no common value. <c>owner_id</c> points at
/// one of 200 players, and a quarter of the players are in region <c>eu</c>.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestIndexEqualityHeavyValues : BaseTest
{
    private sealed record Db(string Name, DatabaseDescriptor Database, CommandExecutor Executor);

    private const int Rows = 2000;

    private const int Players = 200;

    [Test]
    public async Task IndexEquality_OnEachValueOfASkewedColumn_ReadsItsShare()
    {
        Db db = await CreateItems();

        // Rows / NDV would say 500 for each of the four values.
        Assert.That(await IndexEstimate(db, "items_rarity_idx", "rarity = 'common'"), Is.InRange(1120, 1680), "70 percent: 1,400 rows");
        Assert.That(await IndexEstimate(db, "items_rarity_idx", "rarity = 'rare'"), Is.InRange(320, 480), "20 percent: 400 rows");
        Assert.That(await IndexEstimate(db, "items_rarity_idx", "rarity = 'epic'"), Is.InRange(128, 192), "8 percent: 160 rows");
        Assert.That(await IndexEstimate(db, "items_rarity_idx", "rarity = 'legendary'"), Is.InRange(32, 48), "2 percent: 40 rows");

        // The statistics list every value of the column, so a value outside the list holds no row.
        Assert.That(await IndexEstimate(db, "items_rarity_idx", "rarity = 'mythic'"), Is.EqualTo(1), "a value the statistics did not see");
    }

    [Test]
    public async Task IndexEquality_GivesTheSameEstimateAsTheFilter()
    {
        Db db = await CreateItems();

        // The same rarity values in a table with no index on the column, so its plan filters them.
        await Ddl(db, "CREATE TABLE plain (id int64 primary key, rarity string)");
        for (int start = 0; start < Rows; start += 250)
            await Exec(db, "INSERT INTO plain (id, rarity) VALUES " + string.Join(", ", Enumerable.Range(start, 250).Select(i => $"({i}, '{Rarity(i)}')")));
        await Query(db, "ANALYZE plain");

        foreach (string value in new[] { "common", "rare", "epic", "legendary" })
        {
            long index = await IndexEstimate(db, "items_rarity_idx", $"rarity = '{value}'");
            long filter = await FilterEstimate(db, $"SELECT id FROM plain WHERE rarity = '{value}'");
            Assert.That(index, Is.EqualTo(filter), value);
        }
    }

    [Test]
    public async Task IndexEquality_OnAColumnWithoutCommonValues_KeepsTheDistinctCount()
    {
        Db db = await CreateItems();

        Assert.That(await IndexEstimate(db, "items_code_idx", "code = 'c7'"), Is.EqualTo(Rows / 200), "rows / NDV");

        string trace = await IndexTrace(db, "items_code_idx", "code = 'c7'");
        Assert.That(trace, Does.Contain("\"rule\":\"index-equality-ndv\""), trace);
        Assert.That(trace, Does.Contain("\"divided\":true"), trace);
    }

    [Test]
    public async Task IndexEquality_OnAHeavyValue_IsTracedAsTheFilterRuleOnTheIndexStage()
    {
        Db db = await CreateItems();

        string trace = await IndexTrace(db, "items_rarity_idx", "rarity = 'legendary'");
        using JsonDocument json = JsonDocument.Parse(trace);
        JsonElement root = json.RootElement;
        Assert.That(root.GetProperty("rule").GetString(), Is.EqualTo("equality-heavy"), trace);

        JsonElement factor = root.GetProperty("factors")[0];
        Assert.That(factor.GetProperty("stage").GetString(), Is.EqualTo("index"), trace);
        Assert.That(factor.GetProperty("column").GetString(), Is.EqualTo("rarity"), trace);
        Assert.That(factor.GetProperty("sel").GetDouble(), Is.EqualTo(0.02).Within(1e-9), trace);
        Assert.That(root.GetProperty("estimate").GetDouble(), Is.EqualTo(40), trace);
    }

    /// <summary>
    /// An equality on all the key columns of a composite index keeps <c>rows / KeyNdv</c>, as the
    /// filter estimate does for the same equalities. A common first value often has more distinct
    /// values of the next column than a rare one, so the key count is not scaled by its share.
    /// </summary>
    [Test]
    public async Task CompositeEquality_KeepsTheKeyDistinctCount()
    {
        Db db = await CreateItems();

        // 4 rarities by 5 kinds: 20 keys.
        Assert.That(await IndexEstimate(db, "items_rarity_kind_idx", "rarity = 'common' AND kind = 'k0'"), Is.EqualTo(Rows / 20));
        Assert.That(await IndexEstimate(db, "items_rarity_kind_idx", "rarity = 'legendary' AND kind = 'k0'"), Is.EqualTo(Rows / 20));

        string trace = await IndexTrace(db, "items_rarity_kind_idx", "rarity = 'legendary' AND kind = 'k0'");
        Assert.That(trace, Does.Contain("\"rule\":\"index-equality-key-ndv\""), trace);
    }

    [Test]
    public async Task EqualityPrefixAndRange_OnASkewedFirstColumn_ReadsItsShare()
    {
        Db db = await CreateItems();

        // grade >= 20 keeps half of the rows of each value. 1 / NDV for the prefix would say 250 for both.
        Assert.That(await IndexEstimate(db, "items_rarity_grade_idx", "rarity = 'common' AND grade >= 20"), Is.InRange(560, 840), "700 rows");
        Assert.That(await IndexEstimate(db, "items_rarity_grade_idx", "rarity = 'legendary' AND grade >= 20"), Is.InRange(16, 24), "20 rows");
    }

    /// <summary>
    /// The plan of a read-only transaction compares the costs. A Serializable read-write statement
    /// keeps an equality seek whatever its rows, so that its predicate lock covers the rows it names.
    /// </summary>
    [Test]
    public async Task AccessPath_ScansTheTableForACommonValue_AndSeeksTheIndexForARareOne()
    {
        Db db = await CreateItems();

        List<string> common = await PlanNodes(db, "SELECT id, code FROM items WHERE rarity = 'common'");
        Assert.That(common, Does.Not.Contain("index-range-scan"), "1,400 of 2,000 rows: " + string.Join(", ", common));

        List<string> legendary = await PlanNodes(db, "SELECT id, code FROM items WHERE rarity = 'legendary'");
        Assert.That(legendary, Does.Contain("index-range-scan"), "40 of 2,000 rows: " + string.Join(", ", legendary));
    }

    [Test]
    public async Task JoinOrderSearch_StartsFromTheShareOfTheIndexedValue()
    {
        Db db = await CreateItems();

        // 40 legendary items, joined to the quarter of the players in eu: 40 × 50 / 200 = 10. The
        // search read 500 items for the leaf before (2,000 / 4) and said 125.
        long legendary = await JoinSearchEstimate(db,
            "SELECT p.handle, i.kind FROM items i JOIN players p ON p.id = i.owner_id WHERE p.region = 'eu' AND i.rarity = 'legendary'");
        Assert.That(legendary, Is.InRange(7, 14));

        // 1,400 common items: 350.
        long common = await JoinSearchEstimate(db,
            "SELECT p.handle, i.kind FROM items i JOIN players p ON p.id = i.owner_id WHERE p.region = 'eu' AND i.rarity = 'common'");
        Assert.That(common, Is.InRange(280, 420));
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    private async Task<Db> CreateItems()
    {
        // No plan-time read of small leaves: it reads the kept rows of a filter such as
        // rarity = 'legendary' and replaces the estimate that these tests measure.
        (string name, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(Options with { PlanCacheEnabled = false, StatsPlanTimeLookupMaxRows = 0 });
        Db db = new(name, database, executor);

        await Ddl(db, "CREATE TABLE players (id int64 primary key, handle string, region string)");
        await Ddl(db, "CREATE TABLE items (id int64 primary key, rarity string, kind string, grade int64, code string, owner_id int64)");
        await Ddl(db, "CREATE INDEX items_rarity_idx ON items (rarity)");
        await Ddl(db, "CREATE INDEX items_rarity_kind_idx ON items (rarity, kind)");
        await Ddl(db, "CREATE INDEX items_rarity_grade_idx ON items (rarity, grade)");
        await Ddl(db, "CREATE INDEX items_code_idx ON items (code)");

        List<string> players = new(Players);
        for (int p = 0; p < Players; p++)
            players.Add($"({p}, 'h{p}', '{(p % 4 == 0 ? "eu" : p % 4 == 1 ? "us" : p % 4 == 2 ? "apac" : "latam")}')");
        await Exec(db, "INSERT INTO players (id, handle, region) VALUES " + string.Join(", ", players));

        List<string> items = new(Rows);
        for (int i = 0; i < Rows; i++)
        {
            int r = i % 50;
            int q = i / 50;
            int owner = q * 5 + r % 5;
            items.Add($"({i}, '{Rarity(i)}', 'k{q % 5}', {q}, 'c{i % 200}', {owner})");
        }

        for (int start = 0; start < items.Count; start += 250)
            await Exec(db, "INSERT INTO items (id, rarity, kind, grade, code, owner_id) VALUES " + string.Join(", ", items.Skip(start).Take(250)));

        await Query(db, "ANALYZE players");
        await Query(db, "ANALYZE items");
        return db;
    }

    // 70, 20, 8 and 2 percent of each run of 50 rows.
    private static string Rarity(int i)
    {
        int r = i % 50;
        return r < 35 ? "common" : r < 45 ? "rare" : r < 49 ? "epic" : "legendary";
    }

    /// <summary>The <c>estimated_rows</c> of the index scan that <paramref name="index"/> makes for <paramref name="where"/>.</summary>
    private static async Task<long> IndexEstimate(Db db, string index, string where)
    {
        QueryResultRow scan = await IndexScanRow(db, "EXPLAIN", index, where);
        return scan.Row["estimated_rows"].LongValue;
    }

    /// <summary>The <c>estimate_trace</c> of the index scan that <paramref name="index"/> makes for <paramref name="where"/>.</summary>
    private static async Task<string> IndexTrace(Db db, string index, string where)
    {
        QueryResultRow scan = await IndexScanRow(db, "EXPLAIN (ANALYZE)", index, where);
        return scan.Row["estimate_trace"].StrValue ?? "";
    }

    private static async Task<QueryResultRow> IndexScanRow(Db db, string explain, string index, string where)
    {
        List<QueryResultRow> plan = await Query(db, $"{explain} SELECT id FROM items@{{FORCE_INDEX={index}}} WHERE {where}");
        List<QueryResultRow> scans = plan.Where(r => r.Row["node"].StrValue == "index-range-scan").ToList();
        Assert.That(scans, Has.Count.EqualTo(1), Dump(plan));
        return scans[0];
    }

    /// <summary>The largest <c>estimated_rows</c> of the filter nodes of the plan of <paramref name="sql"/>.</summary>
    private static async Task<long> FilterEstimate(Db db, string sql)
    {
        List<QueryResultRow> plan = await Query(db, "EXPLAIN " + sql);
        List<long> filters = plan
            .Where(r => r.Row["node"].StrValue == "filter" && r.Row["estimated_rows"].Type == ColumnType.Integer64)
            .Select(r => r.Row["estimated_rows"].LongValue)
            .ToList();

        Assert.IsNotEmpty(filters, Dump(plan));
        return filters.Max();
    }

    /// <summary>The node names of the plan of <paramref name="sql"/> in a read-only transaction.</summary>
    private static async Task<List<string>> PlanNodes(Db db, string sql)
    {
        KvTransaction txn = await db.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: txn, database: db.Name, sql: "EXPLAIN " + sql, parameters: null));

        List<string> nodes = [];
        await foreach (QueryResultRow row in cursor)
            nodes.Add(row.Row["node"].StrValue ?? "");

        await db.Database.Transactions.CommitAsync(txn);
        return nodes;
    }

    /// <summary>The <c>join-order-est-rows=</c> of the root join of the plan of <paramref name="sql"/>.</summary>
    private static async Task<long> JoinSearchEstimate(Db db, string sql)
    {
        List<QueryResultRow> plan = await Query(db, "EXPLAIN (ANALYZE) " + sql);
        string detail = plan.Select(r => r.Row["detail"].StrValue ?? "").FirstOrDefault(d => d.Contains("join-order-est-rows=")) ?? "";
        Assert.That(detail, Does.Contain("join-order-est-rows="), Dump(plan));

        string tail = detail[(detail.IndexOf("join-order-est-rows=") + "join-order-est-rows=".Length)..];
        return long.Parse(new string(tail.TakeWhile(char.IsDigit).ToArray()));
    }

    private static string Dump(List<QueryResultRow> plan) =>
        string.Join("\n", plan.Select(r => r.Row["node"].StrValue + " " + r.Row["detail"].StrValue + " est=" + (r.Row.TryGetValue("estimated_rows", out ColumnValue? e) ? e.LongValue : -1)));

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
