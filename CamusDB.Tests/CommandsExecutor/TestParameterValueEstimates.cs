/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Linq;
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
/// The planner estimates a filter with a bound parameter from the value of the parameter, so a
/// statement with <c>@p</c> gets the estimates and the plan of the same statement with the literal.
///
/// <para>The table <c>items</c> has 2,000 rows. <c>rarity</c> (indexed) and <c>tier</c> (not indexed)
/// hold <c>common</c> on 70 percent of the rows, <c>rare</c> on 20, <c>epic</c> on 8 and
/// <c>legendary</c> on 2. <c>grade</c> (not indexed) goes from 0 to 39, 50 rows each. <c>owner_id</c>
/// points at one of 200 players, and every <c>seen</c> is in January 2020.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestParameterValueEstimates : BaseTest
{
    private sealed record Db(string Name, DatabaseDescriptor Database, CommandExecutor Executor);

    private sealed record PlanRow(string Node, long? EstimatedRows, long? SearchRows);

    private const int Rows = 2000;

    private const int Players = 200;

    private const string Join = "SELECT p.handle, i.payload FROM items i JOIN players p ON p.id = i.owner_id WHERE ";

    /// <summary>
    /// Each filter is written once with <c>{0}</c>, <c>{1}</c> for its constants. The expected count is
    /// the rows of <c>items</c> it keeps, which is also the rows of the join.
    /// </summary>
    private static readonly object[] Filters =
    [
        new object[] { "i.rarity = {0}", new object[] { "common" }, 1400 },
        new object[] { "i.rarity = {0}", new object[] { "legendary" }, 40 },
        new object[] { "i.tier = {0}", new object[] { "common" }, 1400 },
        new object[] { "i.tier = {0}", new object[] { "legendary" }, 40 },
        new object[] { "i.grade >= {0}", new object[] { 4L }, 1800 },
        new object[] { "i.grade BETWEEN {0} AND {1}", new object[] { 0L, 29L }, 1500 },
        new object[] { "i.tier IN ({0}, {1})", new object[] { "common", "rare" }, 1800 },
        new object[] { "i.rarity IN ({0}, {1})", new object[] { "common", "rare" }, 1800 },
        new object[] { "i.tier LIKE {0}", new object[] { "com%" }, 1400 },
        new object[] { "NOT (i.tier LIKE {0})", new object[] { "%n%" }, 560 },
    ];

    [TestCaseSource(nameof(Filters))]
    public async Task JoinFilter_WithAParameter_GetsThePlanOfTheLiteral(string filter, object[] values, int rows)
    {
        Db db = await CreateItems();

        List<PlanRow> literal = await Plan(db, Join + Literal(filter, values));
        List<PlanRow> parameter = await Plan(db, Join + Parameterized(filter, values), Bind(values));

        Assert.That(parameter, Is.EqualTo(literal), filter);

        // Equal plans are no proof on their own: both could hold the fallback of a tenth of the table.
        long search = parameter.Select(r => r.SearchRows).First(r => r is not null)!.Value;
        Assert.That(search, Is.InRange((long)(rows * 0.7), (long)(rows * 1.3)), filter);

        Assert.That(await Count(db, Join + Parameterized(filter, values), Bind(values)), Is.EqualTo(rows), "the rows do not change");
    }

    [Test]
    public async Task JoinFilter_OnTheHeuristicOrder_ReadsTheParameterForTheOperators()
    {
        // With the search off, the operator choice estimates each input itself.
        Db db = await CreateItems(Options with { CostBasedJoinOrderEnabled = false });

        foreach (string value in new[] { "common", "legendary" })
        {
            string sql = "SELECT p.handle, i.payload FROM items i JOIN players p ON p.id = i.owner_id WHERE i.tier = ";
            Assert.That(await Plan(db, sql + "@p0", Bind([value])), Is.EqualTo(await Plan(db, sql + $"'{value}'")), value);
        }
    }

    [TestCase("common", 1400)]
    [TestCase("legendary", 40)]
    public async Task SingleTableFilter_ReadsTheParameterValue(string value, int rows)
    {
        Db db = await CreateItems();

        List<PlanRow> plan = await Plan(db, "SELECT payload FROM items WHERE tier = @p0", Bind([value]));
        long? filter = plan.Where(r => r.Node == "filter").Max(r => r.EstimatedRows);

        Assert.That(filter, Is.EqualTo(rows));
    }

    [Test]
    public async Task SemiJoinInnerFilter_ReadsTheParameterValue()
    {
        Db db = await CreateItems();

        // grade >= 39 keeps the 50 items of the last 5 owners; grade >= 0 keeps every owner.
        foreach (long grade in new[] { 0L, 39L })
        {
            string sql = "SELECT p.handle FROM players p WHERE p.id IN (SELECT i.owner_id FROM items i WHERE i.grade >= ";
            List<PlanRow> literal = await Plan(db, sql + grade + ")");
            List<PlanRow> parameter = await Plan(db, sql + "@p0)", Bind([grade]));

            Assert.That(parameter, Is.EqualTo(literal), $"grade >= {grade}");
            Assert.That(parameter.Any(r => r.Node.Contains("semi-join")), Is.True, string.Join(", ", parameter));
        }
    }

    [Test]
    public async Task PatternUnderOrderByLimit_ReadsTheParameterValue()
    {
        Db db = await CreateItems();

        // The share of rows the pattern keeps decides how far an index that gives the order must read
        // before the LIMIT is full, so it decides between that index and the table scan with a sort.
        foreach (string pattern in new[] { "com%", "leg%" })
        {
            const string Sql = "SELECT payload FROM items WHERE tier LIKE {0} ORDER BY rarity LIMIT 100";
            Assert.That(
                await Plan(db, Parameterized(Sql, [pattern]), Bind([pattern])),
                Is.EqualTo(await Plan(db, Literal(Sql, [pattern]))),
                pattern);
        }
    }

    [Test]
    public async Task StatementClockBound_ReadsTheTimeOfTheStatement()
    {
        Db db = await CreateItems();

        // Every row was seen in 2020, so none is later than now() and all are earlier.
        List<PlanRow> later = await Plan(db, Join + "i.seen > now()");
        Assert.That(later.Select(r => r.SearchRows).First(r => r is not null), Is.EqualTo(1), string.Join(", ", later));

        List<PlanRow> earlier = await Plan(db, Join + "i.seen < now()");
        Assert.That(earlier.Select(r => r.SearchRows).First(r => r is not null), Is.EqualTo(Rows), string.Join(", ", earlier));
    }

    [Test]
    public async Task ParameterWithNoValue_KeepsTheFallback()
    {
        Db db = await CreateItems();

        List<PlanRow> plan = await Plan(db, "SELECT payload FROM items WHERE tier = @missing");
        Assert.That(plan.Where(r => r.Node == "filter").Max(r => r.EstimatedRows), Is.EqualTo(Rows / 10), string.Join(", ", plan));
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    private async Task<Db> CreateItems(CamusDBOptions? options = null)
    {
        // No plan-time read of small leaves: it reads the rows a filter keeps and replaces the
        // estimate that these tests measure.
        (string name, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase((options ?? Options) with { PlanCacheEnabled = false, StatsPlanTimeLookupMaxRows = 0 });
        Db db = new(name, database, executor);

        await Ddl(db, "CREATE TABLE players (id int64 primary key, handle string)");
        await Ddl(db, "CREATE TABLE items (id int64 primary key, rarity string, tier string, grade int64, owner_id int64, seen datetime, payload string)");
        await Ddl(db, "CREATE INDEX items_rarity_idx ON items (rarity)");

        await Exec(db, "INSERT INTO players (id, handle) VALUES " + string.Join(", ", Enumerable.Range(0, Players).Select(p => $"({p}, 'h{p}')")));

        for (int start = 0; start < Rows; start += 250)
        {
            await Exec(db, "INSERT INTO items (id, rarity, tier, grade, owner_id, seen, payload) VALUES " + string.Join(", ",
                Enumerable.Range(start, 250).Select(i => $"({i}, '{Rarity(i)}', '{Rarity(i)}', {i / 50}, {i / 50 * 5 + i % 5}, '2020-01-{1 + i % 28:00}', 'x')")));
        }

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

    private static string Literal(string sql, object[] values) =>
        string.Format(sql, values.Select(v => v is string s ? (object)$"'{s}'" : v).ToArray());

    private static string Parameterized(string sql, object[] values) =>
        string.Format(sql, Enumerable.Range(0, values.Length).Select(i => (object)$"@p{i}").ToArray());

    private static Dictionary<string, ColumnValue> Bind(object[] values)
    {
        Dictionary<string, ColumnValue> parameters = new(values.Length);
        for (int i = 0; i < values.Length; i++)
            parameters[$"@p{i}"] = values[i] is string s ? new ColumnValue(ColumnType.String, s) : new ColumnValue(ColumnType.Integer64, (long)values[i]);

        return parameters;
    }

    /// <summary>The nodes of the plan of <paramref name="sql"/> with their estimates, without the text of the filters.</summary>
    private static async Task<List<PlanRow>> Plan(Db db, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        List<PlanRow> plan = [];
        foreach (QueryResultRow row in await Query(db, (parameters is null && sql.Contains('@') ? "EXPLAIN " : "EXPLAIN (ANALYZE) ") + sql, parameters))
        {
            string detail = row.Row["detail"].StrValue ?? "";
            long? search = null;
            int at = detail.IndexOf("join-order-est-rows=", System.StringComparison.Ordinal);
            if (at >= 0)
                search = long.Parse(new string(detail[(at + "join-order-est-rows=".Length)..].TakeWhile(char.IsDigit).ToArray()));

            ColumnValue estimated = row.Row["estimated_rows"];
            plan.Add(new PlanRow(row.Row["node"].StrValue ?? "", estimated.Type == ColumnType.Integer64 ? estimated.LongValue : null, search));
        }

        return plan;
    }

    private static async Task<int> Count(Db db, string sql, Dictionary<string, ColumnValue> parameters) =>
        (await Query(db, sql, parameters)).Count;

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

    /// <summary>Runs in a read-only transaction, where the planner compares costs and holds no predicate locks.</summary>
    private static async Task<List<QueryResultRow>> Query(Db db, string sql, Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction txn = await db.Database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadOnly);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await db.Executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: txn, database: db.Name, sql: sql, parameters: parameters));

        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in cursor)
            rows.Add(row);

        await db.Database.Transactions.CommitAsync(txn);
        return rows;
    }
}
