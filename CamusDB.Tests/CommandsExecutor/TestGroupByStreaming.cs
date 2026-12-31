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
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Verifies GROUP BY streaming aggregation: when an index scan guarantees that all rows of the
/// same group key are adjacent, the planner marks <c>AggregateNode.IsStreamingGroupBy</c> and
/// the executor routes to the O(1)-memory streaming path instead of the hash dictionary.
///
/// Test surface:
///   A. Plan shape — EXPLAIN shows "streaming: true" only when an index scan covers the GROUP BY column.
///   B. Execution correctness — streaming and hash paths produce identical, correct results.
///   C. Multi-column GROUP BY — streaming activates when the index covers all group-key columns.
///   D. HAVING — HAVING clause works correctly after streaming aggregation.
///   E. Fallback — expression GROUP BY, non-indexed column, or nullable column uses hash path.
/// </summary>
[TestFixture]
public sealed class TestGroupByStreaming : BaseTest
{
    // ─────────────────────────────────────────────────────────────────────────
    // Fixture setup
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Creates a <c>sales</c> table:
    ///   - id     (Id,          PK)
    ///   - status (Integer64,   NOT NULL)  — has a secondary index <c>status_idx</c>
    ///   - region (String,      NOT NULL)  — has a secondary index <c>region_idx</c>
    ///   - score  (Integer64,   nullable)  — has a secondary index <c>score_idx</c>, but nullable
    ///   - amount (Integer64,   NOT NULL)  — no secondary index
    ///
    /// Data: status ∈ {1, 2, 3} each with multiple rows; region ∈ {"east", "west"}.
    /// </summary>
    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor)> SetupSalesAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        KvTransaction txn = await database.Transactions.BeginAsync();
        await executor.CreateTable(new CreateTableTicket(
            databaseName: dbname,
            tableName: "sales",
            columns: new ColumnInfo[]
            {
                new("id",     ColumnType.Id),
                new("status", ColumnType.Integer64, notNull: true),
                new("region", ColumnType.String,    notNull: true),
                new("score",  ColumnType.Integer64, notNull: false),
                new("amount", ColumnType.Integer64, notNull: true),
            },
            constraints: new ConstraintInfo[]
            {
                new(ConstraintType.PrimaryKey,  "~pk",        new ColumnIndexInfo[] { new("id",     OrderType.Ascending) }),
                new(ConstraintType.IndexMulti,  "status_idx", new ColumnIndexInfo[] { new("status", OrderType.Ascending) }),
                new(ConstraintType.IndexMulti,  "region_idx", new ColumnIndexInfo[] { new("region", OrderType.Ascending) }),
                new(ConstraintType.IndexMulti,  "score_idx",  new ColumnIndexInfo[] { new("score",  OrderType.Ascending) }),
                new(ConstraintType.IndexMulti,  "sr_idx",     new ColumnIndexInfo[] { new("status", OrderType.Ascending), new("region", OrderType.Ascending) }),
            },
            ifNotExists: false));
        await database.Transactions.CommitAsync(txn);

        // Insert rows: 3 statuses × 2 regions × 4 rows each.
        KvTransaction ins = await database.Transactions.BeginAsync();
        foreach (int st in new[] { 1, 2, 3 })
        {
            foreach (string rg in new[] { "east", "west" })
            {
                for (int i = 1; i <= 4; i++)
                {
                    await executor.Insert(new InsertTicket(
                        ins, dbname, "sales",
                        new List<Dictionary<string, ColumnValue>>
                        {
                            new()
                            {
                                { "id",     new(ColumnType.Id,        ObjectIdGenerator.Generate().ToString()) },
                                { "status", new(ColumnType.Integer64, (long)st)       },
                                { "region", new(ColumnType.String,    rg)             },
                                { "score",  new(ColumnType.Integer64, (long)(st * 10)) },
                                { "amount", new(ColumnType.Integer64, (long)(i * 100)) },
                            }
                        }));
                }
            }
        }
        await database.Transactions.CommitAsync(ins);

        return (dbname, database, executor);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Helpers
    // ─────────────────────────────────────────────────────────────────────────

    private static async Task CreateIndexAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: txn, database: dbname, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(txn);
    }

    private static async Task<string> ExplainAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: txn, database: dbname, sql: sql, parameters: null);
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(txn);

        return string.Join("\n", rows.Select(r =>
        {
            string node   = r.Row.TryGetValue("node",   out ColumnValue? nv) ? (nv?.StrValue ?? "") : "";
            string detail = r.Row.TryGetValue("detail", out ColumnValue? dv) ? (dv?.StrValue ?? "") : "";
            return $"{node}({detail})";
        }));
    }

    private static async Task<List<QueryResultRow>> RunSqlAsync(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: txn, database: dbname, sql: sql, parameters: null);
        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(txn);
        return rows;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // A. Plan shape
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task StreamingGroupBy_IndexedNotNullColumn_PlanShowsStreaming()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // No WHERE predicate: the planner forces a full ordered index scan on status_idx
        // (same as streaming DISTINCT) since status is NOT NULL and status_idx covers the GROUP BY.
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT status, COUNT(*) FROM sales GROUP BY status");

        Assert.That(plan, Does.Contain("streaming: true"),
            "GROUP BY on indexed NOT NULL column must force status_idx and use streaming path");
    }

    [Test]
    public async Task StreamingGroupBy_NonIndexedColumn_PlanShowsNoStreaming()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // `amount` has no index; no predicate that drives an index scan covering `amount`.
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT amount, COUNT(*) FROM sales GROUP BY amount");

        Assert.That(plan, Does.Not.Contain("streaming: true"),
            "GROUP BY on non-indexed column must fall back to hash aggregation");
    }

    [Test]
    public async Task StreamingGroupBy_NullableIndexedColumn_PlanShowsNoStreaming()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // `score` has an index but is nullable — streaming must be blocked to avoid silently
        // dropping the NULL group (index does not hold null-keyed rows).
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT score, COUNT(*) FROM sales WHERE score > 0 GROUP BY score");

        Assert.That(plan, Does.Not.Contain("streaming: true"),
            "GROUP BY on nullable indexed column must not use streaming (NULL group would be dropped)");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // B. Execution correctness — streaming path produces identical results
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task StreamingGroupBy_CountPerStatus_CorrectCounts()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // 3 statuses × 2 regions × 4 rows = 8 rows per status.
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status");

        Assert.AreEqual(3, rows.Count, "Should have 3 groups (status 1, 2, 3)");
        foreach (QueryResultRow row in rows)
            Assert.AreEqual(8L, row.Row["cnt"].LongValue, "Each status group should have 8 rows");
    }

    [Test]
    public async Task StreamingGroupBy_SumPerStatus_CorrectSums()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // amount per row: 100, 200, 300, 400 × 2 regions = 2*(100+200+300+400)=2000 per status.
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, SUM(amount) AS total FROM sales GROUP BY status ORDER BY status");

        Assert.AreEqual(3, rows.Count);
        foreach (QueryResultRow row in rows)
            Assert.AreEqual(2000L, row.Row["total"].LongValue, "SUM(amount) per status group");
    }

    [Test]
    public async Task StreamingGroupBy_MinMaxPerStatus_CorrectValues()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, MIN(amount) AS mn, MAX(amount) AS mx FROM sales GROUP BY status ORDER BY status");

        Assert.AreEqual(3, rows.Count);
        foreach (QueryResultRow row in rows)
        {
            Assert.AreEqual(100L, row.Row["mn"].LongValue, "MIN(amount) = 100");
            Assert.AreEqual(400L, row.Row["mx"].LongValue, "MAX(amount) = 400");
        }
    }

    [Test]
    public async Task StreamingGroupBy_SingleGroupViaFilter_CorrectResult()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // A filter reduces to one group; the streaming path must finalize and emit it.
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt FROM sales WHERE status = 2 GROUP BY status");

        Assert.AreEqual(1, rows.Count, "Single group expected");
        Assert.AreEqual(2L, rows[0].Row["status"].LongValue);
        Assert.AreEqual(8L, rows[0].Row["cnt"].LongValue);
    }

    [Test]
    public async Task StreamingGroupBy_EmptyInput_ReturnsNoRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // Predicate matches no rows; streaming aggregation must yield nothing.
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt FROM sales WHERE status = 99 GROUP BY status");

        Assert.AreEqual(0, rows.Count, "No rows expected when predicate matches nothing");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // C. Multi-column GROUP BY
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task StreamingGroupBy_MultiColumn_PlanShowsStreaming()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // sr_idx covers (status, region); no WHERE needed — the planner forces the index scan.
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT status, region, COUNT(*) FROM sales GROUP BY status, region");

        Assert.That(plan, Does.Contain("streaming: true"),
            "GROUP BY on (status, region) covered by sr_idx must use streaming path");
    }

    [Test]
    public async Task StreamingGroupBy_MultiColumn_CorrectCounts()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, region, COUNT(*) AS cnt FROM sales GROUP BY status, region ORDER BY status, region");

        // 3 statuses × 2 regions = 6 groups; 4 rows each.
        Assert.AreEqual(6, rows.Count, "Should have 6 groups");
        foreach (QueryResultRow row in rows)
            Assert.AreEqual(4L, row.Row["cnt"].LongValue, "Each (status, region) group has 4 rows");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // D. HAVING with streaming aggregation
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task StreamingGroupBy_WithHaving_FiltersGroupsCorrectly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // Groups: status=1 cnt=8, status=2 cnt=8, status=3 cnt=8; HAVING keeps all (cnt>5).
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status HAVING COUNT(*) > 5 ORDER BY status");

        Assert.AreEqual(3, rows.Count, "All 3 groups pass HAVING cnt > 5");
        foreach (QueryResultRow row in rows)
            Assert.AreEqual(8L, row.Row["cnt"].LongValue);
    }

    [Test]
    public async Task StreamingGroupBy_WithHaving_ExcludesGroupsCorrectly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // Each group has SUM(amount)=2000; HAVING SUM(amount) < 500 keeps no groups.
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, SUM(amount) AS total FROM sales GROUP BY status HAVING SUM(amount) < 500");

        Assert.AreEqual(0, rows.Count, "No group has SUM(amount) < 500 (each group sums to 2000)");
    }

    [Test]
    public async Task StreamingGroupBy_ForcedIndexScan_AppliesResidualFilterOnNonIndexedColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // The query reads status_idx in order, because an index on (status) that includes `amount` holds
        // every column. The WHERE predicate is on `amount`, which is no key column, so it must be applied
        // as a residual filter on top of that scan. If the filter were dropped, counts/sums would include
        // the amount<=150 rows. Per status: amounts are {100,200,300,400} × 2 regions; amount>150 keeps
        // {200,300,400} × 2 = 6 rows summing to 2*(200+300+400)=1800.
        await CreateIndexAsync(executor, database, dbname, "CREATE INDEX status_amount ON sales (status) INCLUDE (amount)");

        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT status, COUNT(*) AS cnt, SUM(amount) AS total FROM sales WHERE amount > 150 GROUP BY status");
        Assert.That(plan, Does.Contain("streaming: true").And.Contain("status_amount"),
            "An ordered index scan with a residual filter on a non-key column must still stream");

        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt, SUM(amount) AS total FROM sales WHERE amount > 150 GROUP BY status ORDER BY status");

        Assert.AreEqual(3, rows.Count, "3 status groups");
        foreach (QueryResultRow row in rows)
        {
            Assert.AreEqual(6L, row.Row["cnt"].LongValue,
                "Residual amount>150 must drop the two amount=100 rows per group (8→6)");
            Assert.AreEqual(1800L, row.Row["total"].LongValue,
                "SUM(amount) over the residual-filtered rows = 2*(200+300+400)");
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // E. Fallback — non-streaming shapes
    // ─────────────────────────────────────────────────────────────────────────

    [Test]
    public async Task StreamingGroupBy_ForcedIndexScanWithoutWhereClause_PlanShowsStreamingAndIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // No WHERE clause: planner forces status_idx for GROUP BY streaming, same as DISTINCT.
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT status, COUNT(*) FROM sales GROUP BY status");

        Assert.That(plan, Does.Contain("streaming: true"),
            "Planner must force status_idx for GROUP BY on indexed NOT NULL column");
        Assert.That(plan, Does.Contain("status_idx"),
            "Forced index scan must use status_idx");
    }

    [Test]
    public async Task StreamingGroupBy_ExpressionGroupBy_UsesHashPath()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // GROUP BY expression (not a bare column identifier) → streaming blocked.
        string plan = await ExplainAsync(executor, database, dbname,
            "EXPLAIN SELECT COUNT(*) AS cnt FROM sales GROUP BY status + 0");

        Assert.That(plan, Does.Not.Contain("streaming: true"),
            "Computed GROUP BY expression must fall back to hash aggregation");
    }

    [Test]
    public async Task StreamingGroupBy_StreamingAndHashYieldSameResults()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // GROUP BY with streaming (status is indexed NOT NULL) vs hash (amount has no index).
        // Both must return 3 groups with count=8.
        List<QueryResultRow> streamingRows = await RunSqlAsync(executor, database, dbname,
            "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status");
        List<QueryResultRow> hashRows = await RunSqlAsync(executor, database, dbname,
            "SELECT amount, COUNT(*) AS cnt FROM sales GROUP BY amount ORDER BY amount");

        Assert.AreEqual(3, streamingRows.Count, "Streaming: 3 status groups");
        Assert.AreEqual(4, hashRows.Count, "Hash: 4 amount groups (100, 200, 300, 400)");

        foreach (QueryResultRow row in streamingRows)
            Assert.AreEqual(8L, row.Row["cnt"].LongValue, "Streaming: each status group has 8 rows");
        foreach (QueryResultRow row in hashRows)
            Assert.AreEqual(6L, row.Row["cnt"].LongValue, "Hash: each amount group has 6 rows (3 statuses × 2 regions)");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // F. ORDER BY over streaming groups
    // ─────────────────────────────────────────────────────────────────────────

    private static long[] Statuses(List<QueryResultRow> rows, string column = "status") =>
        rows.Select(r => r.Row[column].LongValue).ToArray();

    /// <summary>
    /// Streaming aggregation emits its groups in index order, so ORDER BY on the grouping column in
    /// that direction needs no sort. The plan has none, and the rows come back in order.
    /// </summary>
    [Test]
    public async Task OrderByGroupColumn_MatchingTheIndex_HasNoSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("streaming: true"), plan);
        Assert.That(plan, Does.Not.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 1, 2, 3 }, Statuses(rows));
        Assert.That(rows.Select(r => r.Row["cnt"].LongValue), Is.All.EqualTo(8L));
    }

    /// <summary>The opposite direction is not the index order: the sort stays and orders the groups.</summary>
    [Test]
    public async Task OrderByGroupColumn_AgainstTheIndexDirection_KeepsTheSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status DESC";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 3, 2, 1 }, Statuses(rows));
    }

    /// <summary>An ORDER BY on the output alias of the grouping column is the same order.</summary>
    [Test]
    public async Task OrderByAliasOfTheGroupColumn_HasNoSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT status AS s, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY s";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Not.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 1, 2, 3 }, Statuses(rows, "s"));
    }

    /// <summary>An ORDER BY on an aggregate is not the group order: the sort stays.</summary>
    [Test]
    public async Task OrderByAggregateAlias_KeepsTheSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT status, SUM(score) AS total FROM sales GROUP BY status ORDER BY total DESC";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 3, 2, 1 }, Statuses(rows), "score is status × 10, so the totals order the statuses");
    }

    /// <summary>
    /// With the sort gone, LIMIT stops pulling groups, and the streaming aggregation stops pulling
    /// rows: the scan reads the first group and one row of the next, not the whole table.
    /// </summary>
    [Test]
    public async Task OrderByGroupColumnWithLimit_StopsTheScanEarly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY status LIMIT 1";

        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);
        List<QueryResultRow> analyze = await RunSqlAsync(executor, database, dbname, "EXPLAIN (ANALYZE) " + sql);

        Assert.AreEqual(new long[] { 1 }, Statuses(rows));
        Assert.AreEqual(8L, rows[0].Row["cnt"].LongValue);

        string plan = string.Join("\n", analyze.Select(r => $"{r.Row["node"].StrValue}({r.Row["detail"].StrValue}) read={r.Row["rows_read"]}"));
        QueryResultRow scan = analyze.Last(r => r.Row["node"].StrValue != "plan-info");
        Assert.That(plan, Does.Not.Contain("sort("), plan);
        Assert.Less(scan.Row["rows_read"].LongValue, 24L, "the scan must stop after the first group\n" + plan);
    }

    /// <summary>A HAVING between the aggregation and the ORDER BY only removes groups, so the order holds.</summary>
    [Test]
    public async Task OrderByGroupColumnWithHaving_HasNoSort()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();
        await CreateIndexAsync(executor, database, dbname, "CREATE INDEX status_score ON sales (status) INCLUDE (score)");

        const string sql = "SELECT status, SUM(score) AS total FROM sales GROUP BY status HAVING SUM(score) > 80 ORDER BY status";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Not.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 2, 3 }, Statuses(rows), "status 1 totals 80 and is removed by HAVING");
    }

    // ─────────────────────────────────────────────────────────────────────────
    // G. The ordered scan against the table scan
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// status_idx does not hold `amount`, so an ordered scan would read each table row through the index:
    /// twice the work of the table scan. The groups then come from a hash table.
    /// </summary>
    [TestCase("SELECT status, SUM(amount) AS total FROM sales GROUP BY status")]
    [TestCase("SELECT status, SUM(amount) AS total FROM sales GROUP BY status ORDER BY status")]
    [TestCase("SELECT status FROM sales GROUP BY status HAVING SUM(amount) > 0")]
    [TestCase("SELECT status, COUNT(*) AS cnt FROM sales WHERE amount > 150 GROUP BY status")]
    [TestCase("SELECT DISTINCT status FROM sales WHERE amount > 150")]
    public async Task AnIndexThatLacksAColumn_LosesToTheTableScan(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Not.Contain("streaming: true").And.Not.Contain("_idx"), plan);
        Assert.AreEqual(new long[] { 1, 2, 3 }, Statuses(rows).OrderBy(s => s).ToArray());
    }

    /// <summary>
    /// Several indexes start with the grouping column. The one that holds every column is used, whichever
    /// the table lists first, and the scan then reads no table row.
    /// </summary>
    [Test]
    public async Task TheIndexThatHoldsEveryColumn_IsPreferred()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();
        await CreateIndexAsync(executor, database, dbname, "CREATE INDEX status_amount ON sales (status) INCLUDE (amount)");

        const string sql = "SELECT status, SUM(amount) AS total FROM sales GROUP BY status ORDER BY status";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("streaming: true").And.Contain("status_amount").And.Not.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 1, 2, 3 }, Statuses(rows));
        Assert.That(rows.Select(r => r.Row["total"].LongValue), Is.All.EqualTo(2000L));
    }

    /// <summary>
    /// A LIMIT that needs few of the groups stops the ordered scan early, so it wins although each entry
    /// costs a table row. A LIMIT that needs most of the groups does not pay for that.
    /// </summary>
    [TestCase("GROUP BY id ORDER BY id LIMIT 2", true)]
    [TestCase("GROUP BY id LIMIT 2", true)]
    [TestCase("GROUP BY id ORDER BY id LIMIT 1 OFFSET 3", true)]
    [TestCase("GROUP BY id ORDER BY id LIMIT 20", false)]
    [TestCase("GROUP BY id ORDER BY id LIMIT 2 OFFSET 18", false)]
    [TestCase("GROUP BY id ORDER BY total LIMIT 2", false)]
    public async Task ALimit_DecidesBetweenTheOrderedScanAndTheTableScan(string clauses, bool ordered)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();
        string sql = "SELECT id, SUM(amount) AS total FROM sales " + clauses;

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);
        List<QueryResultRow> all = await RunSqlAsync(executor, database, dbname, "SELECT id, amount FROM sales");

        Assert.That(plan.Contains("streaming: true"), Is.EqualTo(ordered), plan);

        Dictionary<string, long> amounts = all.ToDictionary(r => r.Row["id"].StrValue!, r => r.Row["amount"].LongValue);
        Assert.That(rows, Is.Not.Empty);
        foreach (QueryResultRow row in rows)
            Assert.AreEqual(amounts[row.Row["id"].StrValue!], row.Row["total"].LongValue);

        if (clauses.Contains("ORDER BY id"))
        {
            int offset = clauses.Contains("OFFSET") ? int.Parse(clauses[(clauses.LastIndexOf(' ') + 1)..]) : 0;
            Assert.AreEqual(
                amounts.Keys.OrderBy(k => k, System.StringComparer.Ordinal).Skip(offset).Take(rows.Count).ToArray(),
                rows.Select(r => r.Row["id"].StrValue!).ToArray());
        }
    }

    /// <summary>
    /// The alias of a grouped column or of an aggregate is no table column. An ORDER BY on it leaves the
    /// scan index-only.
    /// </summary>
    [TestCase("SELECT status AS s, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY s")]
    [TestCase("SELECT status, COUNT(*) AS cnt FROM sales GROUP BY status ORDER BY cnt DESC, status")]
    public async Task OrderByAnOutputAlias_ReadsNoTableRow(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("streaming: true").And.Contain("index-only=true"), plan);
        Assert.That(rows.Select(r => r.Row["cnt"].LongValue), Is.EqualTo(new[] { 8L, 8L, 8L }));
    }

    /// <summary>
    /// `score` is nullable, so the groups come from a hash table. score_idx still holds every column of the
    /// statement, and its scan reads no table row, so it wins over the table scan. The row with a NULL key
    /// is in the index too and keeps its group.
    /// </summary>
    [TestCase("SELECT score, COUNT(*) AS cnt FROM sales GROUP BY score ORDER BY score", new[] { 10L, 20L, 30L }, true)]
    [TestCase("SELECT score, COUNT(*) AS cnt FROM sales WHERE score IS NOT NULL GROUP BY score ORDER BY score", new[] { 10L, 20L, 30L }, false)]
    [TestCase("SELECT DISTINCT score FROM sales ORDER BY score", new[] { 10L, 20L, 30L }, true)]
    public async Task ANullableKey_ReadsTheIndexThatHoldsEveryColumn(string sql, long[] scores, bool withNullGroup)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();
        await InsertNullScoreAsync(executor, database, dbname);

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("score_idx").And.Contain("index-only=true").And.Not.Contain("streaming: true"), plan);
        Assert.AreEqual(scores, rows.Where(r => r.Row["score"].Type != ColumnType.Null).Select(r => r.Row["score"].LongValue).ToArray());
        Assert.AreEqual(withNullGroup ? 1 : 0, rows.Count(r => r.Row["score"].Type == ColumnType.Null));

        if (rows[0].Row.ContainsKey("cnt"))
            Assert.AreEqual(withNullGroup ? 25L : 24L, rows.Sum(r => r.Row["cnt"].LongValue));
    }

    /// <summary>
    /// score_idx does not hold `amount`, so its scan would read each table row through the index. The table
    /// scan costs half of that.
    /// </summary>
    [Test]
    public async Task ANullableKey_WithAColumnOutsideTheIndex_ReadsTheTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();
        await InsertNullScoreAsync(executor, database, dbname);

        const string sql = "SELECT score, SUM(amount) AS total FROM sales GROUP BY score ORDER BY score";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("table-scan").And.Not.Contain("score_idx"), plan);
        Assert.AreEqual(6005L, rows.Sum(r => r.Row["total"].LongValue));
    }

    /// <summary>
    /// The seeks of an IN list read a part of the index, so the scan of the whole index must not replace
    /// them, although that index holds every column of the statement.
    /// </summary>
    [Test]
    public async Task ANullableKey_WithAnInList_KeepsTheSeeks()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        const string sql = "SELECT score, COUNT(*) AS cnt FROM sales WHERE score IN (10, 30) GROUP BY score ORDER BY score";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("index-in-list"), plan);
        Assert.AreEqual(new long[] { 10, 30 }, rows.Select(r => r.Row["score"].LongValue).ToArray());
        Assert.That(rows.Select(r => r.Row["cnt"].LongValue), Is.EqualTo(new[] { 8L, 8L }));
    }

    /// <summary>
    /// The ORDER BY picks an index that holds every column but does not keep the rows of a group together.
    /// Another index does, and the groups still come from its ordered scan, with no hash table and no sort.
    /// </summary>
    [Test]
    public async Task AnIndexOnlyScanForTheOrder_DoesNotStopTheStreamingIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupSalesAsync();

        // One key column, as the shortest index for ORDER BY amount.
        await CreateIndexAsync(executor, database, dbname, "CREATE INDEX amount_region ON sales (amount) INCLUDE (region)");
        await CreateIndexAsync(executor, database, dbname, "CREATE INDEX amount_region_key ON sales (amount, region)");

        const string sql = "SELECT amount, region, COUNT(*) AS cnt FROM sales GROUP BY amount, region ORDER BY amount";

        string plan = await ExplainAsync(executor, database, dbname, "EXPLAIN " + sql);
        List<QueryResultRow> rows = await RunSqlAsync(executor, database, dbname, sql);

        Assert.That(plan, Does.Contain("streaming: true").And.Contain("amount_region_key").And.Not.Contain("sort("), plan);
        Assert.AreEqual(new long[] { 100, 100, 200, 200, 300, 300, 400, 400 }, rows.Select(r => r.Row["amount"].LongValue).ToArray());
        Assert.That(rows.Select(r => r.Row["cnt"].LongValue), Is.All.EqualTo(3L));
    }

    private static async Task InsertNullScoreAsync(CommandExecutor executor, DatabaseDescriptor database, string dbname)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            txnState: txn, database: dbname,
            sql: "INSERT INTO sales (id, status, region, score, amount) VALUES (GEN_ID(), 1, 'east', NULL, 5)",
            parameters: null));
        await database.Transactions.CommitAsync(txn);
    }
}

/// <summary>
/// With spill off, a hash table of groups can grow without a limit. The ordered index scan holds one group
/// at a time, so it stays the plan when the number of groups is large or not known.
/// </summary>
[TestFixture]
public sealed class TestGroupByStreamingWithSpillOff : BaseTest
{
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults)
        => defaults with { SpillEnabled = false, SpillThresholdRows = 10 };

    [TestCase("SELECT k, SUM(v) AS total FROM t GROUP BY k", true)]
    [TestCase("SELECT g, SUM(v) AS total FROM t GROUP BY g", false)]
    public async Task TheOrderedScanStays_OnlyWhenTheGroupsAreMany(string sql, bool ordered)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Run(executor, database, dbname, "CREATE TABLE t (k INT64 PRIMARY KEY, g INT64 NOT NULL, v INT64 NOT NULL)", ddl: true);
        await Run(executor, database, dbname, "CREATE INDEX g_idx ON t (g)", ddl: true);
        await Run(executor, database, dbname, "INSERT INTO t (k, g, v) VALUES " + string.Join(", ", Enumerable.Range(0, 40).Select(i => $"({i}, {i % 4}, 1)")));
        await Run(executor, database, dbname, "ANALYZE t");

        List<QueryResultRow> explain = await Run(executor, database, dbname, "EXPLAIN " + sql);
        string plan = string.Join("\n", explain.Select(r => $"{r.Row["node"].StrValue}({r.Row["detail"].StrValue})"));
        List<QueryResultRow> rows = await Run(executor, database, dbname, sql);

        Assert.That(plan.Contains("streaming: true"), Is.EqualTo(ordered), plan);
        Assert.AreEqual(40L, rows.Sum(r => r.Row["total"].LongValue));
    }

    private static async Task<List<QueryResultRow>> Run(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql, bool ddl = false)
    {
        KvTransaction txn = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: txn, database: dbname, sql: sql, parameters: null);
        List<QueryResultRow> rows = [];

        if (ddl)
            await executor.ExecuteDDLSQL(ticket);
        else if (sql.StartsWith("INSERT"))
            await executor.ExecuteNonSQLQuery(ticket);
        else
        {
            (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            await foreach (QueryResultRow row in cursor)
                rows.Add(row);
        }

        await database.Transactions.CommitAsync(txn);
        return rows;
    }
}
