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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The four predicates <c>IN</c>, <c>NOT IN</c>, <c>EXISTS</c> and <c>NOT EXISTS</c> run as semi and anti
/// join nodes: by a hash of the inner side, by a probe of the inner index, by a spilled hash, and by the
/// fallbacks of a hash build that passes its limit with spilling off. Each case asserts the node in the plan,
/// so it cannot pass on the general path, and compares the rows with the general path: the same predicate
/// under a CASE, which no rewrite lifts (the NoRec oracle of the SQL fuzzer).
///
/// <para>The tables hold NULL on both sides. <c>o.k</c> has a NULL, <c>s.k</c> has a NULL and no index,
/// <c>sx.k</c> is NOT NULL with an index, <c>sn.k</c> has a NULL and an index, <c>e</c> is empty. The only inner row with <c>s.k = 4</c> has a
/// NULL <c>s.f</c>, so for outer row 4 a residual over <c>s.f</c> is UNKNOWN for every candidate and
/// an inner filter over it drops the row; <c>sx.k = 5</c> does the same for outer row 5. The joins put the predicate above a join tree,
/// and the LEFT JOIN pads <c>p.g</c> with NULL, which a NOT NULL column can then hold.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSemiJoinKinds : BaseTest
{
    /// <summary>The engine configurations: the hash in memory, a spilled hash, and the fallbacks with spilling off.</summary>
    public static IEnumerable<TestCaseData> Engines()
    {
        yield return new TestCaseData("memory").SetName("InMemory");
        yield return new TestCaseData("spill").SetName("Spilled");
        yield return new TestCaseData("fallback").SetName("FallbackWithoutSpill");
    }

    private CamusDBOptions OptionsFor(string engine)
    {
        CamusDBOptions options = Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false };

        return engine switch
        {
            // One row passes the threshold, so each hash build spills and each partition repartitions.
            "spill" => options with { ForceSpillThresholdRows = 1 },
            "fallback" => options with { SpillEnabled = false, HashJoinMaxBuildRows = 1 },
            _ => options,
        };
    }

    private async Task<SqlFuzzReplay> SetupAsync(string engine)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(OptionsFor(engine));
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, k int64, g int64)");
        await db.Write("INSERT INTO o (id, k, g) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, 4, 2), (5, 5, 3), (6, 2, 3)");

        await db.Ddl("CREATE TABLE p (id int64 PRIMARY KEY, g int64 NOT NULL, label string)");
        await db.Write("INSERT INTO p (id, g, label) VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')");

        await db.Ddl("CREATE TABLE s (id int64 PRIMARY KEY, k int64, f int64)");
        await db.Write("INSERT INTO s (id, k, f) VALUES (1, 1, 0), (2, 2, 1), (3, NULL, 1), (4, 2, 0), (5, 5, 2), (6, 4, NULL)");

        await db.Ddl("CREATE TABLE sx (id int64 PRIMARY KEY, k int64 NOT NULL, f int64)");
        await db.Ddl("CREATE INDEX sx_k ON sx (k)");
        await db.Write("INSERT INTO sx (id, k, f) VALUES (1, 1, 0), (2, 2, 1), (3, 4, 1), (4, 2, 0), (5, 5, NULL)");

        await db.Ddl("CREATE TABLE e (id int64 PRIMARY KEY, k int64)");

        await db.Ddl("CREATE TABLE sn (id int64 PRIMARY KEY, k int64, f int64)");
        await db.Ddl("CREATE INDEX sn_k ON sn (k)");
        await db.Write("INSERT INTO sn (id, k, f) VALUES (1, 1, 0), (2, 2, 1), (3, NULL, 1), (4, 4, 0)");

        return db;
    }

    /// <summary>The predicates over the outer alias <c>o</c>, with the node label each must plan as.</summary>
    private static readonly (string Predicate, string Node)[] OuterPredicates =
    [
        ("o.k IN (SELECT s.k FROM s)", "hash-semi-join"),
        ("o.k IN (SELECT s.k FROM s WHERE s.f = 1)", "hash-semi-join"),
        ("o.k NOT IN (SELECT s.k FROM s)", "hash-null-aware-anti-join"),
        ("o.k NOT IN (SELECT s.k FROM s WHERE s.f = 0)", "hash-null-aware-anti-join"),
        ("o.k NOT IN (SELECT s.k FROM s WHERE s.f > 5)", "hash-null-aware-anti-join"),
        ("o.k NOT IN (SELECT e.k FROM e)", "hash-null-aware-anti-join"),
        ("o.k IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k})", "index-semi-join"),
        ("o.k IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k} WHERE sx.f = 1)", "index-semi-join"),
        ("o.k NOT IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k})", "index-null-aware-anti-join"),
        ("o.k NOT IN (SELECT sx.k FROM sx@{FORCE_INDEX=sx_k} WHERE sx.f > 5)", "index-null-aware-anti-join"),
        ("o.k NOT IN (SELECT sn.k FROM sn@{FORCE_INDEX=sn_k})", "index-null-aware-anti-join"),
        ("o.k NOT IN (SELECT sn.k FROM sn@{FORCE_INDEX=sn_k} WHERE sn.f = 0)", "index-null-aware-anti-join"),
        ("EXISTS (SELECT 1 FROM s WHERE s.k = o.k)", "hash-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)", "hash-anti-join"),
        ("EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f = 1)", "hash-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM s WHERE o.k = s.k AND s.f = 0)", "hash-anti-join"),
        ("EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f < o.g)", "hash-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f < o.g)", "hash-anti-join"),
        ("EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f = o.g)", "hash-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM e WHERE e.k = o.k)", "hash-anti-join"),
        ("EXISTS (SELECT 1 FROM sx@{FORCE_INDEX=sx_k} WHERE sx.k = o.k)", "index-semi-join"),
        ("NOT EXISTS (SELECT 1 FROM sx@{FORCE_INDEX=sx_k} WHERE sx.k = o.k AND sx.f = 1)", "index-anti-join"),
        ("NOT EXISTS (SELECT 1 FROM sx@{FORCE_INDEX=sx_k} WHERE sx.k = o.k AND sx.f < o.g)", "index-anti-join"),
        ("o.g > 1 AND NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k) AND o.k IN (SELECT sx.k FROM sx)", "anti-join"),
    ];

    /// <summary>The FROM clauses, with the columns each selects.</summary>
    private static readonly (string Select, string From)[] OuterShapes =
    [
        ("o.id", "o"),
        ("o.id, p.label", "o JOIN p ON o.g = p.g"),
        ("o.id, p.label", "o LEFT JOIN p ON o.g = p.g AND p.id < 3"),
    ];

    private static async Task<string> PlanOf(SqlFuzzReplay db, string sql)
    {
        SqlFuzzRows rows = await db.Query("EXPLAIN " + sql);
        return string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? ""))));
    }

    private static async Task AssertLifted(SqlFuzzReplay db, string select, string from, string predicate, string node)
    {
        string optimized = $"SELECT {select} FROM {from} WHERE {predicate}";
        string reference = $"SELECT {select}, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM {from}";

        // A single-table outer query knows o.k can hold NULL; the plain anti join needs no NULL on
        // either side, so NOT IN always plans null-aware here.
        Assert.That(await PlanOf(db, optimized), Does.Contain(node), optimized);
        await db.AssertNoRecRows(optimized, reference);
    }

    [TestCaseSource(nameof(Engines))]
    public async Task EveryKindAgreesWithTheGeneralPath(string engine)
    {
        SqlFuzzReplay db = await SetupAsync(engine);

        foreach ((string select, string from) in OuterShapes)
        {
            foreach ((string predicate, string node) in OuterPredicates)
                await AssertLifted(db, select, from, predicate, node);
        }
    }

    [TestCaseSource(nameof(Engines))]
    public async Task NotIn_OverAColumnALeftJoinPads_FollowsTheNullRules(string engine)
    {
        SqlFuzzReplay db = await SetupAsync(engine);
        const string from = "o LEFT JOIN p ON o.g = p.g AND p.id < 3";

        // p.g is NOT NULL, but the rows o.g = 3 have no partner and hold a padded NULL.
        await AssertLifted(db, "o.id", from, "p.g NOT IN (SELECT sx.k FROM sx)", "null-aware-anti-join");
        await AssertLifted(db, "o.id", from, "p.g NOT IN (SELECT e.k FROM e)", "null-aware-anti-join");
        await AssertLifted(db, "o.id", from, "p.g IN (SELECT sx.k FROM sx)", "semi-join");
        await AssertLifted(db, "o.id", from, "NOT EXISTS (SELECT 1 FROM sx WHERE sx.k = p.g)", "anti-join");
    }

    /// <summary>
    /// A semi or anti join keeps the order of its outer rows, and passes the ordering of its input up, so
    /// an ORDER BY that the outer scan delivers gets no sort above the join. The spilled form routes each
    /// outer row to a partition and must read the routes back in order; the row multisets of the NoRec
    /// check cannot see a wrong order.
    /// </summary>
    [TestCaseSource(nameof(Engines))]
    public async Task KeepsTheOrderOfTheOuterRows(string engine)
    {
        SqlFuzzReplay db = await SetupAsync(engine);

        string[] predicates =
        [
            "NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)",
            "EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND s.f < o.g)",
            "o.k NOT IN (SELECT s.k FROM s WHERE s.f = 0)",
            "o.k IN (SELECT s.k FROM s)",
        ];

        foreach (string predicate in predicates)
        {
            string sql = $"SELECT o.id FROM o WHERE {predicate} ORDER BY o.id";

            SqlFuzzRows plan = await db.Query("EXPLAIN " + sql);
            Assert.That(plan.Rows.Any(row => row.Any(v => v.StrValue == "sort")), Is.False, "the ORDER BY needs no sort: " + sql);

            List<long> ids = (await db.Query(sql)).Rows.Select(row => row[0].LongValue).ToList();
            Assert.That(ids, Is.Ordered, sql);

            await db.AssertNoRecRows(sql, $"SELECT o.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM o");
        }
    }

    [Test]
    public async Task NotIn_OverNotNullColumnsOnBothSides_IsAPlainAntiJoin()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await AssertLifted(db, "p.id", "p", "p.g NOT IN (SELECT sx.k FROM sx)", "anti-join");
        Assert.That(await PlanOf(db, "SELECT p.id FROM p WHERE p.g NOT IN (SELECT sx.k FROM sx)"), Does.Not.Contain("null-aware"));
    }

    /// <summary>The value of <paramref name="column"/> in the EXPLAIN ANALYZE row whose text holds <paramref name="node"/>.</summary>
    private static ColumnValue NodeCounter(SqlFuzzRows analyzed, string node, string column)
    {
        int index = analyzed.Columns.ToList().IndexOf(column);
        Assert.That(index, Is.GreaterThanOrEqualTo(0), column);

        foreach (IReadOnlyList<ColumnValue> row in analyzed.Rows)
        {
            if (row.Any(v => v.Type == ColumnType.String && (v.StrValue ?? "").Contains(node)))
                return row[index];
        }

        Assert.Fail($"no row of EXPLAIN ANALYZE names {node}");
        return ColumnValue.Null;
    }

    private static string Text(SqlFuzzRows rows) =>
        string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? ""))));

    [Test]
    public async Task SpilledHash_ReportsTheMethodItRanAs()
    {
        SqlFuzzReplay db = await SetupAsync("spill");

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) SELECT o.id FROM o WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)");

        Assert.That(Text(analyzed), Does.Contain("hash-anti-join").And.Contain("ran=grace-hash"));
    }

    [Test]
    public async Task NotExists_ReadsTheInnerTableOnce()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl("CREATE TABLE big (id int64 PRIMARY KEY, k int64)");
        await db.Ddl("CREATE TABLE few (id int64 PRIMARY KEY, k int64)");

        for (int batch = 0; batch < 10; batch++)
        {
            string values = string.Join(", ", Enumerable.Range(batch * 100, 100).Select(i => $"({i}, {i})"));
            await db.Write($"INSERT INTO big (id, k) VALUES {values}");
        }

        await db.Write("INSERT INTO few (id, k) VALUES (1, 10), (2, 20), (3, 30), (4, 5000)");

        const string sql = "SELECT big.id FROM big WHERE NOT EXISTS (SELECT 1 FROM few WHERE few.k = big.k)";

        // The anti join reads the four inner rows once, where the per-row form read them for each of the
        // 1,000 outer rows.
        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        Assert.That(NodeCounter(analyzed, "hash-anti-join", "kv_scan_entries").LongValue, Is.EqualTo(4));

        Assert.That((await db.Query(sql)).Rows.Count, Is.EqualTo(997));
        await db.AssertNoRecRows(sql, "SELECT big.id, (CASE WHEN (NOT EXISTS (SELECT 1 FROM few WHERE few.k = big.k)) THEN 1 ELSE 0 END) AS norec_flag FROM big");
    }

    /// <summary>
    /// With the plan cache on, an index created on a large inner table turns the next execution of the
    /// same statement into an index lookup, and dropping it turns it back into a hash join. The spec and the
    /// method come from each bind and the inner table is a dependency of the cached plan, so a plan cached
    /// before the DDL can neither probe a dropped index nor miss a new one.
    /// </summary>
    [TestCase("SELECT o.id FROM o WHERE o.k IN (SELECT s.k FROM s)", "semi-join", TestName = "IndexDdlOnTheInnerTable_ReachesACachedPlan_In")]
    [TestCase("SELECT o.id, p.label FROM o JOIN p ON o.g = p.g WHERE NOT EXISTS (SELECT 1 FROM s WHERE s.k = o.k)", "anti-join",
        TestName = "IndexDdlOnTheInnerTable_ReachesACachedPlan_NotExistsUnderAJoin")]
    public async Task IndexDdlOnTheInnerTable_ReachesACachedPlan(string sql, string kind)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(OptionsFor("memory") with { PlanCacheEnabled = true });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, k int64, g int64)");
        await db.Write("INSERT INTO o (id, k, g) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, 4, 2), (5, 5, 3), (6, 2, 3)");
        await db.Ddl("CREATE TABLE p (id int64 PRIMARY KEY, g int64 NOT NULL, label string)");
        await db.Write("INSERT INTO p (id, g, label) VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')");
        await db.Ddl("CREATE TABLE s (id int64 PRIMARY KEY, k int64, f int64)");
        await db.Write("INSERT INTO s (id, k, f) VALUES (1, 1, 0), (2, 2, 1), (3, NULL, 1), (4, 2, 0), (5, 5, 2)");

        // Inner rows no outer key matches, so a probe for each of the few outer rows costs less than
        // reading the inner table, whether or not the planner has a row count for it.
        await db.Write("INSERT INTO s (id, k, f) VALUES " +
            string.Join(", ", Enumerable.Range(100, 300).Select(i => $"({i}, {i}, 0)")));

        List<string> expected = await db.Rows(sql);
        Assert.That(await db.Rows(sql), Is.EqualTo(expected), "the second run, which the plan cache serves");
        Assert.That(await PlanOf(db, sql), Does.Contain("hash-" + kind));

        await db.Ddl("CREATE INDEX s_k ON s (k)");
        Assert.That(await db.Rows(sql), Is.EqualTo(expected), "after CREATE INDEX");
        Assert.That(await PlanOf(db, sql), Does.Contain("index-" + kind).And.Contain("index=s_k"));

        await db.Ddl("DROP INDEX s_k ON s");
        Assert.That(await db.Rows(sql), Is.EqualTo(expected), "after DROP INDEX");
        Assert.That(await PlanOf(db, sql), Does.Contain("hash-" + kind));
    }

    /// <summary>
    /// With statistics, the method follows the cost: a few outer rows probe the inner index, and many outer
    /// rows read the inner table once into a hash table. The inner table has 300 rows and an index on its
    /// key; the outer table grows from 5 to 2,005 rows between two ANALYZE runs.
    /// </summary>
    [Test]
    public async Task TheMethodFollowsTheOuterRowCount_WithStatistics()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl("CREATE TABLE ob (id int64 PRIMARY KEY, k int64)");
        await db.Ddl("CREATE TABLE ib (id int64 PRIMARY KEY, k int64 NOT NULL)");
        await db.Ddl("CREATE INDEX ib_k ON ib (k)");

        await db.Write("INSERT INTO ob (id, k) VALUES " + string.Join(", ", Enumerable.Range(0, 5).Select(i => $"({i}, {i * 7})")));
        await db.Write("INSERT INTO ib (id, k) VALUES " + string.Join(", ", Enumerable.Range(0, 300).Select(i => $"({i}, {i})")));

        await db.Query("ANALYZE ob");
        await db.Query("ANALYZE ib");

        const string sql = "SELECT ob.id FROM ob WHERE ob.k IN (SELECT ib.k FROM ib)";
        const string reference = "SELECT ob.id, (CASE WHEN (ob.k IN (SELECT ib.k FROM ib)) THEN 1 ELSE 0 END) AS norec_flag FROM ob";

        Assert.That(await PlanOf(db, sql), Does.Contain("index-semi-join"), "5 outer rows against 300 inner rows");
        await db.AssertNoRecRows(sql, reference);

        for (int batch = 0; batch < 4; batch++)
        {
            await db.Write("INSERT INTO ob (id, k) VALUES " +
                string.Join(", ", Enumerable.Range(100 + batch * 500, 500).Select(i => $"({i}, {i % 600})")));
        }

        await db.Query("ANALYZE ob");

        Assert.That(await PlanOf(db, sql), Does.Contain("hash-semi-join"), "2,005 outer rows against 300 inner rows");
        await db.AssertNoRecRows(sql, reference);
    }

    /// <summary>
    /// The row estimate of a semi or anti join reads the most common values of both keys. 900 of the
    /// 1,000 outer rows hold <c>k = 1</c>, and each other outer row holds its own value. When the inner side
    /// holds only 1, the distinct-count rule matches 1 outer value of 101, about 10 rows, where 900 match;
    /// when the inner side holds the 100 other values, it matches about 990 rows, where 100 match.
    /// </summary>
    [TestCase("1", 900, TestName = "TheEstimate_ReadsTheCommonValues_WhenTheInnerSideHoldsTheCommonOne")]
    [TestCase("rare", 100, TestName = "TheEstimate_ReadsTheCommonValues_WhenTheInnerSideHoldsTheRareOnes")]
    public async Task TheEstimate_ReadsTheCommonValues(string innerKeys, long matched)
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl("CREATE TABLE sk (id int64 PRIMARY KEY, k int64)");
        await db.Ddl("CREATE TABLE si (id int64 PRIMARY KEY, k int64 NOT NULL)");

        await db.Write("INSERT INTO sk (id, k) VALUES " + string.Join(", ", Enumerable.Range(0, 1000).Select(i => $"({i}, {(i < 900 ? 1 : i - 898)})")));
        IEnumerable<int> inner = innerKeys == "1" ? Enumerable.Repeat(1, 5) : Enumerable.Range(2, 100);
        await db.Write("INSERT INTO si (id, k) VALUES " + string.Join(", ", inner.Select((k, i) => $"({i}, {k})")));

        await db.Query("ANALYZE sk");
        await db.Query("ANALYZE si");

        foreach ((string predicate, string node, long expected) in new[]
        {
            ("sk.k IN (SELECT si.k FROM si)", "semi-join", matched),
            ("sk.k NOT IN (SELECT si.k FROM si)", "anti-join", 1000 - matched),
        })
        {
            string sql = $"SELECT sk.id FROM sk WHERE {predicate}";
            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);

            long actual = NodeCounter(analyzed, node, "actual_rows").LongValue;
            long estimated = NodeCounter(analyzed, node, "estimated_rows").LongValue;

            Assert.That(actual, Is.EqualTo(expected), sql);
            Assert.That(Math.Max(estimated, actual) / (double)Math.Max(1, Math.Min(estimated, actual)), Is.LessThanOrEqualTo(1.25),
                $"{sql}: estimated {estimated}, actual {actual}\n{Text(analyzed)}");
            await db.AssertNoRecRows(sql, $"SELECT sk.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM sk");
        }
    }

    /// <summary>
    /// An inner read of a semi join counts on the statement: the slow query log's <c>rows_read</c> holds the
    /// outer scan plus every inner row the join read, the same count the node reports. An inner read
    /// resolves only the out-of-line cells the join decodes: the 4,000-character <c>body</c> of each inner
    /// row stays unread until the inner filter reads it. The filter on <c>id</c> makes the index probe read
    /// its rows, which a probe with no filter would not.
    /// </summary>
    [TestCase("", "hash-semi-join", 8, TestName = "InnerReads_CountOnTheStatement_AndResolveOnlyTheirColumns_Hash")]
    [TestCase("@{FORCE_INDEX=docs_k}", "index-semi-join", 4, TestName = "InnerReads_CountOnTheStatement_AndResolveOnlyTheirColumns_Index")]
    public async Task InnerReads_CountOnTheStatement_AndResolveOnlyTheirColumns(string hint, string node, long innerRowsRead)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            OptionsFor("memory") with { SlowQueryLogEnabled = true, SlowQueryLogThresholdMs = 0 });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, k int64)");
        await db.Write("INSERT INTO o (id, k) VALUES (1, 1), (2, 2), (3, NULL), (4, 4), (5, 5), (6, 2)");

        await db.Ddl("CREATE TABLE docs (id int64 PRIMARY KEY, k int64 NOT NULL, body string)");
        await db.Ddl("CREATE INDEX docs_k ON docs (k)");

        Random random = new(7);
        for (int i = 1; i <= 8; i++)
        {
            string body = new(Enumerable.Range(0, 4000).Select(_ => (char)('a' + random.Next(26))).ToArray());
            await db.Write($"INSERT INTO docs (id, k, body) VALUES ({i}, {i}, '{body}')");
        }

        TableDescriptor docs = await executor.OpenTable(new OpenTableTicket(dbname, "docs"));

        // Outer keys 1, 2, 4 and 5 each meet one inner row. The index method probes the repeated key 2 once,
        // and never the NULL key.
        string sql = $"SELECT o.id FROM o WHERE o.k IN (SELECT docs.k FROM docs{hint} WHERE docs.id > 0)";

        Assert.That(await PlanOf(db, sql), Does.Contain(node));
        Assert.That(NodeCounter(await db.Query("EXPLAIN (ANALYZE) " + sql), node, "rows_read").LongValue, Is.EqualTo(innerRowsRead));

        long fetches = docs.Store.LargeValueFetchCalls;
        Assert.That((await db.Query(sql)).Rows.Count, Is.EqualTo(5));
        Assert.That(docs.Store.LargeValueFetchCalls, Is.EqualTo(fetches), "the join never decodes body");

        // The outer scan reads the 6 rows of o.
        Assert.That(await StatementRowsReadAsync(db, sql), Is.EqualTo(6 + innerRowsRead));

        // A filter on body needs its cells, and gets them.
        string filtered = $"SELECT o.id FROM o WHERE o.k IN (SELECT docs.k FROM docs{hint} WHERE docs.body <> 'x')";
        Assert.That((await db.Query(filtered)).Rows.Count, Is.EqualTo(5));
        Assert.That(docs.Store.LargeValueFetchCalls, Is.GreaterThan(fetches), "the filter decodes body");
        await db.AssertNoRecRows(filtered, $"SELECT o.id, (CASE WHEN (o.k IN (SELECT docs.k FROM docs WHERE docs.body <> 'x')) THEN 1 ELSE 0 END) AS norec_flag FROM o");
    }

    /// <summary>The <c>rows_read</c> of the last run of <paramref name="sql"/> in the slow query log.</summary>
    private static async Task<long> StatementRowsReadAsync(SqlFuzzReplay db, string sql)
    {
        SqlFuzzRows log = await db.Query("SHOW SLOW QUERIES");
        List<string> columns = log.Columns.ToList();
        int sqlColumn = columns.IndexOf("sql"), seqColumn = columns.IndexOf("seq"), rowsReadColumn = columns.IndexOf("rows_read");

        IReadOnlyList<ColumnValue>? last = log.Rows
            .Where(row => row[sqlColumn].StrValue == sql)
            .OrderByDescending(row => row[seqColumn].LongValue)
            .FirstOrDefault();

        Assert.That(last, Is.Not.Null, "the slow query log holds the statement");
        return last![rowsReadColumn].LongValue;
    }

    /// <summary>
    /// A non-unique index probe with no filter and no residual answers from the decoded key of the first
    /// entry and reads no inner row. A probe whose filter needs the row reads it.
    /// </summary>
    [TestCase("int64", "1", "2", TestName = "NonUniqueIndexProbe_WithoutAFilter_ReadsNoRow_Int64")]
    [TestCase("string", "'a'", "'b'", TestName = "NonUniqueIndexProbe_WithoutAFilter_ReadsNoRow_String")]
    [TestCase("float32", "0.1", "2.5", TestName = "NonUniqueIndexProbe_WithoutAFilter_ReadsNoRow_Float32")]
    public async Task NonUniqueIndexProbe_WithoutAFilter(string type, string present, string absent)
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl($"CREATE TABLE ko (id int64 PRIMARY KEY, k {type})");
        await db.Ddl($"CREATE TABLE ki (id int64 PRIMARY KEY, k {type} NOT NULL, f int64)");
        await db.Ddl("CREATE INDEX ki_k ON ki (k)");
        await db.Write($"INSERT INTO ko (id, k) VALUES (1, {present}), (2, {absent})");
        await db.Write($"INSERT INTO ki (id, k, f) VALUES (1, {present}, 0), (2, {present}, 1)");

        (string Predicate, string Node)[] cases =
        [
            ("EXISTS (SELECT 1 FROM ki@{FORCE_INDEX=ki_k} WHERE ki.k = ko.k)", "index-semi-join"),
            ("NOT EXISTS (SELECT 1 FROM ki@{FORCE_INDEX=ki_k} WHERE ki.k = ko.k)", "index-anti-join"),
            ("ko.k IN (SELECT ki.k FROM ki@{FORCE_INDEX=ki_k})", "index-semi-join"),
            ("ko.k NOT IN (SELECT ki.k FROM ki@{FORCE_INDEX=ki_k})", "anti-join"),
            ("EXISTS (SELECT 1 FROM ki@{FORCE_INDEX=ki_k} WHERE ki.k = ko.k AND ki.f = 1)", "index-semi-join"),
        ];

        foreach ((string predicate, string node) in cases)
        {
            string sql = $"SELECT ko.id FROM ko WHERE {predicate}";
            bool filtered = predicate.Contains("ki.f");

            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
            Assert.That(Text(analyzed), Does.Contain("ran=index"), sql);
            Assert.That(NodeCounter(analyzed, node, "kv_scan_entries").LongValue, Is.GreaterThan(0), sql);

            long rowsRead = NodeCounter(analyzed, node, "rows_read").LongValue;
            if (filtered)
                Assert.That(rowsRead, Is.GreaterThan(0), sql);
            else
                Assert.That(rowsRead, Is.EqualTo(0), sql);

            await db.AssertNoRecRows(sql, $"SELECT ko.id, (CASE WHEN ({predicate.Replace("@{FORCE_INDEX=ki_k}", "")}) THEN 1 ELSE 0 END) AS norec_flag FROM ko");
        }
    }

    /// <summary>
    /// A bare outer name and its qualified form plan the same, also when the FROM holds a derived table:
    /// the analyzer reads the derived table's names before the bind and resolves the bare name when no
    /// derived table can have it. Each derived table here lacks <c>k</c>.
    /// </summary>
    [TestCase("o JOIN (VALUES (1), (2), (CAST(NULL AS int64))) AS d (v) ON o.g = d.v", TestName = "BareOuterName_BesideAValuesList_PlansAsTheQualifiedName")]
    [TestCase("o JOIN (SELECT p.g AS pg, p.label FROM p) AS d ON o.g = d.pg", TestName = "BareOuterName_BesideANamedSelectList_PlansAsTheQualifiedName")]
    [TestCase("o JOIN (SELECT * FROM p) AS d ON o.g = d.g", TestName = "BareOuterName_BesideAStarOverATable_PlansAsTheQualifiedName")]
    [TestCase("o JOIN (SELECT p.g FROM p UNION ALL SELECT sx.f FROM sx) AS d ON o.g = d.g", TestName = "BareOuterName_BesideASetOperation_PlansAsTheQualifiedName")]
    [TestCase("o JOIN generate_series(1, 2) AS gs ON o.g = gs", TestName = "BareOuterName_BesideAFunctionInFrom_PlansAsTheQualifiedName")]
    public async Task BareOuterName_BesideADerivedTable_PlansAsTheQualifiedName(string from)
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        foreach ((string bare, string qualified, string node) in new[]
        {
            ("k IN (SELECT s.k FROM s)", "o.k IN (SELECT s.k FROM s)", "hash-semi-join"),
            ("k NOT IN (SELECT s.k FROM s WHERE s.f = 0)", "o.k NOT IN (SELECT s.k FROM s WHERE s.f = 0)", "hash-null-aware-anti-join"),
        })
        {
            string bareSql = $"SELECT o.id FROM {from} WHERE {bare}";
            string qualifiedSql = $"SELECT o.id FROM {from} WHERE {qualified}";

            Assert.That(await PlanOf(db, qualifiedSql), Does.Contain(node), qualifiedSql);
            await db.AssertSamePlan(qualifiedSql, bareSql);
            await db.AssertNoRecRows(bareSql, $"SELECT o.id, (CASE WHEN ({bare}) THEN 1 ELSE 0 END) AS norec_flag FROM {from}");
        }
    }

    /// <summary>
    /// A bare outer name that a derived table may also have stays on the general path, whose bind refuses
    /// the name as ambiguous. Resolved before the bind to the base table, the predicate would leave the
    /// WHERE and the statement would run.
    /// </summary>
    [TestCase("o JOIN (VALUES (1)) AS d (k) ON TRUE", TestName = "BareOuterName_ThatAValuesListAlsoHas_IsAmbiguous")]
    [TestCase("o JOIN (SELECT s.k FROM s) AS d ON TRUE", TestName = "BareOuterName_ThatASelectListAlsoHas_IsAmbiguous")]
    [TestCase("o JOIN (SELECT * FROM sx) AS d ON TRUE", TestName = "BareOuterName_ThatAStarAlsoHas_IsAmbiguous")]
    public async Task BareOuterName_ThatADerivedTableAlsoHas_IsAmbiguous(string from)
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        foreach (string predicate in new[] { "k IN (SELECT s.k FROM s)", "k NOT IN (SELECT s.k FROM s)" })
        {
            string sql = $"SELECT o.id FROM {from} WHERE {predicate}";
            CamusDBException? error = Assert.ThrowsAsync<CamusDBException>(async () => await db.Query(sql), sql);
            Assert.That(error!.Message, Does.Contain("mbiguous"), sql);
        }
    }

    [Test]
    public async Task VolatileBody_KeepsThePerRowPath()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        string plan = await PlanOf(db, "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM s WHERE s.k = o.k AND random() >= 0)");
        Assert.That(plan, Does.Not.Contain("semi-join"));
    }

    [Test]
    public async Task ExistsUnderOr_KeepsThePerRowPath()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        string plan = await PlanOf(db, "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM s WHERE s.k = o.k) OR o.id = 3");
        Assert.That(plan, Does.Not.Contain("semi-join"));
    }

    [Test]
    public async Task ExistsWithMixedKeyTypes_KeepsTheEqualityRule()
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl("CREATE TABLE fl (id int64 PRIMARY KEY, v float64)");
        await db.Write("INSERT INTO fl (id, v) VALUES (1, 1.0), (2, 2.5)");

        // INT64 = FLOAT64 compares by value, which a hash key does not, so the predicate is no key and
        // the body keeps the per-row path.
        const string sql = "SELECT o.id FROM o WHERE EXISTS (SELECT 1 FROM fl WHERE fl.v = o.k)";
        Assert.That(await PlanOf(db, sql), Does.Not.Contain("semi-join"));
        Assert.That(await db.Rows(sql), Has.Count.EqualTo(1));
    }

    /// <summary>
    /// <c>IN</c> and <c>NOT IN</c> compare an INT64 with a FLOAT64 by value, so <c>1 IN (1.0)</c> is TRUE. A
    /// hash key equals only a value of the same type, so a mixed pair keeps the materialized list.
    /// </summary>
    [TestCase("o.k IN (SELECT fl.v FROM fl)", TestName = "InWithMixedKeyTypes_KeepsTheMaterializedList")]
    [TestCase("o.k NOT IN (SELECT fl.v FROM fl)", TestName = "NotInWithMixedKeyTypes_KeepsTheMaterializedList")]
    public async Task InWithMixedKeyTypes_KeepsTheMaterializedList(string predicate)
    {
        SqlFuzzReplay db = await SetupAsync("memory");

        await db.Ddl("CREATE TABLE fl (id int64 PRIMARY KEY, v float64 NOT NULL)");
        await db.Write("INSERT INTO fl (id, v) VALUES (1, 1.0), (2, 2.5)");

        string sql = $"SELECT o.id FROM o WHERE {predicate}";
        Assert.That(await PlanOf(db, sql), Does.Not.Contain("semi-join").And.Not.Contain("anti-join"));
        await db.AssertNoRecRows(sql, $"SELECT o.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM o");

        // Outer row 1 has k = 1, which equals 1.0 by value.
        List<long> ids = (await db.Query(sql)).Rows.Select(row => row[0].LongValue).ToList();
        Assert.That(ids.Contains(1), Is.EqualTo(predicate.StartsWith("o.k IN")), "outer row 1 against 1.0");
    }
}
