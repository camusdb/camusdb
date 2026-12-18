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
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A semi or anti join probes an index whose first key column is the inner key, also when the index has
/// more key columns: the entries of one key value are one range of such an index. Each case asserts the
/// node in the plan and compares the rows with the general path, the same predicate under a CASE, which
/// no rewrite lifts.
///
/// <para>The inner tables hold the same rows behind different indexes. <c>c</c> has a non-unique index on
/// <c>(k, n)</c>, with a NULL in <c>n</c> for key 4 and a NULL in <c>f</c> for key 5. <c>cz</c> adds a row
/// with a NULL key. <c>cu</c> has a unique index on <c>(k, n)</c> over NOT NULL columns. <c>cd</c> has the
/// key column descending. <c>cs</c> has a string key, a type with no successor value. <c>ce</c> is
/// empty.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSemiJoinCompositeIndex : BaseTest
{
    private CamusDBOptions PlanOptions => Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false };

    private async Task<SqlFuzzReplay> SetupAsync(CamusDBOptions? options = null)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options ?? PlanOptions);
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, k int64, g int64)");
        await db.Write("INSERT INTO o (id, k, g) VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, 4, 2), (5, 5, 3), (6, 2, 3), (7, 9, 3)");

        await db.Ddl("CREATE TABLE p (id int64 PRIMARY KEY, g int64 NOT NULL, label string)");
        await db.Write("INSERT INTO p (id, g, label) VALUES (1, 1, 'a'), (2, 2, 'b'), (3, 3, 'c')");

        const string rows = "(1, 1, 10, 0), (2, 2, 20, 1), (3, 2, 21, 0), (4, 4, NULL, 1), (5, 5, 50, NULL)";

        await db.Ddl("CREATE TABLE c (id int64 PRIMARY KEY, k int64, n int64, f int64)");
        await db.Ddl("CREATE INDEX c_kn ON c (k, n)");
        await db.Write($"INSERT INTO c (id, k, n, f) VALUES {rows}");

        await db.Ddl("CREATE TABLE cz (id int64 PRIMARY KEY, k int64, n int64, f int64)");
        await db.Ddl("CREATE INDEX cz_kn ON cz (k, n)");
        await db.Write($"INSERT INTO cz (id, k, n, f) VALUES {rows}, (6, NULL, 60, 1)");

        await db.Ddl("CREATE TABLE cu (id int64 PRIMARY KEY, k int64 NOT NULL, n int64 NOT NULL, f int64)");
        await db.Ddl("CREATE UNIQUE INDEX cu_kn ON cu (k, n)");
        await db.Write("INSERT INTO cu (id, k, n, f) VALUES (1, 1, 10, 0), (2, 2, 20, 1), (3, 2, 21, 0), (4, 4, 40, 1), (5, 5, 50, NULL)");

        await db.Ddl("CREATE TABLE cd (id int64 PRIMARY KEY, k int64, n int64, f int64)");
        await db.Ddl("CREATE INDEX cd_kn ON cd (k DESC, n)");
        await db.Write($"INSERT INTO cd (id, k, n, f) VALUES {rows}");

        await db.Ddl("CREATE TABLE ce (id int64 PRIMARY KEY, k int64, n int64)");
        await db.Ddl("CREATE INDEX ce_kn ON ce (k, n)");

        return db;
    }

    private static async Task<string> PlanOf(SqlFuzzReplay db, string sql)
    {
        SqlFuzzRows rows = await db.Query("EXPLAIN " + sql);
        return Text(rows);
    }

    private static string Text(SqlFuzzRows rows) =>
        string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? ""))));

    /// <summary>The value of <paramref name="column"/> in the EXPLAIN ANALYZE row whose text holds <paramref name="node"/>.</summary>
    private static long NodeCounter(SqlFuzzRows analyzed, string node, string column)
    {
        int index = analyzed.Columns.ToList().IndexOf(column);
        Assert.That(index, Is.GreaterThanOrEqualTo(0), column);

        foreach (IReadOnlyList<ColumnValue> row in analyzed.Rows)
        {
            if (row.Any(v => v.Type == ColumnType.String && (v.StrValue ?? "").Contains(node)))
                return row[index].LongValue;
        }

        Assert.Fail($"no row of EXPLAIN ANALYZE names {node}:\n{Text(analyzed)}");
        return 0;
    }

    /// <summary>
    /// Asserts the node and the index of <paramref name="predicate"/> in the plan, then compares its rows
    /// with the general path. The reference predicate carries no index hint.
    /// </summary>
    private static async Task AssertLifted(SqlFuzzReplay db, string select, string from, string predicate, string node, string index)
    {
        string optimized = $"SELECT {select} FROM {from} WHERE {predicate}";
        string plain = System.Text.RegularExpressions.Regex.Replace(predicate, @"@\{FORCE_INDEX=\w+\}", "");
        string reference = $"SELECT {select}, (CASE WHEN ({plain}) THEN 1 ELSE 0 END) AS norec_flag FROM {from}";

        Assert.That(await PlanOf(db, optimized), Does.Contain(node).And.Contain("index=" + index), optimized);
        await db.AssertNoRecRows(optimized, reference);
    }

    /// <summary>The predicates over the outer alias <c>o</c>, with the node and the index each must plan with.</summary>
    private static readonly (string Predicate, string Node, string Index)[] Predicates =
    [
        ("o.k IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn})", "index-semi-join", "c_kn"),
        ("o.k IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn} WHERE c.f = 1)", "index-semi-join", "c_kn"),
        ("o.k IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn} WHERE c.n > 20)", "index-semi-join", "c_kn"),
        ("o.k NOT IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn})", "index-null-aware-anti-join", "c_kn"),
        ("o.k NOT IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn} WHERE c.f = 0)", "index-null-aware-anti-join", "c_kn"),
        ("o.k NOT IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn} WHERE c.f > 5)", "index-null-aware-anti-join", "c_kn"),
        ("EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k)", "index-semi-join", "c_kn"),
        ("NOT EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k)", "index-anti-join", "c_kn"),
        ("EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k AND c.n = 21)", "index-semi-join", "c_kn"),
        ("NOT EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k AND c.f = 1)", "index-anti-join", "c_kn"),
        ("EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k AND c.n < o.g * 20)", "index-semi-join", "c_kn"),
        ("NOT EXISTS (SELECT 1 FROM c@{FORCE_INDEX=c_kn} WHERE c.k = o.k AND c.f < o.g)", "index-anti-join", "c_kn"),

        // A NULL inner key: NOT IN keeps no row, and the other kinds never match it.
        ("o.k IN (SELECT cz.k FROM cz@{FORCE_INDEX=cz_kn})", "index-semi-join", "cz_kn"),
        ("o.k NOT IN (SELECT cz.k FROM cz@{FORCE_INDEX=cz_kn})", "index-null-aware-anti-join", "cz_kn"),
        ("o.k NOT IN (SELECT cz.k FROM cz@{FORCE_INDEX=cz_kn} WHERE cz.f = 0)", "index-null-aware-anti-join", "cz_kn"),
        ("NOT EXISTS (SELECT 1 FROM cz@{FORCE_INDEX=cz_kn} WHERE cz.k = o.k)", "index-anti-join", "cz_kn"),

        // An empty inner side: NOT IN keeps every row, the row with a NULL key included.
        ("o.k NOT IN (SELECT ce.k FROM ce@{FORCE_INDEX=ce_kn})", "index-null-aware-anti-join", "ce_kn"),
        ("o.k IN (SELECT ce.k FROM ce@{FORCE_INDEX=ce_kn})", "index-semi-join", "ce_kn"),
        ("NOT EXISTS (SELECT 1 FROM ce@{FORCE_INDEX=ce_kn} WHERE ce.k = o.k)", "index-anti-join", "ce_kn"),

        // A unique index probed by its first column holds more than one entry for a value.
        ("o.k IN (SELECT cu.k FROM cu@{FORCE_INDEX=cu_kn})", "index-semi-join", "cu_kn"),
        ("o.k IN (SELECT cu.k FROM cu@{FORCE_INDEX=cu_kn} WHERE cu.f = 0)", "index-semi-join", "cu_kn"),
        ("o.k NOT IN (SELECT cu.k FROM cu@{FORCE_INDEX=cu_kn})", "index-null-aware-anti-join", "cu_kn"),
        ("EXISTS (SELECT 1 FROM cu@{FORCE_INDEX=cu_kn} WHERE cu.k = o.k AND cu.n = 21)", "index-semi-join", "cu_kn"),
        ("NOT EXISTS (SELECT 1 FROM cu@{FORCE_INDEX=cu_kn} WHERE cu.k = o.k)", "index-anti-join", "cu_kn"),
        ("NOT EXISTS (SELECT 1 FROM cu@{FORCE_INDEX=cu_kn} WHERE cu.k = o.k AND cu.f < o.g)", "index-anti-join", "cu_kn"),

        // A descending key column: the range of one value runs the other way.
        ("o.k IN (SELECT cd.k FROM cd@{FORCE_INDEX=cd_kn})", "index-semi-join", "cd_kn"),
        ("o.k NOT IN (SELECT cd.k FROM cd@{FORCE_INDEX=cd_kn} WHERE cd.f = 0)", "index-null-aware-anti-join", "cd_kn"),
        ("EXISTS (SELECT 1 FROM cd@{FORCE_INDEX=cd_kn} WHERE cd.k = o.k AND cd.f = 1)", "index-semi-join", "cd_kn"),
        ("NOT EXISTS (SELECT 1 FROM cd@{FORCE_INDEX=cd_kn} WHERE cd.k = o.k)", "index-anti-join", "cd_kn"),
    ];

    private static readonly (string Select, string From)[] OuterShapes =
    [
        ("o.id", "o"),
        ("o.id, p.label", "o JOIN p ON o.g = p.g"),
        ("o.id, p.label", "o LEFT JOIN p ON o.g = p.g AND p.id < 3"),
    ];

    [Test]
    public async Task EveryKindProbesTheCompositeIndex_AndAgreesWithTheGeneralPath()
    {
        SqlFuzzReplay db = await SetupAsync();

        foreach ((string select, string from) in OuterShapes)
        {
            foreach ((string predicate, string node, string index) in Predicates)
                await AssertLifted(db, select, from, predicate, node, index);
        }
    }

    /// <summary>
    /// The answers of the NULL rules, stated as rows: outer keys are 1, 2, NULL, 4, 5, 2 and 9, and the inner
    /// keys are 1, 2, 2, 4 and 5.
    /// </summary>
    [Test]
    public async Task NotIn_ThroughACompositeIndex_FollowsTheNullRules()
    {
        SqlFuzzReplay db = await SetupAsync();

        // Outer row 3 has a NULL key: UNKNOWN against a subquery with rows, so it is not returned.
        Assert.That(await db.Rows("SELECT o.id FROM o WHERE o.k NOT IN (SELECT c.k FROM c@{FORCE_INDEX=c_kn})"),
            Is.EqualTo(new List<string> { "3:i:7" }), "only key 9 has no partner");

        // A NULL in the subquery makes NOT IN UNKNOWN or FALSE for every outer row.
        Assert.That(await db.Rows("SELECT o.id FROM o WHERE o.k NOT IN (SELECT cz.k FROM cz@{FORCE_INDEX=cz_kn})"), Is.Empty);

        // The filter removes the row with the NULL key, so the answer is the one of c.
        Assert.That(await db.Rows("SELECT o.id FROM o WHERE o.k NOT IN (SELECT cz.k FROM cz@{FORCE_INDEX=cz_kn} WHERE cz.id < 6)"),
            Is.EqualTo(new List<string> { "3:i:7" }));

        // An empty subquery keeps every outer row, the one with the NULL key too.
        Assert.That((await db.Rows("SELECT o.id FROM o WHERE o.k NOT IN (SELECT ce.k FROM ce@{FORCE_INDEX=ce_kn})")).Count, Is.EqualTo(7));

        // Both sides NOT NULL: the plain anti join, through the unique composite index.
        string plan = await PlanOf(db, "SELECT p.id FROM p WHERE p.g NOT IN (SELECT cu.k FROM cu@{FORCE_INDEX=cu_kn})");
        Assert.That(plan, Does.Contain("index-anti-join").And.Contain("index=cu_kn").And.Not.Contain("null-aware"));
        Assert.That(await db.Rows("SELECT p.id FROM p WHERE p.g NOT IN (SELECT cu.k FROM cu@{FORCE_INDEX=cu_kn})"),
            Is.EqualTo(new List<string> { "3:i:3" }), "p.g = 3 is no key of cu");
    }

    /// <summary>
    /// A selective predicate over a large inner table whose only index on the key is composite: with
    /// statistics and no hint, each of the four predicates probes the index for the one outer row. The
    /// probe reads the entries of one key, and never the whole inner table.
    /// </summary>
    [Test]
    public async Task OneOuterRow_AgainstALargeInnerTable_ProbesTheCompositeIndex_WithoutAHint()
    {
        SqlFuzzReplay db = await SetupAsync();

        await db.Ddl("CREATE TABLE pt (id int64 PRIMARY KEY, label string)");
        await db.Write("INSERT INTO pt (id, label) VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4000, 'none')");

        await db.Ddl("CREATE TABLE t (id int64 PRIMARY KEY, owner int64 NOT NULL, n int64)");
        await db.Ddl("CREATE INDEX t_owner_n ON t (owner, n)");

        // 1,200 rows: 100 for each of the owners 0 to 11.
        for (int batch = 0; batch < 4; batch++)
        {
            await db.Write("INSERT INTO t (id, owner, n) VALUES " +
                string.Join(", ", Enumerable.Range(batch * 300, 300).Select(i => $"({i}, {i % 12}, {i})")));
        }

        await db.Analyze("pt");
        await db.Analyze("t");

        (string Predicate, string Node, int Rows)[] cases =
        [
            ("pt.id = 1 AND EXISTS (SELECT 1 FROM t WHERE t.owner = pt.id)", "index-semi-join", 1),
            ("pt.id = 1 AND pt.id IN (SELECT t.owner FROM t)", "index-semi-join", 1),
            ("pt.id = 4000 AND NOT EXISTS (SELECT 1 FROM t WHERE t.owner = pt.id)", "index-anti-join", 1),
            ("pt.id = 4000 AND pt.id NOT IN (SELECT t.owner FROM t)", "index-anti-join", 1),
            ("pt.id = 1 AND NOT EXISTS (SELECT 1 FROM t WHERE t.owner = pt.id)", "index-anti-join", 0),
        ];

        foreach ((string predicate, string node, int rows) in cases)
        {
            string sql = $"SELECT pt.label FROM pt WHERE {predicate}";

            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
            Assert.That(Text(analyzed), Does.Contain(node).And.Contain("index=t_owner_n").And.Contain("ran=index"), sql);
            Assert.That(NodeCounter(analyzed, node, "kv_scan_entries"), Is.LessThanOrEqualTo(100), "the entries of one owner at most: " + sql);
            Assert.That(NodeCounter(analyzed, node, "rows_read"), Is.EqualTo(0), "no filter reads the row: " + sql);

            Assert.That((await db.Query(sql)).Rows.Count, Is.EqualTo(rows), sql);
            await db.AssertNoRecRows(sql, $"SELECT pt.label, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM pt");
        }
    }

    /// <summary>
    /// The cost still decides the method with a composite index: a few outer rows probe it, and many outer
    /// rows read the inner table once into a hash table. The inner table has 300 rows; the outer table
    /// grows from 5 to 2,005 rows between two ANALYZE runs.
    /// </summary>
    [Test]
    public async Task TheMethodFollowsTheOuterRowCount_WithACompositeIndex()
    {
        SqlFuzzReplay db = await SetupAsync();

        await db.Ddl("CREATE TABLE ob (id int64 PRIMARY KEY, k int64)");
        await db.Ddl("CREATE TABLE ib (id int64 PRIMARY KEY, k int64 NOT NULL, n int64)");
        await db.Ddl("CREATE INDEX ib_kn ON ib (k, n)");

        await db.Write("INSERT INTO ob (id, k) VALUES " + string.Join(", ", Enumerable.Range(0, 5).Select(i => $"({i}, {i * 7})")));
        await db.Write("INSERT INTO ib (id, k, n) VALUES " + string.Join(", ", Enumerable.Range(0, 300).Select(i => $"({i}, {i}, {i})")));

        await db.Analyze("ob");
        await db.Analyze("ib");

        foreach ((string predicate, string kind) in new[]
        {
            ("ob.k IN (SELECT ib.k FROM ib)", "semi-join"),
            ("EXISTS (SELECT 1 FROM ib WHERE ib.k = ob.k)", "semi-join"),
            ("NOT EXISTS (SELECT 1 FROM ib WHERE ib.k = ob.k)", "anti-join"),
        })
        {
            string sql = $"SELECT ob.id FROM ob WHERE {predicate}";
            Assert.That(await PlanOf(db, sql), Does.Contain("index-" + kind).And.Contain("index=ib_kn"), "5 outer rows against 300 inner rows: " + sql);
            await db.AssertNoRecRows(sql, $"SELECT ob.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM ob");
        }

        for (int batch = 0; batch < 4; batch++)
        {
            await db.Write("INSERT INTO ob (id, k) VALUES " +
                string.Join(", ", Enumerable.Range(100 + batch * 500, 500).Select(i => $"({i}, {i % 600})")));
        }

        await db.Analyze("ob");

        foreach ((string predicate, string kind) in new[]
        {
            ("ob.k IN (SELECT ib.k FROM ib)", "semi-join"),
            ("EXISTS (SELECT 1 FROM ib WHERE ib.k = ob.k)", "semi-join"),
            ("NOT EXISTS (SELECT 1 FROM ib WHERE ib.k = ob.k)", "anti-join"),
        })
        {
            string sql = $"SELECT ob.id FROM ob WHERE {predicate}";
            Assert.That(await PlanOf(db, sql), Does.Contain("hash-" + kind), "2,005 outer rows against 300 inner rows: " + sql);
            await db.AssertNoRecRows(sql, $"SELECT ob.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM ob");
        }
    }

    /// <summary>
    /// A probe of a composite index with no filter and no residual answers from the decoded key of the
    /// first entry and reads no inner row, for a unique index too. A probe whose filter needs the row
    /// reads it.
    /// </summary>
    [TestCase("c", "c_kn", TestName = "CompositeIndexProbe_WithoutAFilter_ReadsNoRow_NonUnique")]
    [TestCase("cu", "cu_kn", TestName = "CompositeIndexProbe_WithoutAFilter_ReadsNoRow_Unique")]
    [TestCase("cd", "cd_kn", TestName = "CompositeIndexProbe_WithoutAFilter_ReadsNoRow_Descending")]
    public async Task CompositeIndexProbe_WithoutAFilter_ReadsNoRow(string table, string index)
    {
        SqlFuzzReplay db = await SetupAsync();
        string hinted = $"{table}@{{FORCE_INDEX={index}}}";

        // Outer row 3 has a NULL key, which is never probed. An anti join answers it from one read of the
        // inner table, so the anti join case leaves that row out and counts the probes alone.
        (string Predicate, string Node, bool ReadsRows)[] cases =
        [
            ($"EXISTS (SELECT 1 FROM {hinted} WHERE {table}.k = o.k)", "index-semi-join", false),
            ($"o.id <> 3 AND NOT EXISTS (SELECT 1 FROM {hinted} WHERE {table}.k = o.k)", "index-anti-join", false),
            ($"o.k IN (SELECT {table}.k FROM {hinted})", "index-semi-join", false),
            ($"EXISTS (SELECT 1 FROM {hinted} WHERE {table}.k = o.k AND {table}.f = 1)", "index-semi-join", true),
        ];

        foreach ((string predicate, string node, bool readsRows) in cases)
        {
            string sql = $"SELECT o.id FROM o WHERE {predicate}";

            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
            Assert.That(Text(analyzed), Does.Contain("ran=index"), sql);
            Assert.That(NodeCounter(analyzed, node, "kv_scan_entries"), Is.GreaterThan(0), sql);

            long rowsRead = NodeCounter(analyzed, node, "rows_read");
            if (readsRows)
                Assert.That(rowsRead, Is.GreaterThan(0), sql);
            else
                Assert.That(rowsRead, Is.EqualTo(0), sql);
        }
    }

    /// <summary>
    /// A unique index has no entry for a row with a NULL in a key column. Row 2 of <c>un</c> has key 4 and
    /// a NULL in <c>n</c>, so a probe of <c>un_kn</c> for 4 finds nothing. The index is not used, with or
    /// without a hint, and outer row 4 keeps its match.
    /// </summary>
    [Test]
    public async Task UniqueCompositeIndex_WithANullableLaterColumn_IsNotProbed()
    {
        SqlFuzzReplay db = await SetupAsync();

        await db.Ddl("CREATE TABLE un (id int64 PRIMARY KEY, k int64 NOT NULL, n int64)");
        await db.Ddl("CREATE UNIQUE INDEX un_kn ON un (k, n)");
        await db.Write("INSERT INTO un (id, k, n) VALUES (1, 1, 10), (2, 4, NULL), (3, 4, NULL)");

        foreach (string predicate in new[]
        {
            "o.k IN (SELECT un.k FROM un{0})",
            "EXISTS (SELECT 1 FROM un{0} WHERE un.k = o.k)",
            "NOT EXISTS (SELECT 1 FROM un{0} WHERE un.k = o.k)",
            "o.k NOT IN (SELECT un.k FROM un{0})",
        })
        {
            string reference = $"SELECT o.id, (CASE WHEN ({string.Format(predicate, "")}) THEN 1 ELSE 0 END) AS norec_flag FROM o";

            foreach (string hint in new[] { "", "@{FORCE_INDEX=un_kn}" })
            {
                string sql = $"SELECT o.id FROM o WHERE {string.Format(predicate, hint)}";

                Assert.That(await PlanOf(db, sql), Does.Not.Contain("index-semi-join").And.Not.Contain("index-anti-join")
                    .And.Not.Contain("index-null-aware-anti-join"), sql);
                await db.AssertNoRecRows(sql, reference);
            }
        }

        Assert.That(await db.Rows("SELECT o.id FROM o WHERE o.k IN (SELECT un.k FROM un)"),
            Is.EqualTo(new List<string> { "3:i:1", "3:i:4" }), "outer row 4 matches the rows the unique index does not hold");
    }

    /// <summary>
    /// With more than one usable index the probe takes the one with the fewest key columns, and among those
    /// a unique one. A hint names any usable index.
    /// </summary>
    [Test]
    public async Task TheProbePrefersTheNarrowestIndex()
    {
        SqlFuzzReplay db = await SetupAsync();

        await db.Ddl("CREATE TABLE w (id int64 PRIMARY KEY, k int64 NOT NULL, n int64 NOT NULL, f int64 NOT NULL)");
        await db.Write("INSERT INTO w (id, k, n, f) VALUES (1, 1, 10, 0), (2, 2, 20, 1), (3, 2, 21, 0), (4, 4, 40, 1), (5, 5, 50, 2)");

        // Inner rows no outer key matches, so a probe for each of the few outer rows costs less than a
        // read of the inner table, whether or not the planner has a row count for it.
        await db.Write("INSERT INTO w (id, k, n, f) VALUES " + string.Join(", ", Enumerable.Range(100, 300).Select(i => $"({i}, {i}, {i}, {i})")));

        const string sql = "SELECT o.id FROM o WHERE o.k IN (SELECT w.k FROM w)";
        const string reference = "SELECT o.id, (CASE WHEN (o.k IN (SELECT w.k FROM w)) THEN 1 ELSE 0 END) AS norec_flag FROM o";

        await db.Ddl("CREATE INDEX w_knf ON w (k, n, f)");
        Assert.That(await PlanOf(db, sql), Does.Contain("index-semi-join").And.Contain("index=w_knf"));
        await db.AssertNoRecRows(sql, reference);

        await db.Ddl("CREATE INDEX w_kn ON w (k, n)");
        Assert.That(await PlanOf(db, sql), Does.Contain("index=w_kn"), "two key columns before three");
        await db.AssertNoRecRows(sql, reference);

        await db.Ddl("CREATE UNIQUE INDEX w_kf ON w (k, f)");
        Assert.That(await PlanOf(db, sql), Does.Contain("index=w_kf"), "a unique index before a non-unique one of the same width");
        await db.AssertNoRecRows(sql, reference);

        await db.Ddl("CREATE INDEX w_k ON w (k)");
        Assert.That(await PlanOf(db, sql), Does.Contain("index=w_k"), "one key column before two");
        await db.AssertNoRecRows(sql, reference);

        // An index that holds the key column in a later position cannot serve the probe.
        await db.Ddl("CREATE INDEX w_nk ON w (n, k)");
        Assert.That(await PlanOf(db, sql), Does.Contain("index=w_k"));
        Assert.That(await PlanOf(db, "SELECT o.id FROM o WHERE o.k IN (SELECT w.k FROM w@{FORCE_INDEX=w_nk})"),
            Does.Not.Contain("semi-join"), "the hint keeps the general path");

        const string hinted = "SELECT o.id FROM o WHERE o.k IN (SELECT w.k FROM w@{FORCE_INDEX=w_knf})";
        Assert.That(await PlanOf(db, hinted), Does.Contain("index-semi-join").And.Contain("index=w_knf"));
        await db.AssertNoRecRows(hinted, reference);
    }

    /// <summary>
    /// A composite primary key serves the probe by its first column, and a string key, whose type has no
    /// successor value, scans the inclusive range of the value. The inner key <c>'a'</c> is a prefix of
    /// <c>'ab'</c>, which must not match it.
    /// </summary>
    [Test]
    public async Task CompositePrimaryKey_AndAStringKey_ServeTheProbe()
    {
        SqlFuzzReplay db = await SetupAsync();

        await db.Ddl("CREATE TABLE os (id int64 PRIMARY KEY, k string)");
        await db.Write("INSERT INTO os (id, k) VALUES (1, 'a'), (2, 'ab'), (3, NULL), (4, 'b'), (5, '')");

        await db.Ddl("CREATE TABLE cs (k string NOT NULL, n int64 NOT NULL, f int64, PRIMARY KEY (k, n))");
        await db.Write("INSERT INTO cs (k, n, f) VALUES ('a', 1, 0), ('a', 2, 1), ('b', 1, 1), ('abc', 1, 0)");

        // Inner rows no outer key matches, so the probe costs less than a read of the inner table.
        await db.Write("INSERT INTO cs (k, n, f) VALUES " + string.Join(", ", Enumerable.Range(0, 300).Select(i => $"('z{i}', {i}, 0)")));

        foreach ((string predicate, string node, List<string> expected) in new[]
        {
            ("os.k IN (SELECT cs.k FROM cs)", "semi-join", new List<string> { "3:i:1", "3:i:4" }),
            ("EXISTS (SELECT 1 FROM cs WHERE cs.k = os.k AND cs.f = 1)", "semi-join", new List<string> { "3:i:1", "3:i:4" }),
            ("NOT EXISTS (SELECT 1 FROM cs WHERE cs.k = os.k)", "anti-join", new List<string> { "3:i:2", "3:i:3", "3:i:5" }),
            ("os.k NOT IN (SELECT cs.k FROM cs)", "anti-join", new List<string> { "3:i:2", "3:i:5" }),
        })
        {
            string sql = $"SELECT os.id FROM os WHERE {predicate}";

            SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
            Assert.That(Text(analyzed), Does.Contain("index-").And.Contain(node).And.Contain("ran=index"), sql);
            Assert.That(await db.Rows(sql), Is.EqualTo(expected), sql);
            await db.AssertNoRecRows(sql, $"SELECT os.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM os");
        }
    }

    /// <summary>
    /// A hash build that passes its limit with spilling off continues as an index lookup, also through a
    /// composite index.
    /// </summary>
    [Test]
    public async Task HashBuildPastItsLimit_WithSpillOff_ProbesTheCompositeIndex()
    {
        SqlFuzzReplay db = await SetupAsync(PlanOptions with { SpillEnabled = false, HashJoinMaxBuildRows = 1 });

        await db.Ddl("CREATE TABLE ob (id int64 PRIMARY KEY, k int64)");
        await db.Ddl("CREATE TABLE ib (id int64 PRIMARY KEY, k int64 NOT NULL, n int64)");
        await db.Ddl("CREATE INDEX ib_kn ON ib (k, n)");

        await db.Write("INSERT INTO ib (id, k, n) VALUES " + string.Join(", ", Enumerable.Range(0, 20).Select(i => $"({i}, {i}, {i})")));

        for (int batch = 0; batch < 4; batch++)
        {
            await db.Write("INSERT INTO ob (id, k) VALUES " +
                string.Join(", ", Enumerable.Range(batch * 500, 500).Select(i => $"({i}, {i % 40})")));
        }

        await db.Analyze("ob");
        await db.Analyze("ib");

        const string predicate = "ob.k IN (SELECT ib.k FROM ib)";
        string sql = $"SELECT ob.id FROM ob WHERE {predicate}";

        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        Assert.That(Text(analyzed), Does.Contain("hash-semi-join").And.Contain("ran=index"), "the planner chose the hash, and the build passed one row");

        Assert.That((await db.Query(sql)).Rows.Count, Is.EqualTo(1000));
        await db.AssertNoRecRows(sql, $"SELECT ob.id, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM ob");
    }

    /// <summary>
    /// Under Serializable read-write a probe takes its predicate lock before it reads. The lock of a
    /// unique index probed by its first column covers the entries that start with the value. The answers
    /// are the ones of a read-only snapshot.
    /// </summary>
    [Test]
    public async Task ProbesInAReadWriteTransaction_GiveTheSameRows()
    {
        SqlFuzzReplay db = await SetupAsync();

        foreach ((string predicate, string _, string _) in Predicates)
        {
            string sql = $"SELECT o.id FROM o WHERE {predicate}";

            List<string> snapshot = await db.Rows(sql);
            List<string> locked = SqlFuzzValues.Multiset((await db.Query(sql, readWrite: true)).Rows);

            Assert.That(locked, Is.EqualTo(snapshot), sql);
        }
    }
}
