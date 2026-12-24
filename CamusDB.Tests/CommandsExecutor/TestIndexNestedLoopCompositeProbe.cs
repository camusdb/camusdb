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
using CamusDB.Core.Storage.Kv;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An index nested-loop join probes an index with several key columns by its first columns: each one is
/// bound by a join equality, or by a constant of the right-side predicates. Each case asserts the probe
/// key in the plan and compares the rows with the hash join and with the nested loop of the same query.
///
/// <para>The outer table <c>o</c> holds repeated keys, NULLs in each key column and keys with no match.
/// The inner tables hold the same rows behind different indexes. <c>ln</c> has a non-unique index on
/// <c>(w, i)</c> and a NULL in each column. <c>lu</c> has the primary key <c>(w, i, n)</c>. <c>lx</c> has
/// a unique index on <c>(w, i)</c> with both columns nullable. <c>ld</c> and <c>le</c> have one
/// descending key column each. <c>ls</c> has a string as the first key column, a type with no fixed
/// width.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestIndexNestedLoopCompositeProbe : BaseTest
{
    /// <summary>
    /// The heuristic join order keeps the outer table first for these queries. Auto-analyze and the
    /// result cache are off, so each read runs its own plan.
    /// </summary>
    private CamusDBOptions HeuristicOrder => Options with
    {
        CostBasedJoinOrderEnabled = false,
        AutoAnalyzeEnabled = false,
        QueryResultCacheEnabled = false,
    };

    private CamusDBOptions CostBasedOrder => Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false };

    private async Task<SqlFuzzReplay> CreateAsync(CamusDBOptions options)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);
        return new SqlFuzzReplay(executor, database, dbname);
    }

    private async Task<SqlFuzzReplay> SetupAsync(CamusDBOptions? options = null)
    {
        SqlFuzzReplay db = await CreateAsync(options ?? HeuristicOrder);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, w int64, i int64, s string)");
        await Insert(db, "o (id, w, i, s)",
            "(1, 1, 10, 'a')", "(2, 1, 11, 'a')", "(3, 1, 10, 'b')", "(4, 2, 10, 'ab')", "(5, 2, 12, 'a')",
            "(6, NULL, 10, NULL)", "(7, 1, NULL, 'a')", "(8, NULL, NULL, 'b')", "(9, 9, 99, 'zz')", "(10, 2, 10, 'ab')", "(11, 3, 30, '')");

        string[] nullable =
        [
            "(1, 1, 10, 0, 'a', 1)", "(2, 1, 10, 1, 'a', 2)", "(3, 1, 11, 0, 'b', 3)", "(4, 2, 10, 0, 'ab', 4)", "(5, 2, 12, 5, 'abc', NULL)",
            "(6, NULL, 10, 0, NULL, 6)", "(7, 1, NULL, 0, 'a', 7)", "(8, 3, 30, 0, '', 8)", "(9, 3, 31, 0, '', 9)", "(10, 1, 12, 2, 'a', 10)",
        ];
        string[] present = nullable.Where(r => !r.Contains("NULL, 10") && !r.Contains("1, NULL")).ToArray();

        const string columns = "(id int64 PRIMARY KEY, w int64, i int64, n int64, s string, v int64)";

        await db.Ddl("CREATE TABLE ln " + columns);
        await db.Ddl("CREATE INDEX ln_wi ON ln (w, i)");
        await Insert(db, "ln (id, w, i, n, s, v)", nullable);

        await db.Ddl("CREATE TABLE lu (id int64 NOT NULL, w int64, i int64, n int64, s string, v int64, PRIMARY KEY (w, i, n))");
        await Insert(db, "lu (id, w, i, n, s, v)", present);

        // One row for each (w, i): a unique index with nullable columns. It has no entry for rows 6 and 7.
        await db.Ddl("CREATE TABLE lx " + columns);
        await db.Ddl("CREATE UNIQUE INDEX lx_wi ON lx (w, i)");
        await Insert(db, "lx (id, w, i, n, s, v)", nullable.Where(r => !r.StartsWith("(2,")).ToArray());

        await db.Ddl("CREATE TABLE ld " + columns);
        await db.Ddl("CREATE INDEX ld_wi ON ld (w DESC, i)");
        await Insert(db, "ld (id, w, i, n, s, v)", nullable);

        await db.Ddl("CREATE TABLE le " + columns);
        await db.Ddl("CREATE INDEX le_wi ON le (w, i DESC)");
        await Insert(db, "le (id, w, i, n, s, v)", nullable);

        await db.Ddl("CREATE TABLE ls " + columns);
        await db.Ddl("CREATE INDEX ls_si ON ls (s, i)");
        await Insert(db, "ls (id, w, i, n, s, v)", nullable);

        return db;
    }

    private static async Task Insert(SqlFuzzReplay db, string target, params string[] rows)
    {
        (int affected, string? error) = await db.Write($"INSERT INTO {target} VALUES {string.Join(", ", rows)}");
        Assert.That(error, Is.Null, target);
        Assert.That(affected, Is.EqualTo(rows.Length), target);
    }

    private static string Text(SqlFuzzRows rows) =>
        string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? ""))));

    private static async Task<string> PlanOf(SqlFuzzReplay db, string sql) => Text(await db.Query("EXPLAIN " + sql));

    /// <summary>The value of <paramref name="column"/> in the EXPLAIN ANALYZE row of the index nested-loop join.</summary>
    private static async Task<long> ProbeCounter(SqlFuzzReplay db, string sql, string column)
    {
        SqlFuzzRows analyzed = await db.Query("EXPLAIN (ANALYZE) " + sql);
        int index = analyzed.Columns.ToList().IndexOf(column);

        foreach (IReadOnlyList<ColumnValue> row in analyzed.Rows)
        {
            if (row.Any(v => v.Type == ColumnType.String && (v.StrValue ?? "").Contains("index-nested-loop-join")))
                return row[index].LongValue;
        }

        Assert.Fail($"no index nested-loop join in the plan of {sql}:\n{Text(analyzed)}");
        return 0;
    }

    /// <summary>
    /// Asserts that the forced index nested loop of <paramref name="sql"/> has <paramref name="probe"/> in
    /// its plan, and that it returns the rows of the hash join and of the nested loop. Returns the rows.
    /// </summary>
    private static async Task<List<string>> AssertProbe(SqlFuzzReplay db, string sql, string probe)
    {
        CamusDB.Core.Statistics.StatisticsManager stats = db.Executor.Statistics;

        try
        {
            stats.ForceIndexNestedLoopForTesting = true;
            Assert.That(await PlanOf(db, sql), Does.Contain("index-nested-loop-join").And.Contain(probe), sql);
            List<string> probed = await db.Rows(sql);
            stats.ForceIndexNestedLoopForTesting = false;

            stats.ForceHashJoinForTesting = true;
            Assert.That(await PlanOf(db, sql), Does.Contain("hash-join"), sql);
            List<string> hashed = await db.Rows(sql);
            stats.ForceHashJoinForTesting = false;

            stats.ForceNestedLoopForTesting = true;
            List<string> looped = await db.Rows(sql);

            Assert.That(probed, Is.EqualTo(hashed), "index probe against hash join: " + sql);
            Assert.That(probed, Is.EqualTo(looped), "index probe against nested loop: " + sql);
            return probed;
        }
        finally
        {
            stats.ForceIndexNestedLoopForTesting = false;
            stats.ForceHashJoinForTesting = false;
            stats.ForceNestedLoopForTesting = false;
        }
    }

    /// <summary>The right table, the <c>ON</c> predicate, and the probe that the plan must show.</summary>
    private static readonly (string Right, string On, string Probe)[] Probes =
    [
        // The first key column alone: the range of one value.
        ("ln", "r.w = o.w", "index=ln_wi, left=o.w, right=w"),
        ("lu", "r.w = o.w", "index=~pk, left=o.w, right=w"),
        ("ld", "r.w = o.w", "index=ld_wi, left=o.w, right=w"),
        ("le", "r.w = o.w", "index=le_wi, left=o.w, right=w"),
        ("ls", "r.s = o.s", "index=ls_si, left=o.s, right=s"),

        // Two columns from the left row, in either order in the ON.
        ("ln", "r.i = o.i AND r.w = o.w", "index=ln_wi, left=(o.w, o.i), right=(w, i)"),
        ("lu", "r.w = o.w AND o.i = r.i", "index=~pk, left=(o.w, o.i), right=(w, i)"),
        ("lx", "r.w = o.w AND r.i = o.i", "index=lx_wi, left=(o.w, o.i), right=(w, i)"),
        ("ld", "r.w = o.w AND r.i = o.i", "index=ld_wi, left=(o.w, o.i), right=(w, i)"),
        ("le", "r.w = o.w AND r.i = o.i", "index=le_wi, left=(o.w, o.i), right=(w, i)"),
        ("ls", "r.s = o.s AND r.i = o.i", "index=ls_si, left=(o.s, o.i), right=(s, i)"),

        // A constant for one of the columns, first or second in the key.
        ("ln", "r.w = 1 AND r.i = o.i", "index=ln_wi, left=(1, o.i), right=(w, i)"),
        ("ln", "r.w = o.w AND r.i = 10", "index=ln_wi, left=(o.w, 10), right=(w, i)"),
        ("lu", "r.w = 1 AND r.i = o.i", "index=~pk, left=(1, o.i), right=(w, i)"),
        ("lu", "r.w = 1 AND r.i = o.i AND r.n = 0", "index=~pk, left=(1, o.i, 0), right=(w, i, n)"),
        ("lx", "r.w = 2 AND r.i = o.i", "index=lx_wi, left=(2, o.i), right=(w, i)"),
        ("ld", "r.w = 1 AND r.i = o.i", "index=ld_wi, left=(1, o.i), right=(w, i)"),
        ("le", "r.w = o.w AND r.i = 10", "index=le_wi, left=(o.w, 10), right=(w, i)"),
        ("ls", "r.s = 'a' AND r.i = o.i", "index=ls_si, left=('a', o.i), right=(s, i)"),

        // A join equality wins over a constant on the same column. The constant still filters.
        ("ln", "r.w = o.w AND r.w = 1 AND r.i = o.i", "index=ln_wi, left=(o.w, o.i), right=(w, i)"),

        // Predicates that the probe does not use.
        ("ln", "r.w = o.w AND r.i <> o.i", "index=ln_wi, left=o.w, right=w"),
        ("lu", "r.w = o.w AND r.n = 0", "index=~pk, left=o.w, right=w"),
        ("lu", "r.w = o.w AND r.i = o.i AND r.v > o.id", "index=~pk, left=(o.w, o.i), right=(w, i)"),
        ("ln", "r.w = o.w AND r.i = NULL", "index=ln_wi, left=o.w, right=w"),

        // A constant on the left table, whose column has the name of a right key column.
        ("ln", "r.w = o.w AND o.i = 10", "index=ln_wi, left=o.w, right=w"),
        ("lu", "o.w = 1 AND r.w = o.w AND o.i = 11", "index=~pk, left=o.w, right=w"),
    ];

    private static IEnumerable<string> Statements(string right, string on)
    {
        yield return $"SELECT o.id AS left_id, r.id AS right_id, r.v FROM o JOIN {right} r ON {on}";
        yield return $"SELECT o.id AS left_id, r.id AS right_id, r.v FROM o LEFT JOIN {right} r ON {on}";
    }

    [Test]
    public async Task EveryProbeShape_AgreesWithTheOtherJoins()
    {
        SqlFuzzReplay db = await SetupAsync();

        foreach ((string right, string on, string probe) in Probes)
        {
            foreach (string sql in Statements(right, on))
                await AssertProbe(db, sql, probe);
        }
    }

    /// <summary>One outer row for each probe batch and no memo: each outer row runs its own probe.</summary>
    [Test]
    public async Task EveryProbeShape_WithOneRowBatchesAndNoMemo_AgreesWithTheOtherJoins()
    {
        SqlFuzzReplay db = await SetupAsync(HeuristicOrder with { IndexScanFetchBatchSize = 1 });
        db.Executor.Statistics.IndexProbeMemoCapacityForTesting = 0;

        foreach ((string right, string on, string probe) in Probes)
        {
            foreach (string sql in Statements(right, on))
                await AssertProbe(db, sql, probe);
        }
    }

    /// <summary>The rows of two shapes, stated in full: a repeated outer key, a NULL in each key column, a miss.</summary>
    [Test]
    public async Task ProbeOfTwoColumns_ReturnsTheMatchesOfEachOuterRow()
    {
        SqlFuzzReplay db = await SetupAsync();

        Assert.That(await AssertProbe(db, "SELECT o.id AS left_id, r.id AS right_id FROM o JOIN lu r ON r.w = o.w AND r.i = o.i", "index=~pk"),
            Is.EquivalentTo(new[] { "3:i:1 3:i:1", "3:i:1 3:i:2", "3:i:2 3:i:3", "3:i:3 3:i:1", "3:i:3 3:i:2", "3:i:4 3:i:4", "4:i:10 3:i:4", "3:i:5 3:i:5", "4:i:11 3:i:8" }));

        List<string> padded = await AssertProbe(db, "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN lu r ON r.w = 1 AND r.i = o.i AND r.n = 0", "left=(1, o.i, 0)");
        Assert.That(padded.Count, Is.EqualTo(11), "each outer row appears once: the probe key is the whole primary key");
    }

    /// <summary>
    /// A unique index has no entry for a row with a NULL in a key column. A probe of its first column
    /// would lose such a row, so the join does not use it while a later key column can be NULL. The same
    /// index serves a probe of the whole key, and a probe of its first column after the later column is
    /// NOT NULL.
    /// </summary>
    [Test]
    public async Task UniqueIndexWithANullableLaterColumn_IsNotProbedByItsPrefix()
    {
        SqlFuzzReplay db = await SetupAsync();
        db.Executor.Statistics.ForceIndexNestedLoopForTesting = true;

        const string byPrefix = "SELECT o.id AS left_id, r.id AS right_id FROM o JOIN lx r ON r.w = o.w";
        Assert.That(await PlanOf(db, byPrefix), Does.Not.Contain("index-nested-loop-join"));
        Assert.That((await db.Query(byPrefix + " AND r.id = 7")).Rows.Count, Is.EqualTo(4), "row 7 has a NULL in i, and four outer rows have w = 1");

        await db.Write("DELETE FROM lx WHERE i IS NULL");
        await db.Ddl("ALTER TABLE lx ALTER COLUMN i SET NOT NULL");
        await AssertProbe(db, byPrefix, "index=lx_wi, left=o.w, right=w");
    }

    /// <summary>
    /// A constant in the WHERE of a query binds a key column for an inner join. For the right side of a
    /// left outer join it does not, because the WHERE applies to the padded rows.
    /// </summary>
    [Test]
    public async Task ConstantInTheWhere_BindsAKeyColumn_OfAnInnerJoinOnly()
    {
        SqlFuzzReplay db = await SetupAsync(CostBasedOrder);

        // The hint keeps the probe independent of the cost, and the join order search keeps o first
        // because the probe costs less than a scan of ln.
        await AssertRowsOfAllJoins(db, "SELECT o.id AS left_id, r.id AS right_id FROM o JOIN ln r ON r.i = o.i WHERE r.w = 1");
        await AssertRowsOfAllJoins(db, "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN ln r ON r.i = o.i WHERE r.w = 1");
        await AssertRowsOfAllJoins(db, "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN ln r ON r.w = o.w AND r.i = o.i WHERE r.i IS NULL");

        db.Executor.Statistics.ForceIndexNestedLoopForTesting = true;
        Assert.That(await PlanOf(db, "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN ln r ON r.w = o.w WHERE r.i = 10"),
            Does.Contain("left=o.w, right=w"));
        Assert.That(await PlanOf(db, "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN ln r ON r.i = o.i WHERE r.w = 1"),
            Does.Not.Contain("index-nested-loop-join"), "the WHERE constant is no part of the join, so no first key column is bound");
    }

    private static async Task AssertRowsOfAllJoins(SqlFuzzReplay db, string sql)
    {
        CamusDB.Core.Statistics.StatisticsManager stats = db.Executor.Statistics;
        List<string> chosen = await db.Rows(sql);

        stats.ForceIndexNestedLoopForTesting = true;
        List<string> probed = await db.Rows(sql);
        stats.ForceIndexNestedLoopForTesting = false;

        stats.ForceNestedLoopForTesting = true;
        List<string> looped = await db.Rows(sql);
        stats.ForceNestedLoopForTesting = false;

        Assert.That(chosen, Is.EqualTo(looped), sql);
        Assert.That(probed, Is.EqualTo(looped), sql);
    }

    /// <summary>
    /// A prefix of a unique index with more entries than one probe page streams its rows, once for all the
    /// outer rows that carry the key. The neighbor keys keep their own rows.
    /// </summary>
    [Test]
    public async Task PrefixOfAUniqueIndex_WiderThanOneProbePage_ReturnsEveryRow()
    {
        SqlFuzzReplay db = await CreateAsync(HeuristicOrder);
        int wide = KvStoreConstants.DefaultPageSize + 90;

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, w int64)");
        await Insert(db, "o (id, w)", "(1, 5)", "(2, 5)", "(3, 4)", "(4, 6)", "(5, 7)");
        await db.Ddl("CREATE TABLE st (w int64, i int64, q int64, PRIMARY KEY (w, i))");
        await Insert(db, "st (w, i, q)", Enumerable.Range(0, wide).Select(i => $"(5, {i}, {i % 7})").ToArray());
        await Insert(db, "st (w, i, q)", "(4, 1, 1)", "(4, 2, 2)", "(6, 0, 3)");

        const string sql = "SELECT o.id AS left_id, st.i, st.q FROM o JOIN st ON st.w = o.w";
        Assert.That((await AssertProbe(db, sql, "index=~pk, left=o.w, right=w")).Count, Is.EqualTo(2 * wide + 3));

        // With the memo off, each outer row of the wide key reads it again.
        db.Executor.Statistics.IndexProbeMemoCapacityForTesting = 0;
        await AssertProbe(db, sql, "index=~pk, left=o.w, right=w");
        await AssertProbe(db, "SELECT o.id AS left_id, st.i FROM o LEFT JOIN st ON st.w = o.w AND st.q = 3", "index=~pk, left=o.w, right=w");
    }

    /// <summary>A branch reads its own entries, the ones of its parent, and hides the ones it deleted.</summary>
    [Test]
    public async Task ProbesOfABranchDatabase_MergeTheEntriesOfItsParent()
    {
        // BRANCH FROM names the root in SQL, so its name must start with a letter.
        CommandExecutor executor = CreateCommandExecutor(HeuristicOrder);
        string root = "root_" + System.Guid.NewGuid().ToString("n");
        DatabaseDescriptor database = await executor.CreateDatabase(new(name: root, ifNotExists: false));
        TrackDatabase(root, executor);
        SqlFuzzReplay parent = new(executor, database, root);

        await parent.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, w int64, i int64)");
        await Insert(parent, "o (id, w, i)", "(1, 1, 10)", "(2, 1, 11)", "(3, 2, 10)");
        await parent.Ddl("CREATE TABLE st (w int64, i int64, q int64, PRIMARY KEY (w, i))");
        await parent.Ddl("CREATE INDEX st_qw ON st (q, w)");
        await Insert(parent, "st (w, i, q)", "(1, 10, 1)", "(1, 11, 1)", "(1, 12, 2)", "(2, 10, 1)");

        string name = "branch_" + System.Guid.NewGuid().ToString("n");
        await parent.Ddl($"CREATE DATABASE {name} BRANCH FROM {root}");
        SqlFuzzReplay branch = new(executor, await executor.OpenDatabase(name), name);

        await branch.Write("DELETE FROM st WHERE w = 1 AND i = 11");
        await branch.Write("INSERT INTO st (w, i, q) VALUES (1, 13, 1), (2, 11, 1)");
        await branch.Write("UPDATE st SET q = 9 WHERE w = 2 AND i = 10");

        List<string> byPrefix = await AssertProbe(branch, "SELECT o.id AS left_id, st.i, st.q FROM o JOIN st ON st.w = o.w", "index=~pk, left=o.w, right=w");
        Assert.That(byPrefix.Count, Is.EqualTo(2 * 3 + 2), "w = 1 has items 10, 12 and 13, and w = 2 has items 10 and 11");

        Assert.That((await AssertProbe(branch, "SELECT o.id AS left_id, st.q FROM o JOIN st ON st.w = 1 AND st.i = o.i", "left=(1, o.i), right=(w, i)")).Count, Is.EqualTo(2));
        Assert.That((await AssertProbe(branch, "SELECT o.id AS left_id, st.i FROM o JOIN st ON st.w = o.w AND st.q = 1", "left=(1, o.w), right=(q, w)")).Count, Is.EqualTo(5));
        Assert.That((await AssertProbe(parent, "SELECT o.id AS left_id, st.i, st.q FROM o JOIN st ON st.w = o.w", "index=~pk, left=o.w, right=w")).Count, Is.EqualTo(7), "the parent keeps its rows");
    }

    /// <summary>
    /// An index hint on the right table selects the index of the probe, and the join then runs the probe
    /// when a hash join would cost less. A hint that names an index the join cannot probe has no effect.
    /// </summary>
    [Test]
    public async Task ForcedIndex_SelectsTheProbe()
    {
        SqlFuzzReplay db = await CreateAsync(HeuristicOrder);

        await db.Ddl("CREATE TABLE o (id int64 PRIMARY KEY, w int64, i int64)");
        await Insert(db, "o (id, w, i)", Enumerable.Range(0, 400).Select(k => $"({k}, {k % 4}, {k % 50})").ToArray());
        await db.Ddl("CREATE TABLE st (id int64 PRIMARY KEY, w int64 NOT NULL, i int64 NOT NULL, q int64)");
        await db.Ddl("CREATE INDEX st_w ON st (w)");
        await db.Ddl("CREATE INDEX st_wi ON st (w, i)");
        await db.Ddl("CREATE INDEX st_q ON st (q, w)");
        await Insert(db, "st (id, w, i, q)", Enumerable.Range(0, 200).Select(k => $"({k}, {k % 4}, {k / 4}, {k})").ToArray());
        await db.Analyze("o");
        await db.Analyze("st");

        const string on = "ON st.w = o.w AND st.i = o.i";
        string unhinted = await PlanOf(db, $"SELECT o.id, st.q FROM o JOIN st {on}");
        Assert.That(unhinted, Does.Contain("hash-join"), "400 outer rows with 100 distinct keys against 200 inner rows");

        foreach ((string hint, string plan) in new[]
        {
            ("st_wi", "index=st_wi, left=(o.w, o.i), right=(w, i)"),
            ("st_w", "index=st_w, left=o.w, right=w"),
            ("st_q", "hash-join"),
        })
        {
            string sql = $"SELECT o.id, st.q FROM o JOIN st@{{FORCE_INDEX={hint}}} {on}";
            Assert.That(await PlanOf(db, sql), Does.Contain(plan), sql);
            Assert.That(await db.Rows(sql), Is.EqualTo(await db.Rows($"SELECT o.id, st.q FROM o JOIN st {on}")), sql);
        }

        // The join-order search gives the hinted table the same operator.
        SqlFuzzReplay costed = await db.On(CreateCommandExecutor(CostBasedOrder));
        string forced = $"SELECT o.id, st.q FROM o JOIN st@{{FORCE_INDEX=st_wi}} {on} WHERE o.id < 300";
        string costedPlan = await PlanOf(costed, forced);
        Assert.That(costedPlan, Does.Contain("index=st_wi").Or.Contain("hash-join"), costedPlan);
        Assert.That(await costed.Rows(forced), Is.EqualTo(await db.Rows(forced)));
    }

    /// <summary>
    /// The probe reads what it needs with no hint, by the statistics alone: a few parts of a large line
    /// table through the first column of <c>(part, supplier)</c>, and the items of a few order lines
    /// through the primary key <c>(warehouse, item)</c> with the warehouse as a constant.
    /// </summary>
    [Test]
    public async Task FewOuterRows_AgainstALargeTable_ProbeTheCompositeIndex()
    {
        SqlFuzzReplay db = await CreateAsync(CostBasedOrder);
        await CreateWarehouseTables(db);

        // Two parts of 200, each with 10 lines of 2,000.
        const string lines = "SELECT SUM(l.price) FROM line l, part p WHERE p.id = l.part AND p.brand = 'b7' AND p.container = 'c3'";
        Assert.That(await PlanOf(db, lines), Does.Contain("index-nested-loop-join").And.Contain("index=line_part_supp, left=p.id, right=part"));
        Assert.That(await ProbeCounter(db, lines, "kv_scan_entries"), Is.EqualTo(20), "the lines of two parts");
        Assert.That(await ProbeCounter(db, lines, "rows_read"), Is.EqualTo(20));
        await AssertRowsOfAllJoins(db, lines);

        // Thirty order lines name twenty items of a warehouse with 500.
        const string stock = "SELECT DISTINCT s.i FROM ol JOIN stock s ON s.i = ol.item WHERE ol.w = 1 AND ol.d = 2 AND s.w = 1 AND s.q < 400";
        Assert.That(await PlanOf(db, stock), Does.Contain("index-nested-loop-join").And.Contain("index=~pk, left=(1, ol.item), right=(w, i)"));
        Assert.That(await ProbeCounter(db, stock, "kv_lookups"), Is.EqualTo(20), "one point lookup for each distinct item");
        Assert.That(await ProbeCounter(db, stock, "rows_read"), Is.EqualTo(20));
        await AssertRowsOfAllJoins(db, stock);
    }

    /// <summary>
    /// The cost comparison still decides. A join with many distinct outer keys reads the inner table once
    /// into a hash table. So does one whose probe key leaves out a join equality: each outer row would form
    /// a pair with every row of its warehouse, and reject all but a few.
    /// </summary>
    [Test]
    public async Task ManyOuterRows_OrAnEqualityOutsideTheProbeKey_KeepTheHashJoin()
    {
        SqlFuzzReplay db = await CreateAsync(CostBasedOrder);
        await CreateWarehouseTables(db);

        foreach (string sql in new[]
        {
            "SELECT COUNT(*) FROM line l JOIN part p ON p.id = l.part AND l.supp = p.id",
            "SELECT COUNT(*) FROM ol JOIN stock s ON s.i = ol.item AND s.w = ol.w",
            "SELECT COUNT(*) FROM stock s JOIN ol ON ol.w = s.w AND ol.item = s.i WHERE s.q < 50",
        })
        {
            Assert.That(await PlanOf(db, sql), Does.Contain("hash-join").And.Not.Contain("index-nested-loop-join"), sql);
            await AssertRowsOfAllJoins(db, sql);
        }
    }

    /// <summary>
    /// 200 parts with 10 lines each behind <c>(part, supp)</c>; 3 warehouses with 500 items behind the
    /// primary key <c>(w, i)</c>; and 3,000 order lines, 10 districts for each warehouse, where district 2
    /// of warehouse 1 has 30 lines over 20 items. All analyzed.
    /// </summary>
    private static async Task CreateWarehouseTables(SqlFuzzReplay db)
    {
        await db.Ddl("CREATE TABLE part (id int64 PRIMARY KEY, brand string NOT NULL, container string NOT NULL)");
        await db.Ddl("CREATE TABLE line (ord int64, num int64, part int64 NOT NULL, supp int64 NOT NULL, price int64 NOT NULL, PRIMARY KEY (ord, num))");
        await db.Ddl("CREATE INDEX line_part_supp ON line (part, supp)");
        await Insert(db, "part (id, brand, container)", Enumerable.Range(0, 200).Select(i => $"({i}, 'b{i % 10}', 'c{i / 10 % 10}')").ToArray());

        for (int batch = 0; batch < 2_000; batch += 500)
            await Insert(db, "line (ord, num, part, supp, price)", Enumerable.Range(batch, 500).Select(i => $"({i / 4}, {i % 4}, {i % 200}, {i % 37}, {i % 90})").ToArray());

        await db.Ddl("CREATE TABLE stock (w int64, i int64, q int64 NOT NULL, PRIMARY KEY (w, i))");
        await db.Ddl("CREATE TABLE ol (w int64, d int64, o int64, n int64, item int64 NOT NULL, PRIMARY KEY (w, d, o, n))");

        for (int w = 1; w <= 3; w++)
        {
            int warehouse = w;
            await Insert(db, "stock (w, i, q)", Enumerable.Range(0, 500).Select(i => $"({warehouse}, {i}, {i % 100})").ToArray());

            for (int d = 0; d < 10; d++)
            {
                int district = d;
                int count = warehouse == 1 && district == 2 ? 30 : 100;
                int items = warehouse == 1 && district == 2 ? 20 : 500;
                await Insert(db, "ol (w, d, o, n, item)", Enumerable.Range(0, count)
                    .Select(i => $"({warehouse}, {district}, {i / 10}, {i % 10}, {(i * 7 + district * 13) % items})").ToArray());
            }
        }

        foreach (string table in new[] { "part", "line", "stock", "ol" })
            await db.Analyze(table);
    }

    /// <summary>
    /// Three tables where the key of the last one comes from two others: <c>line(ord, num)</c> takes
    /// <c>ord</c> from one table and <c>num</c> from the other. The join-order search and the builder find
    /// the probe only when both tables are on the left side.
    /// </summary>
    [Test]
    public async Task KeyColumnsFromTwoLeftTables_BindOneProbe()
    {
        SqlFuzzReplay db = await CreateAsync(CostBasedOrder);
        await CreateWarehouseTables(db);

        await db.Ddl("CREATE TABLE a (id int64 PRIMARY KEY, ord int64, g int64 NOT NULL)");
        await db.Ddl("CREATE TABLE b (id int64 PRIMARY KEY, num int64, g int64 NOT NULL)");
        await Insert(db, "a (id, ord, g)", "(1, 10, 1)", "(2, 20, 1)", "(3, NULL, 1)", "(4, 30, 2)");
        await Insert(db, "b (id, num, g)", "(1, 0, 1)", "(2, 3, 2)", "(3, NULL, 1)", "(4, 9, 1)");
        await db.Analyze("a");
        await db.Analyze("b");

        const string sql = "SELECT a.id AS aid, b.id AS bid, l.price FROM a JOIN b ON a.g = b.g JOIN line l ON l.ord = a.ord AND l.num = b.num";
        Assert.That(await PlanOf(db, sql), Does.Contain("index=~pk, left=(a.ord, b.num), right=(ord, num)"));
        await AssertRowsOfAllJoins(db, sql);
        Assert.That((await db.Query(sql)).Rows.Count, Is.EqualTo(3));
    }

    /// <summary>
    /// An index with more bound columns wins, except when the statistics show that another returns fewer
    /// rows for each probe: <c>(tenant, status)</c> has six distinct values, and <c>customer</c> has 300.
    /// </summary>
    [Test]
    public async Task StatisticsCanPreferFewerBoundColumns_WhenTheyReturnFewerRows()
    {
        SqlFuzzReplay db = await CreateAsync(HeuristicOrder);

        await db.Ddl("CREATE TABLE c (id int64 PRIMARY KEY, tenant int64 NOT NULL)");
        await Insert(db, "c (id, tenant)", "(1, 1)", "(2, 2)", "(3, 1)");
        await db.Ddl("CREATE TABLE orders (id int64 PRIMARY KEY, tenant int64 NOT NULL, status string NOT NULL, customer int64 NOT NULL)");
        await db.Ddl("CREATE INDEX orders_status ON orders (tenant, status)");
        await db.Ddl("CREATE INDEX orders_customer ON orders (customer)");
        await Insert(db, "orders (id, tenant, status, customer)",
            Enumerable.Range(0, 600).Select(i => $"({i}, {i % 2 + 1}, '{(i % 3 == 0 ? "open" : i % 3 == 1 ? "paid" : "sent")}', {i % 300})").ToArray());

        const string sql = "SELECT c.id AS cid, o.id AS left_id FROM c LEFT JOIN orders o ON o.tenant = c.tenant AND o.status = 'open' AND o.customer = c.id";
        await AssertProbe(db, sql, "index=orders_status, left=(c.tenant, 'open'), right=(tenant, status)");

        await db.Analyze("orders");
        await AssertProbe(db, sql, "index=orders_customer, left=c.id, right=customer");
    }

    /// <summary>
    /// The plan cache keeps the join order and not the probe key, so a statement that runs again with
    /// another constant or another parameter value probes with the new one.
    /// </summary>
    [Test]
    public async Task ReplayedPlan_ProbesWithTheConstantsOfItsOwnStatement()
    {
        SqlFuzzReplay db = await CreateAsync(CostBasedOrder with { PlanCacheEnabled = true });
        await CreateWarehouseTables(db);

        foreach (int w in new[] { 1, 2, 3, 1 })
        {
            string sql = $"SELECT s.w, s.i, s.q FROM ol JOIN stock s ON s.i = ol.item WHERE ol.w = 1 AND ol.d = 2 AND s.w = {w}";
            Assert.That(await PlanOf(db, sql), Does.Contain($"left=({w}, ol.item)"));
            SqlFuzzRows rows = await db.Query(sql);
            Assert.That(rows.Rows.Count, Is.EqualTo(30));
            Assert.That(rows.Rows.Select(r => r[0].LongValue).Distinct(), Is.EqualTo(new[] { (long)w }));
            await AssertRowsOfAllJoins(db, sql);
        }
    }

    /// <summary>
    /// A correlated subquery with a join runs once for each outer row, and the outer value is a constant of
    /// that run. The probe must use the value of the current outer row.
    /// </summary>
    [Test]
    public async Task CorrelatedSubquery_ProbesWithTheValueOfEachOuterRow()
    {
        SqlFuzzReplay db = await SetupAsync(CostBasedOrder);

        await db.Ddl("CREATE TABLE q (id int64 PRIMARY KEY, w int64)");
        await Insert(db, "q (id, w)", "(1, 1)", "(2, 2)", "(3, 3)", "(4, 7)", "(5, NULL)", "(6, 1)");

        foreach (string sql in new[]
        {
            "SELECT q.id, (SELECT COUNT(*) FROM o JOIN lu r ON r.i = o.i WHERE r.w = q.w) AS n FROM q",
            "SELECT q.id, (SELECT SUM(r.v) FROM o LEFT JOIN ln r ON r.i = o.i AND r.w = q.w) AS n FROM q",
            "SELECT q.id FROM q WHERE EXISTS (SELECT 1 FROM o JOIN lu r ON r.i = o.i WHERE r.w = q.w AND o.w > 1)",
        })
        {
            await AssertRowsOfAllJoins(db, sql);
        }

        SqlFuzzRows counts = await db.Query("SELECT q.id, (SELECT COUNT(*) FROM o JOIN lu r ON r.i = o.i WHERE r.w = q.w) AS n FROM q ORDER BY q.id");

        // The outer table o has i = 10 in five rows, and 11, 12 and 30 in one row each.
        Assert.That(counts.Rows.Select(r => r[1].LongValue), Is.EqualTo(new[] { 12L, 6L, 1L, 0L, 0L, 12L }));
    }

    /// <summary>UPDATE … FROM and DELETE … USING join through the same probe, and change the rows it finds only.</summary>
    [Test]
    public async Task UpdateFromAndDeleteUsing_ChangeTheRowsTheProbeFinds()
    {
        SqlFuzzReplay db = await SetupAsync(CostBasedOrder);
        db.Executor.Statistics.ForceIndexNestedLoopForTesting = true;

        await db.Ddl("CREATE TABLE pick (id int64 PRIMARY KEY, item int64)");
        await Insert(db, "pick (id, item)", "(1, 10)", "(2, 12)", "(3, NULL)", "(4, 77)");

        Assert.That(await db.Write("UPDATE lu SET v = 100 FROM pick WHERE lu.w = 2 AND lu.i = pick.item"), Is.EqualTo((2, (string?)null)));
        Assert.That(await db.Rows("SELECT lu.id FROM lu WHERE lu.v = 100"), Is.EqualTo(new[] { "3:i:4", "3:i:5" }));

        Assert.That(await db.Write("DELETE FROM lu USING pick WHERE lu.w = 1 AND lu.i = pick.item"), Is.EqualTo((3, (string?)null)));
        Assert.That(await db.Rows("SELECT lu.id FROM lu WHERE lu.w = 1"), Is.EqualTo(new[] { "3:i:3" }));
    }

    /// <summary>
    /// A probe key with a NULL in one part is not read from the store. <c>ln</c> holds the entry
    /// <c>(1, NULL)</c>, which the key of outer row 7 equals in the index and not in SQL.
    /// </summary>
    [Test]
    public async Task KeyWithANullPart_ReadsNoEntry()
    {
        SqlFuzzReplay db = await SetupAsync();
        db.Executor.Statistics.ForceIndexNestedLoopForTesting = true;

        const string sql = "SELECT o.id AS left_id, r.id AS right_id FROM o LEFT JOIN ln r ON r.w = o.w AND r.i = o.i WHERE ";
        Assert.That(await ProbeCounter(db, sql + "o.id IN (6, 7, 8)", "kv_scan_entries"), Is.EqualTo(0));
        Assert.That(await ProbeCounter(db, sql + "o.id IN (4, 7)", "kv_scan_entries"), Is.EqualTo(1), "outer row 4 reads the entry (2, 10)");
        Assert.That((await db.Query(sql + "o.id IN (6, 7, 8)")).Rows.Select(r => r[1].Type), Is.All.EqualTo(ColumnType.Null));
    }
}
