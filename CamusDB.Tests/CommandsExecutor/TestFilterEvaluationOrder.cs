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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The order in which the conjuncts of a WHERE run. A correlated subquery that stays on the per-row path
/// runs only for the rows that the cheap conjuncts and the semi joins keep, and a conjunct that can raise
/// an error does not pass the conjunct written before it.
///
/// <para>The runs of a subquery body come from <see cref="CorrelatedRunProbe"/>, a test-only counter. Each
/// outer value is different, so no result is reused and the count is the number of rows that reached the
/// subquery.</para>
///
/// <para>The data: <c>t</c> has 40 rows with <c>a = id</c>, <c>b = id % 10</c>, <c>c = id % 4</c>,
/// <c>tag = 'even'</c> or <c>'odd'</c>, and <c>txt</c>, a date for <c>id &lt;= 20</c> and other text above.
/// <c>s</c> has one row for each <c>t</c> row (<c>k = id</c>, <c>v = id % 5</c>). <c>p</c> has the 40 keys;
/// 5 of them have a name that starts with 'forest'.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestFilterEvaluationOrder : BaseTest
{
    /// <summary>A correlated EXISTS that no rewrite lifts to a semi join: its GROUP BY needs the whole pipeline.</summary>
    private const string PerRowExists = "EXISTS (SELECT s.k FROM s WHERE s.k = t.a GROUP BY s.k HAVING COUNT(*) > 0)";

    /// <summary>A correlated scalar subquery comparison, true for the rows with <c>id % 5 &lt; 3</c>.</summary>
    private const string ScalarComparison = "3 > (SELECT SUM(s.v) FROM s WHERE s.k = t.a)";

    /// <summary>An uncorrelated IN that runs as a semi join, true for the keys 8, 16, 24, 32 and 40.</summary>
    private const string ForestKeys = "t.a IN (SELECT p.k FROM p WHERE p.name LIKE 'forest%')";

    private async Task<SqlFuzzReplay> SetupAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE t (id int64 PRIMARY KEY, a int64 NOT NULL, b int64, c int64, tag string, txt string, d date)");
        await db.Write("INSERT INTO t (id, a, b, c, tag, txt, d) VALUES " + string.Join(", ", Enumerable.Range(1, 40).Select(i =>
            $"({i}, {i}, {i % 10}, {i % 4}, '{(i % 2 == 0 ? "even" : "odd")}', '{(i <= 20 ? "2024-01-02" : "no date")}', DATE '2024-01-01')")));

        await db.Ddl("CREATE TABLE s (id int64 PRIMARY KEY, k int64 NOT NULL, v int64)");
        await db.Write("INSERT INTO s (id, k, v) VALUES " + string.Join(", ", Enumerable.Range(1, 40).Select(i => $"({i}, {i}, {i % 5})")));

        await db.Ddl("CREATE TABLE p (id int64 PRIMARY KEY, k int64 NOT NULL, name string NOT NULL)");
        await db.Write("INSERT INTO p (id, k, name) VALUES " + string.Join(", ", Enumerable.Range(1, 40).Select(i =>
            $"({i}, {i}, '{(i % 8 == 0 ? "forest" : "plain")} {i}')")));

        return db;
    }

    /// <summary>The ids that <paramref name="sql"/> returns in ascending order, and how many times a subquery body ran.</summary>
    private static async Task<(string Ids, int Runs)> Counted(SqlFuzzReplay db, string sql)
    {
        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe probe))
        {
            SqlFuzzRows rows = await db.Query(sql);
            string ids = string.Join(",", rows.Rows.Select(r => r[0].LongValue).Order());
            Assert.That(probe.Hits, Is.EqualTo(0), "each outer value is different");
            return (ids, probe.Runs);
        }
    }

    private static async Task<List<string>> PlanOf(SqlFuzzReplay db, string sql, bool analyze = false)
    {
        SqlFuzzRows rows = await db.Query((analyze ? "EXPLAIN (ANALYZE) " : "EXPLAIN ") + sql);
        return rows.Rows.Select(r => r[1].StrValue + ": " + r[2].StrValue).ToList();
    }

    private static string Ids(Func<int, bool> keep) => string.Join(",", Enumerable.Range(1, 40).Where(keep));

    // ── A correlated subquery beside row-only predicates ─────────────────────

    [TestCase(PerRowExists + " AND t.b = 3")]
    [TestCase("t.b = 3 AND " + PerRowExists)]
    [TestCase(PerRowExists + " AND t.b >= 3 AND t.b < 4")]
    [TestCase(PerRowExists + " AND t.b BETWEEN 3 AND 3")]
    [TestCase(PerRowExists + " AND t.b IN (3, 30)")]
    [TestCase(PerRowExists + " AND NOT (t.b <> 3)")]
    [TestCase(PerRowExists + " AND (t.b = 3 OR (t.b = 3 AND t.tag LIKE 'odd%'))")]
    public async Task Exists_RunsOnlyForTheRowsOfTheConstantPredicate(string where)
    {
        SqlFuzzReplay db = await SetupAsync();

        (string ids, int runs) = await Counted(db, "SELECT id FROM t WHERE " + where);

        Assert.That(ids, Is.EqualTo("3,13,23,33"));
        Assert.That(runs, Is.EqualTo(4), "one run for each row with b = 3, not one for each of the 40 rows");
    }

    [Test]
    public async Task Exists_RunsAfterANullTestAndAColumnComparison()
    {
        SqlFuzzReplay db = await SetupAsync();
        await db.Write("UPDATE t SET b = NULL WHERE id IN (5, 6)");

        (string nullIds, int nullRuns) = await Counted(db, $"SELECT id FROM t WHERE {PerRowExists} AND t.b IS NULL");
        Assert.That(nullIds, Is.EqualTo("5,6"));
        Assert.That(nullRuns, Is.EqualTo(2));

        (string equalIds, int equalRuns) = await Counted(db, $"SELECT id FROM t WHERE {PerRowExists} AND t.b = t.id");
        Assert.That(equalIds, Is.EqualTo("1,2,3,4,7,8,9"));
        Assert.That(equalRuns, Is.EqualTo(7));
    }

    [Test]
    public async Task ScalarSubquery_RunsOnlyForTheRowsOfTheSemiJoin()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = $"SELECT id FROM t WHERE {ScalarComparison} AND {ForestKeys}";

        (string ids, int runs) = await Counted(db, sql);

        Assert.That(ids, Is.EqualTo(Ids(i => i % 8 == 0 && i % 5 < 3)));
        Assert.That(runs, Is.EqualTo(5), "one run for each of the 5 keys the semi join keeps");

        List<string> plan = await PlanOf(db, sql);
        int subquery = plan.FindIndex(l => l.StartsWith("subquery-filter: ", StringComparison.Ordinal));
        int semiJoin = plan.FindIndex(l => l.Contains("semi-join: ", StringComparison.Ordinal));
        Assert.That(subquery, Is.GreaterThanOrEqualTo(0), string.Join("\n", plan));
        Assert.That(semiJoin, Is.GreaterThan(subquery), string.Join("\n", plan));
    }

    [Test]
    public async Task ScalarSubquery_RunsAfterTheSemiJoinAndTheConstantPredicate()
    {
        SqlFuzzReplay db = await SetupAsync();

        (string ids, int runs) = await Counted(db, $"SELECT id FROM t WHERE {ScalarComparison} AND {ForestKeys} AND t.b <> 0");

        Assert.That(ids, Is.EqualTo("16,32"));
        Assert.That(runs, Is.EqualTo(4), "keys 8, 16, 24 and 32; key 40 has b = 0");
    }

    [Test]
    public async Task Join_SubqueryRunsAfterThePostJoinPredicateAndTheSemiJoin()
    {
        SqlFuzzReplay db = await SetupAsync();
        const string from = "FROM t JOIN s x ON x.k = t.a";

        // t.b = x.v + 2 stays after the join; it holds for b in 2..6 with v = b - 2.
        (string ids, int runs) = await Counted(db, $"SELECT t.id {from} WHERE {ScalarComparison} AND t.b > x.v AND {ForestKeys}");

        Assert.That(ids, Is.EqualTo(Ids(i => i % 8 == 0 && i % 10 > i % 5 && i % 5 < 3)));
        Assert.That(runs, Is.EqualTo(Enumerable.Range(1, 40).Count(i => i % 8 == 0 && i % 10 > i % 5)));
    }

    // ── The rest of the pipeline above the subquery filter ───────────────────

    [Test]
    public async Task LimitOrderGroupAndDistinct_ReadTheRowsTheSubqueryKeeps()
    {
        SqlFuzzReplay db = await SetupAsync();
        const string where = "WHERE " + ScalarComparison + " AND t.c = 1";

        // c = 1: ids 1, 5, 9, ..., 37; the subquery keeps the ids with id % 5 < 3.
        int[] kept = Enumerable.Range(1, 40).Where(i => i % 4 == 1 && i % 5 < 3).ToArray();

        (string ordered, _) = await Counted(db, $"SELECT id FROM t {where} ORDER BY id DESC LIMIT 2 OFFSET 1");
        Assert.That(ordered, Is.EqualTo(string.Join(",", kept.OrderDescending().Skip(1).Take(2).Order())));

        SqlFuzzRows limited = await db.Query($"SELECT id FROM t {where} LIMIT 3");
        Assert.That(limited.Rows, Has.Count.EqualTo(3));
        Assert.That(limited.Rows.Select(r => (int)r[0].LongValue), Is.SubsetOf(kept));

        SqlFuzzRows unfiltered = await db.Query($"SELECT id FROM t WHERE {ScalarComparison} LIMIT 24");
        Assert.That(unfiltered.Rows, Has.Count.EqualTo(24), "a LIMIT must not stop the scan before the subquery filter");

        Assert.That((await db.Scalar($"SELECT COUNT(*) FROM t {where}")).LongValue, Is.EqualTo(kept.Length));

        SqlFuzzRows groups = await db.Query($"SELECT b, COUNT(*) FROM t {where} GROUP BY b ORDER BY b");
        Assert.That(groups.Rows.Select(r => (r[0].LongValue, r[1].LongValue)),
            Is.EqualTo(kept.GroupBy(i => (long)(i % 10)).OrderBy(g => g.Key).Select(g => (g.Key, (long)g.Count()))));

        SqlFuzzRows distinct = await db.Query($"SELECT DISTINCT b FROM t {where} ORDER BY b");
        Assert.That(distinct.Rows.Select(r => r[0].LongValue), Is.EqualTo(kept.Select(i => (long)(i % 10)).Distinct().Order()));
    }

    /// <summary>
    /// A WHERE keeps the rows that each of its conjuncts keeps alone, in every written order. The conjuncts
    /// give each mix of the scan filter, semi and anti joins, a value list, the subquery filter and a
    /// conjunct that can raise an error.
    /// </summary>
    [TestCase("FROM t")]
    [TestCase("FROM t JOIN p q ON q.k = t.a")]
    public async Task EachOrderOfTheConjuncts_KeepsTheRowsThatEachConjunctKeeps(string from)
    {
        SqlFuzzReplay db = await SetupAsync();

        string[] conjuncts =
        [
            "t.b >= 2",
            "t.c <> t.b",
            "t.a / 2 > 5",
            "t.a IN (SELECT p.k FROM p WHERE p.id > 12)",
            "t.a NOT IN (SELECT p.k FROM p WHERE p.id BETWEEN 20 AND 24)",
            "EXISTS (SELECT 1 FROM s WHERE s.k = t.a AND s.v < 4)",
            "t.b + 0 IN (SELECT s.v FROM s WHERE s.id < 40)",
            PerRowExists + " IS NOT NULL",
            ScalarComparison,
            "NOT EXISTS (SELECT s.k FROM s WHERE s.k = t.a AND s.v = 1 GROUP BY s.k HAVING COUNT(*) > 0)",
        ];

        List<HashSet<long>> alone = [];

        foreach (string conjunct in conjuncts)
            alone.Add([.. (await db.Query($"SELECT t.id {from} WHERE {conjunct}")).Rows.Select(r => r[0].LongValue)]);

        int overSemiJoin = 0;

        for (int i = 0; i < conjuncts.Length; i++)
        {
            for (int j = 0; j < conjuncts.Length; j++)
            {
                for (int k = 0; k < conjuncts.Length; k++)
                {
                    if (i == j || j == k || i == k)
                        continue;

                    string sql = $"SELECT t.id {from} WHERE {conjuncts[i]} AND {conjuncts[j]} AND {conjuncts[k]}";
                    SqlFuzzRows rows = await db.Query(sql);

                    Assert.That(
                        rows.Rows.Select(r => r[0].LongValue).Order(),
                        Is.EqualTo(alone[i].Intersect(alone[j]).Intersect(alone[k]).Order()),
                        sql);

                    if (i < j && j < k && from == "FROM t")
                    {
                        List<string> plan = await PlanOf(db, sql);
                        int filter = plan.FindIndex(l => l.StartsWith("subquery-filter: ", StringComparison.Ordinal));

                        if (filter >= 0 && plan.FindIndex(l => l.Contains("-join: ", StringComparison.Ordinal)) > filter)
                            overSemiJoin++;
                    }
                }
            }
        }

        if (from == "FROM t")
            Assert.That(overSemiJoin, Is.GreaterThan(20), "The mixes must give plans with the subquery filter above a semi or anti join");
    }

    [Test]
    public async Task UpdateAndDelete_RunTheSubqueryOnlyForTheRowsOfTheConstantPredicate()
    {
        SqlFuzzReplay db = await SetupAsync();

        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe updateProbe))
        {
            Assert.That(await db.Write($"UPDATE t SET tag = 'hit' WHERE {ScalarComparison} AND b = 2"), Is.EqualTo((4, (string?)null)));
            Assert.That(updateProbe.Runs, Is.EqualTo(4));
        }

        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe deleteProbe))
        {
            Assert.That(await db.Write($"DELETE FROM t WHERE {ScalarComparison} AND b = 7"), Is.EqualTo((4, (string?)null)));
            Assert.That(deleteProbe.Runs, Is.EqualTo(4));
        }

        Assert.That((await Counted(db, "SELECT id FROM t WHERE tag = 'hit'")).Ids, Is.EqualTo("2,12,22,32"));
        Assert.That((await db.Scalar("SELECT COUNT(*) FROM t")).LongValue, Is.EqualTo(36));
    }

    /// <summary>
    /// The lock step reads each candidate row again and tests the whole WHERE, so each candidate runs the
    /// subquery twice. A row that the constant predicate drops is no candidate.
    /// </summary>
    [Test]
    public async Task ALockingRead_LocksTheRowsTheSubqueryKeeps()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = $"SELECT id FROM t WHERE {ScalarComparison} AND t.b = 2 ORDER BY id LIMIT 3 FOR UPDATE";

        using (CorrelatedRunProbe.Observe(out CorrelatedRunProbe probe))
        {
            SqlFuzzRows rows = await db.Query(sql, readWrite: true);
            Assert.That(rows.Rows.Select(r => r[0].LongValue), Is.EqualTo(new long[] { 2, 12, 22 }));
            Assert.That(probe.Runs, Is.LessThanOrEqualTo(8), "4 rows have b = 2");
        }

        SqlFuzzRows plan = await db.Query("EXPLAIN (ANALYZE) " + sql, readWrite: true);
        Assert.That(plan.Rows.Single(r => r[1].StrValue == "lock_rows")[2].StrValue, Does.Contain("locked=3").And.Contain("recheck-dropped=0"));
    }

    /// <summary>
    /// The scan fetches a value stored out of line only for the rows of the row filter. The subquery filter
    /// above the scan reads such a value, and the statement returns another one.
    /// </summary>
    [Test]
    public async Task ValuesStoredOutOfLine_AreCompleteForTheSubqueryAndTheResult()
    {
        SqlFuzzReplay db = await SetupAsync();
        Random random = new(7);
        string Text() => string.Create(6000, random, static (chars, source) =>
        {
            for (int i = 0; i < chars.Length; i++)
                chars[i] = (char)('a' + source.Next(26));
        });

        string[] names = Enumerable.Range(0, 8).Select(_ => Text()).ToArray();
        string[] bodies = Enumerable.Range(0, 8).Select(_ => Text()).ToArray();

        await db.Ddl("CREATE TABLE docs (id int64 PRIMARY KEY, kind int64, name string, body string)");
        await db.Ddl("CREATE TABLE marks (id int64 PRIMARY KEY, name string)");

        for (int i = 0; i < names.Length; i++)
        {
            await db.Write($"INSERT INTO docs (id, kind, name, body) VALUES ({i}, {i % 2}, '{names[i]}', '{bodies[i]}')");
            await db.Write($"INSERT INTO marks (id, name) VALUES ({i}, '{(i % 4 == 1 ? names[i] : "none")}')");
        }

        SqlFuzzRows rows = await db.Query(
            "SELECT docs.id, docs.body FROM docs WHERE (SELECT COUNT(*) FROM marks WHERE marks.name = docs.name) = 1 AND docs.kind = 1 ORDER BY docs.id");

        Assert.That(rows.Rows.Select(r => r[0].LongValue), Is.EqualTo(new long[] { 1, 5 }));
        Assert.That(rows.Rows.Select(r => r[1].StrValue), Is.EqualTo(new[] { bodies[1], bodies[5] }));
    }

    // ── A conjunct that can raise an error ───────────────────────────────────

    [TestCase("t.b <> 0 AND 10 / t.b > 3", "b in (1, 2)")]
    [TestCase("10 / t.b > 3 AND t.b <> 0", "b in (1, 2)")]
    [TestCase("t.b IN (1, 2, 5) AND 10 / t.b > 3", "b in (1, 2)")]
    [TestCase("t.b <> 0 AND 10 / t.b > 3 AND t.c = t.c", "b in (1, 2)")]
    public async Task ADivision_RunsAfterTheTestThatGuardsIt(string where, string expected)
    {
        SqlFuzzReplay db = await SetupAsync();

        Assert.That(await db.Rows("SELECT id FROM t WHERE " + where), Is.EqualTo(await db.Rows("SELECT id FROM t WHERE " + expected)));

        CamusDBException? unguarded = Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("SELECT id FROM t WHERE 10 / t.b > 3"));
        Assert.That(unguarded!.Message, Does.Contain("zero").IgnoreCase);
    }

    [Test]
    public async Task ATextThatIsParsedForEachRow_RunsAfterTheTestThatGuardsIt()
    {
        SqlFuzzReplay db = await SetupAsync();

        // txt holds a date only for id <= 20, and a comparison of a string with a date parses the string.
        Assert.That((await Counted(db, "SELECT id FROM t WHERE t.txt > t.d AND t.id <= 20")).Ids, Is.EqualTo(Ids(i => i <= 20)));
        Assert.That((await Counted(db, "SELECT id FROM t WHERE t.txt > DATE '2024-01-01' AND t.b >= 0 AND t.id < 21")).Ids, Is.EqualTo(Ids(i => i <= 20)));

        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("SELECT id FROM t WHERE t.txt > t.d"));
    }

    [Test]
    public async Task ADivisionWrittenAfterTheSubquery_StaysAfterIt()
    {
        SqlFuzzReplay db = await SetupAsync();

        // The subquery is false for each row with b = 0, so it guards the division.
        const string guard = "0 < (SELECT SUM(s.v) FROM s WHERE s.k = t.a)";
        (string ids, int runs) = await Counted(db, $"SELECT id FROM t WHERE {guard} AND 10 / t.b > 3");
        Assert.That(ids, Is.EqualTo(Ids(i => i % 10 is 1 or 2)));
        Assert.That(runs, Is.EqualTo(40), "the division does not pass the subquery, so the subquery runs for each row");

        // Written before the subquery, the guarded division runs before it.
        (string idsBefore, int runsBefore) = await Counted(db, $"SELECT id FROM t WHERE t.b <> 0 AND 10 / t.b > 3 AND {guard}");
        Assert.That(idsBefore, Is.EqualTo(ids));
        Assert.That(runsBefore, Is.EqualTo(8));
    }

    [Test]
    public async Task ASemiJoinWithAConditionThatCanFail_StaysAboveTheSubquery()
    {
        SqlFuzzReplay db = await SetupAsync();

        // The EXISTS becomes a semi join whose residual divides by t.b. The subquery is false for each row
        // with b = 0, so it guards the division and must run first.
        const string guard = "0 < (SELECT SUM(s.v) FROM s WHERE s.k = t.a)";
        const string exists = "EXISTS (SELECT 1 FROM p WHERE p.k = t.a AND p.k / t.b >= 1)";
        string sql = $"SELECT id FROM t WHERE {guard} AND {exists}";

        Assert.That(string.Join("\n", await PlanOf(db, sql)), Does.Contain("semi-join"));

        (string ids, int runs) = await Counted(db, sql);
        Assert.That(ids, Is.EqualTo(Ids(i => i % 5 != 0)));
        Assert.That(runs, Is.EqualTo(40));
    }

    // ── The order that EXPLAIN shows ─────────────────────────────────────────

    [Test]
    public async Task Explain_ShowsTheOrderOfTheConjuncts()
    {
        SqlFuzzReplay db = await SetupAsync();

        // Cheap conjuncts first, then the others as written.
        Assert.That(await PlanOf(db, "SELECT id FROM t WHERE length(t.tag) > 3 AND t.b / 2 = 1 AND t.b = t.c AND t.c = 2"),
            Has.Some.EqualTo("filter: t.c = 2 AND t.b = t.c AND length(t.tag) > 3 AND t.b / 2 = 1"));

        // A volatile call keeps its place: no conjunct passes it in either direction.
        Assert.That(await PlanOf(db, "SELECT id FROM t WHERE random() >= 0 AND t.c = 2"),
            Has.Some.EqualTo("filter: random(*) >= 0 AND t.c = 2"));
        Assert.That(await PlanOf(db, "SELECT id FROM t WHERE t.c = 2 AND random() >= 0"),
            Has.Some.EqualTo("filter: t.c = 2 AND random(*) >= 0"));
    }

    [Test]
    public async Task ExplainAnalyze_CountsTheRowsOfEachFilter()
    {
        SqlFuzzReplay db = await SetupAsync();

        SqlFuzzRows rows = await db.Query($"EXPLAIN (ANALYZE) SELECT id FROM t WHERE {ScalarComparison} AND t.b = 2 AND {ForestKeys}");
        int node = rows.Columns.ToList().IndexOf("node");
        int actual = rows.Columns.ToList().IndexOf("actual_rows");
        int time = rows.Columns.ToList().IndexOf("actual_time_ms");

        IReadOnlyList<ColumnValue> Line(Func<string, bool> name) => rows.Rows.Single(r => name(r[node].StrValue!));

        // b = 2: ids 2, 12, 22, 32. The semi join keeps 32. The subquery keeps 32 (v = 2).
        Assert.That(Line(n => n == "filter")[actual].LongValue, Is.EqualTo(4));
        Assert.That(Line(n => n.EndsWith("semi-join", StringComparison.Ordinal))[actual].LongValue, Is.EqualTo(1));
        Assert.That(Line(n => n == "subquery-filter")[actual].LongValue, Is.EqualTo(1));
        Assert.That(Line(n => n == "subquery-filter")[time].Type, Is.EqualTo(CamusDB.Core.Catalogs.Models.ColumnType.Float64));
    }
}
