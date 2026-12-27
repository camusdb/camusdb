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
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// How EXPLAIN treats an uncorrelated <c>IN (SELECT …)</c> that no semi join takes. A statement runs it before
/// it plans. A plain EXPLAIN checks it and does not run it, and EXPLAIN (ANALYZE) shows its rows and its time.
///
/// <para>A subquery that divides by zero shows whether it ran: the statement fails, and a plain EXPLAIN of
/// it does not. <c>big</c> has 400 rows with <c>k = id</c> and an index on <c>k</c>; <c>small</c> has 5 rows
/// with <c>v = 0..4</c>.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestExplainInSubquery : BaseTest
{
    private const string FailingSubquery = "(SELECT 10 / v FROM small)";

    /// <summary>Returns the values 1 to 5. The arithmetic keeps it from a semi join.</summary>
    private const string FiveKeys = "(SELECT v + 1 FROM small)";

    private async Task<SqlFuzzReplay> SetupAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE big (id int64 PRIMARY KEY, k int64 NOT NULL, name string NOT NULL)");
        await db.Ddl("CREATE INDEX big_k ON big (k)");
        await db.Write("INSERT INTO big (id, k, name) VALUES " + string.Join(", ", Enumerable.Range(1, 400).Select(i => $"({i}, {i}, 'n{i}')")));
        await db.Ddl("CREATE TABLE small (id int64 PRIMARY KEY, v int64)");
        await db.Write("INSERT INTO small (id, v) VALUES (1, 0), (2, 1), (3, 2), (4, 3), (5, 4)");
        await db.Analyze("big");
        await db.Analyze("small");

        return db;
    }

    private static async Task<List<string>> PlanOf(SqlFuzzReplay db, string sql)
    {
        SqlFuzzRows rows = await db.Query(sql);
        int node = rows.Columns.ToList().IndexOf("node");
        int detail = rows.Columns.ToList().IndexOf("detail");
        return rows.Rows.Select(r => r[node].StrValue + ": " + r[detail].StrValue).ToList();
    }

    [TestCase("SELECT id FROM big WHERE k IN " + FailingSubquery)]
    [TestCase("SELECT id FROM big WHERE k NOT IN " + FailingSubquery)]
    [TestCase("SELECT id FROM big WHERE k = ANY " + FailingSubquery)]
    [TestCase("SELECT id, k IN " + FailingSubquery + " FROM big")]
    [TestCase("SELECT k, COUNT(*) FROM big GROUP BY k HAVING k IN " + FailingSubquery)]
    [TestCase("SELECT b.id FROM big b JOIN small s ON s.id = b.id WHERE b.k IN " + FailingSubquery)]
    [TestCase("SELECT b.id FROM big b JOIN small s ON s.id = b.id AND b.k IN " + FailingSubquery)]
    [TestCase("SELECT d.id FROM (SELECT id FROM big WHERE k IN " + FailingSubquery + ") d")]
    [TestCase("SELECT id FROM big WHERE k IN (SELECT v + 1 FROM small WHERE v IN " + FailingSubquery + ")")]
    [TestCase("SELECT id FROM big WHERE k IN " + FailingSubquery + " UNION ALL SELECT id FROM small")]
    public async Task PlainExplain_DoesNotRunTheSubquery(string sql)
    {
        SqlFuzzReplay db = await SetupAsync();

        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query(sql), "the statement runs the subquery");
        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("EXPLAIN (ANALYZE) " + sql), "EXPLAIN (ANALYZE) runs it too");

        Assert.That(await PlanOf(db, "EXPLAIN " + sql), Is.Not.Empty);
    }

    /// <summary>
    /// The shape id of EXPLAIN (ANALYZE) is the id of the statement, so what EXPLAIN keeps about a subquery that
    /// ran is no part of it. A list that EXPLAIN did not read is not the empty list, and has another id.
    /// </summary>
    [Test]
    public void TheShapeId_DoesNotDependOnTheFactsOfTheRun()
    {
        NodeAst select = SQLParserProcessor.Parse("SELECT id FROM big WHERE k IN (1, 2)");
        NodeAst membership = select.extendedOne!;
        Assert.That(membership.nodeType, Is.EqualTo(NodeType.ExprInMembership));

        string statement = Shape(membership);

        Assert.That(Shape(SubqueryListFacts.Attach(membership, new SubqueryListFacts(2, 1.5, null))), Is.EqualTo(statement));
        Assert.That(Shape(SubqueryListFacts.Attach(membership, new SubqueryListFacts(2, null, null))), Is.Not.EqualTo(statement));

        string Shape(NodeAst where)
        {
            select.extendedOne = where;
            return QueryShapeComputer.Compute(new SelectQueryCreator().CreateSelectQuery(select));
        }
    }

    [Test]
    public async Task PlainExplain_ShowsTheListScanWithTheEstimatedNumberOfValues()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = "SELECT name FROM big WHERE k IN " + FiveKeys;

        Assert.That(await PlanOf(db, "EXPLAIN " + sql), Has.Some.EqualTo("index-in-list: index=big_k, values=~5, subquery=not-run"));

        List<string> analyzed = await PlanOf(db, "EXPLAIN (ANALYZE) " + sql);
        Assert.That(analyzed, Has.Some.Match(@"^index-in-list: index=big_k, values=5, subquery-rows=5, subquery-ms=[0-9.]+$"), string.Join("\n", analyzed));
    }

    [Test]
    public async Task PlainExplain_ShowsAListScanOfAJoinInput()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = "SELECT b.name FROM big b JOIN small s ON s.id = b.id WHERE b.k IN " + FiveKeys;

        Assert.That(string.Join("\n", await PlanOf(db, "EXPLAIN " + sql)), Does.Contain("values=~5, subquery=not-run").Or.Contain("IN (SELECT ...)"));
        Assert.That(string.Join("\n", await PlanOf(db, "EXPLAIN (ANALYZE) " + sql)), Does.Contain("subquery-rows=5, subquery-ms="));
    }

    [Test]
    public async Task AListInAFilter_ShowsTheSubquery()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = "SELECT name FROM big WHERE k NOT IN " + FiveKeys;

        Assert.That(await PlanOf(db, "EXPLAIN " + sql), Has.Some.EqualTo("filter: k NOT IN (SELECT ...)"));

        List<string> analyzed = await PlanOf(db, "EXPLAIN (ANALYZE) " + sql);
        Assert.That(analyzed, Has.Some.Match(@"^filter: k NOT IN \(\.\.\.\), subquery-rows=5, subquery-ms=[0-9.]+$"), string.Join("\n", analyzed));
    }

    [Test]
    public async Task PlainExplain_PricesTheListLikeTheStatement()
    {
        SqlFuzzReplay db = await SetupAsync();

        // 400 estimated values of 400 keys: the statement reads the table, and so does the plan shown.
        string sql = "SELECT name FROM big WHERE k IN (SELECT id + 0 FROM big)";
        Assert.That(await PlanOf(db, "EXPLAIN " + sql), Has.Some.StartsWith("table-scan: "));
        Assert.That(await PlanOf(db, "EXPLAIN (ANALYZE) " + sql), Has.Some.StartsWith("table-scan: "));

        // A string list cannot seek an integer column, and the types are checked without a run.
        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("EXPLAIN SELECT name FROM big WHERE k IN (SELECT name || 'x' FROM big)"));
        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("EXPLAIN SELECT name FROM big WHERE k IN (SELECT missing + 1 FROM small)"));
        Assert.ThrowsAsync<CamusDBException>(async () => await db.Query("EXPLAIN SELECT name FROM big WHERE k IN (SELECT v + 1, id FROM small)"));
    }

    [Test]
    public async Task TheStatementAfterAnExplain_RunsTheSubquery()
    {
        SqlFuzzReplay db = await SetupAsync();
        string sql = "SELECT id FROM big WHERE k IN " + FiveKeys + " ORDER BY id";

        await PlanOf(db, "EXPLAIN " + sql);
        SqlFuzzRows rows = await db.Query(sql);

        Assert.That(rows.Rows.Select(r => r[0].LongValue), Is.EqualTo(new long[] { 1, 2, 3, 4, 5 }));
    }
}
