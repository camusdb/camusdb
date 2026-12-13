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

using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Tests.SqlFuzz;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The subquery shapes of TPC-H Q4, Q21 and Q22 on small data, and inner aliases that shadow an outer
/// alias. Each query runs as semi and anti joins, and its rows must equal the same query with each
/// predicate under a CASE, which no rewrite lifts.
///
/// <para>The data: 6 orders (2 of them status 'F'), 12 line items over 4 suppliers, 6 customers of whom 2
/// have no order. Order 1 has two suppliers, one of them late; order 2 has two suppliers, both late; order 3
/// has one late supplier; order 4 has two suppliers, none late.</para>
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSemiJoinTpchShapes : BaseTest
{
    private async Task<SqlFuzzReplay> SetupAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(
            Options with { AutoAnalyzeEnabled = false, QueryResultCacheEnabled = false });
        SqlFuzzReplay db = new(executor, database, dbname);

        await db.Ddl("CREATE TABLE nation (n_nationkey int64 PRIMARY KEY, n_name string NOT NULL)");
        await db.Write("INSERT INTO nation (n_nationkey, n_name) VALUES (1, 'SAUDI ARABIA'), (2, 'PERU')");

        await db.Ddl("CREATE TABLE supplier (s_suppkey int64 PRIMARY KEY, s_name string NOT NULL, s_nationkey int64 NOT NULL)");
        await db.Write("INSERT INTO supplier (s_suppkey, s_name, s_nationkey) VALUES (1, 'S1', 1), (2, 'S2', 1), (3, 'S3', 2), (4, 'S4', 1)");

        await db.Ddl("CREATE TABLE customer (c_custkey int64 PRIMARY KEY, c_cc string NOT NULL, c_acctbal int64 NOT NULL)");
        await db.Write("INSERT INTO customer (c_custkey, c_cc, c_acctbal) VALUES " +
                       "(1, '13', 500), (2, '31', 900), (3, '13', 950), (4, '23', 100), (5, '31', 800), (6, '13', -5)");

        await db.Ddl("CREATE TABLE orders (o_orderkey int64 PRIMARY KEY, o_custkey int64 NOT NULL, o_orderstatus string NOT NULL, " +
                     "o_orderdate int64 NOT NULL, o_orderpriority string NOT NULL)");
        await db.Write("INSERT INTO orders (o_orderkey, o_custkey, o_orderstatus, o_orderdate, o_orderpriority) VALUES " +
                       "(1, 1, 'F', 110, '1-URGENT'), (2, 2, 'F', 120, '2-HIGH'), (3, 1, 'O', 130, '1-URGENT'), " +
                       "(4, 4, 'O', 140, '2-HIGH'), (5, 4, 'O', 300, '1-URGENT'), (6, 6, 'O', 150, '3-MEDIUM')");

        await db.Ddl("CREATE TABLE lineitem (l_id int64 PRIMARY KEY, l_orderkey int64 NOT NULL, l_suppkey int64 NOT NULL, " +
                     "l_commitdate int64 NOT NULL, l_receiptdate int64 NOT NULL)");
        await db.Write("INSERT INTO lineitem (l_id, l_orderkey, l_suppkey, l_commitdate, l_receiptdate) VALUES " +
                       "(1, 1, 1, 10, 20), (2, 1, 2, 10, 5), (3, 1, 2, 10, 9), " +
                       "(4, 2, 1, 10, 20), (5, 2, 3, 10, 30), " +
                       "(6, 3, 4, 10, 20), " +
                       "(7, 4, 1, 10, 5), (8, 4, 2, 10, 9), " +
                       "(9, 5, 4, 10, 9), (10, 6, 3, 10, 11), (11, 6, 3, 10, 12), (12, 6, 1, 10, 3)");

        return db;
    }

    private static async Task<string> PlanOf(SqlFuzzReplay db, string sql)
    {
        SqlFuzzRows rows = await db.Query("EXPLAIN " + sql);
        return string.Join("\n", rows.Rows.Select(r => string.Join(" ", r.Select(v => v.StrValue ?? ""))));
    }

    /// <summary>The rows of <paramref name="optimized"/> equal those of <paramref name="reference"/>, and the plan holds each node.</summary>
    private static async Task AssertSameRows(SqlFuzzReplay db, string optimized, string reference, List<string> expected, params string[] nodes)
    {
        string plan = await PlanOf(db, optimized);

        foreach (string node in nodes)
            Assert.That(plan, Does.Contain(node), optimized);

        List<string> rows = await db.Rows(optimized);
        Assert.That(rows, Is.EqualTo(await db.Rows(reference)), optimized);
        Assert.That(rows, Is.EqualTo(expected), optimized);
    }

    [Test]
    public async Task Q4_OrdersWithALateLine()
    {
        SqlFuzzReplay db = await SetupAsync();

        const string exists = "EXISTS (SELECT * FROM lineitem WHERE l_orderkey = o_orderkey AND l_commitdate < l_receiptdate)";
        string optimized = "SELECT o_orderpriority, count(*) AS order_count FROM orders " +
                           $"WHERE o_orderdate >= 100 AND o_orderdate < 200 AND {exists} GROUP BY o_orderpriority";
        string reference = "SELECT o_orderpriority, count(*) AS order_count FROM orders " +
                           $"WHERE o_orderdate >= 100 AND o_orderdate < 200 AND (CASE WHEN {exists} THEN 1 ELSE 0 END) = 1 GROUP BY o_orderpriority";

        // Orders 1, 2, 3 and 6 have a late line; order 4 has none and order 5 is outside the dates.
        List<string> expected = await db.Rows("SELECT '1-URGENT' AS p, 2 AS c UNION ALL SELECT '2-HIGH', 1 UNION ALL SELECT '3-MEDIUM', 1");
        await AssertSameRows(db, optimized, reference, expected, "semi-join", "inner-filter=");
    }

    [Test]
    public async Task Q21_SuppliersWhoKeptOrdersWaiting()
    {
        SqlFuzzReplay db = await SetupAsync();

        const string exists = "EXISTS (SELECT * FROM lineitem l2 WHERE l2.l_orderkey = l1.l_orderkey AND l2.l_suppkey <> l1.l_suppkey)";
        const string notExists = "NOT EXISTS (SELECT * FROM lineitem l3 WHERE l3.l_orderkey = l1.l_orderkey " +
                                 "AND l3.l_suppkey <> l1.l_suppkey AND l3.l_receiptdate > l3.l_commitdate)";
        const string from = "supplier JOIN lineitem l1 ON s_suppkey = l1.l_suppkey JOIN orders ON o_orderkey = l1.l_orderkey " +
                            "JOIN nation ON s_nationkey = n_nationkey";
        const string where = "o_orderstatus = 'F' AND l1.l_receiptdate > l1.l_commitdate AND n_name = 'SAUDI ARABIA'";

        string optimized = $"SELECT s_name, count(*) AS numwait FROM {from} WHERE {where} AND {exists} AND {notExists} GROUP BY s_name";
        string reference = $"SELECT s_name, count(*) AS numwait FROM {from} WHERE {where} " +
                           $"AND (CASE WHEN {exists} THEN 1 ELSE 0 END) = 1 AND (CASE WHEN {notExists} THEN 1 ELSE 0 END) = 1 GROUP BY s_name";

        // Order 1: S1 is the only late supplier and S2 also supplied it, so S1 kept it waiting. Order 2:
        // S1 and S3 were both late, so neither counts.
        List<string> expected = await db.Rows("SELECT 'S1' AS s, 1 AS c");
        await AssertSameRows(db, optimized, reference, expected, "hash-semi-join", "hash-anti-join", "residual=");
    }

    [Test]
    public async Task Q22_CustomersWithNoOrder()
    {
        SqlFuzzReplay db = await SetupAsync();

        const string notExists = "NOT EXISTS (SELECT * FROM orders WHERE o_custkey = c_custkey)";
        const string body = "SELECT c_cc AS cntrycode, c_acctbal FROM customer " +
                            "WHERE c_cc IN ('13', '31', '23') AND c_acctbal > (SELECT avg(c_acctbal) FROM customer WHERE c_acctbal > 0)";

        string optimized = $"SELECT cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal FROM ({body} AND {notExists}) AS custsale GROUP BY cntrycode";
        string reference = $"SELECT cntrycode, count(*) AS numcust, sum(c_acctbal) AS totacctbal FROM ({body} AND (CASE WHEN {notExists} THEN 1 ELSE 0 END) = 1) AS custsale GROUP BY cntrycode";

        // The average of the positive balances is 650. Customers 3 and 5 are above it and have no order.
        List<string> expected = await db.Rows("SELECT '13' AS c, 1 AS n, 950 AS t UNION ALL SELECT '31', 1, 800");
        List<string> rows = await db.Rows(optimized);

        Assert.That(rows, Is.EqualTo(await db.Rows(reference)), optimized);
        Assert.That(rows, Is.EqualTo(expected), optimized);
    }

    [Test]
    public async Task InnerAliasShadowsTheOuterAlias_InSubquery()
    {
        SqlFuzzReplay db = await SetupAsync();

        // Inside the subquery, o names lineitem; outside, it names orders.
        const string predicate = "o.o_orderkey IN (SELECT o.l_orderkey FROM lineitem AS o WHERE o.l_suppkey = 3)";
        string optimized = $"SELECT o.o_orderkey FROM orders AS o WHERE {predicate}";
        string reference = $"SELECT o.o_orderkey, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM orders AS o";

        Assert.That(await PlanOf(db, optimized), Does.Contain("semi-join"));
        await db.AssertNoRecRows(optimized, reference);
        Assert.That(await db.Rows(optimized), Is.EqualTo(await db.Rows("SELECT 2 AS k UNION ALL SELECT 6")));
    }

    [Test]
    public async Task InnerAliasShadowsTheOuterAlias_NotExists()
    {
        SqlFuzzReplay db = await SetupAsync();

        // Inside the body, o names lineitem, so the outer order is reached by its bare column o_orderkey.
        const string predicate = "NOT EXISTS (SELECT 1 FROM lineitem AS o WHERE o.l_orderkey = o_orderkey AND o.l_suppkey = 1)";
        string optimized = $"SELECT o.o_orderkey FROM orders AS o WHERE {predicate}";
        string reference = $"SELECT o.o_orderkey, (CASE WHEN ({predicate}) THEN 1 ELSE 0 END) AS norec_flag FROM orders AS o";

        Assert.That(await PlanOf(db, optimized), Does.Contain("anti-join"));
        await db.AssertNoRecRows(optimized, reference);
        Assert.That(await db.Rows(optimized), Is.EqualTo(await db.Rows("SELECT 3 AS k UNION ALL SELECT 5")));
    }
}
