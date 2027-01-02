/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using NUnit.Framework;
using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.Cache;

/// <summary>
/// Two statements that can return different rows never share a cache entry, also when they use one cache
/// name and have one shape. A statement whose rows change with no write to the tables it names (a clock, a
/// random value, a read of the past) stores no entry and reads none.
/// </summary>
[TestFixture]
[NonParallelizable]
public sealed class TestQueryResultCacheStatementIdentity : ResultCacheStatementTest
{
    [TestCase("SELECT id FROM orders {cache=c} WHERE id = 'a'", "SELECT id FROM orders {cache=c} WHERE id = 'b'", TestName = "TwoLiteralsInTheWhere")]
    [TestCase("SELECT id FROM orders {cache=c} ORDER BY id LIMIT 1", "SELECT id FROM orders {cache=c} ORDER BY id LIMIT 2", TestName = "TwoLimits")]
    [TestCase("SELECT id FROM orders {cache=c} ORDER BY id LIMIT 1 OFFSET 0", "SELECT id FROM orders {cache=c} ORDER BY id LIMIT 1 OFFSET 1", TestName = "TwoOffsets")]
    [TestCase("SELECT id, amount + 1 AS x FROM orders {cache=c}", "SELECT id, amount + 5 AS x FROM orders {cache=c}", TestName = "TwoLiteralsInTheSelectList")]
    [TestCase("SELECT id, '1' AS x FROM orders {cache=c}", "SELECT id, 1 AS x FROM orders {cache=c}", TestName = "AStringAndAnInteger")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN ('a', 'b')", "SELECT id FROM orders {cache=c} WHERE id IN ('a'', ''b', 'c')", TestName = "AValueWithTheListSeparator")]
    [TestCase("SELECT id, 'a|1:b' AS x FROM orders {cache=c}", "SELECT id, 'a|1:c' AS x FROM orders {cache=c}", TestName = "AValueWithTheKeySeparators")]
    [TestCase("SELECT id FROM orders {cache=c} ORDER BY id", "SELECT id FROM orders {cache=c} ORDER BY id DESC", TestName = "TwoSortDirections")]
    [TestCase("SELECT id AS x FROM orders {cache=c}", "SELECT id AS y FROM orders {cache=c}", TestName = "TwoAliases")]
    [TestCase("SELECT CAST(amount AS STRING) AS x FROM orders {cache=c}", "SELECT CAST(amount AS FLOAT64) AS x FROM orders {cache=c}", TestName = "TwoCastTypes")]
    [TestCase("SELECT ARRAY[1, 2] AS x FROM orders {cache=c}", "SELECT ARRAY[1, 3] AS x FROM orders {cache=c}", TestName = "TwoArrayLiterals")]
    [TestCase("SELECT CAST('{\"p\":1,\"q\":2}' AS JSONB) -> 'p' AS x FROM orders {cache=c}", "SELECT CAST('{\"p\":1,\"q\":2}' AS JSONB) -> 'q' AS x FROM orders {cache=c}", TestName = "TwoJsonPaths")]
    [TestCase("SELECT INTERVAL '1 day' AS x FROM orders {cache=c}", "SELECT INTERVAL '2 days' AS x FROM orders {cache=c}", TestName = "TwoIntervals")]
    [TestCase("SELECT amount > 1 AS big, COUNT(*) AS n FROM orders {cache=c} GROUP BY amount > 1", "SELECT amount > 2 AS big, COUNT(*) AS n FROM orders {cache=c} GROUP BY amount > 2", TestName = "TwoLiteralsInTheGroupBy")]
    [TestCase("SELECT id FROM orders {cache=c} GROUP BY id HAVING MAX(amount) > 1", "SELECT id FROM orders {cache=c} GROUP BY id HAVING MAX(amount) > 2", TestName = "TwoLiteralsInTheHaving")]
    [TestCase("SELECT id FROM orders {cache=c} ORDER BY ABS(amount - 1)", "SELECT id FROM orders {cache=c} ORDER BY ABS(amount - 3)", TestName = "TwoLiteralsInTheOrderBy")]
    [TestCase("SELECT amount > 0 AS x FROM orders {cache=c}", "SELECT DISTINCT amount > 0 AS x FROM orders {cache=c}", TestName = "Distinct")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE amount IS NULL", "SELECT id FROM orders {cache=c} WHERE amount IS NOT NULL", TestName = "IsNullAndIsNotNull")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds WHERE id = 'r1')", "SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds WHERE id = 'r2')", TestName = "TwoLiteralsInASemiJoin")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id AND o.amount < 5)", "SELECT id FROM orders o {cache=c} WHERE EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id AND o.amount < 2)", TestName = "TwoLiteralsInTheResidualOfASemiJoin")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds)", "SELECT id FROM orders {cache=c} WHERE id NOT IN (SELECT order_id FROM refunds)", TestName = "ASemiJoinAndAnAntiJoin")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id = (SELECT MAX(order_id) FROM refunds WHERE id = 'r1')", "SELECT id FROM orders {cache=c} WHERE id = (SELECT MAX(order_id) FROM refunds WHERE id = 'r2')", TestName = "TwoLiteralsInAScalarSubquery")]
    [TestCase("SELECT id FROM orders o {cache=c} WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id AND r.id = 'r1')", "SELECT id FROM orders o {cache=c} WHERE amount = 9 OR EXISTS (SELECT 1 FROM refunds r WHERE r.order_id = o.id AND r.id = 'r2')", TestName = "TwoLiteralsInASubqueryOfEachRow")]
    [TestCase("SELECT id, (SELECT COUNT(*) FROM refunds r WHERE r.order_id = o.id AND r.id = 'r1') AS n FROM orders o {cache=c}", "SELECT id, (SELECT COUNT(*) FROM refunds r WHERE r.order_id = o.id AND r.id = 'r2') AS n FROM orders o {cache=c}", TestName = "TwoLiteralsInASubqueryOfTheSelectList")]
    [TestCase("SELECT d.id FROM (SELECT id FROM orders {cache=c} WHERE amount > 1) d", "SELECT d.id FROM (SELECT id FROM orders {cache=c} WHERE amount > 2) d", TestName = "TwoLiteralsInADerivedTable")]
    [TestCase("WITH w AS (SELECT id FROM orders {cache=c} WHERE amount > 1) SELECT id FROM w", "WITH w AS (SELECT id FROM orders {cache=c} WHERE amount > 2) SELECT id FROM w", TestName = "TwoLiteralsInACte")]
    [TestCase("SELECT id FROM orders {cache=c} UNION ALL SELECT id FROM refunds WHERE id = 'r1'", "SELECT id FROM orders {cache=c} UNION ALL SELECT id FROM refunds WHERE id = 'r2'", TestName = "TwoLiteralsInABranchOfAUnion")]
    [TestCase("SELECT id FROM orders {cache=c} UNION ALL SELECT order_id FROM refunds", "SELECT id FROM orders {cache=c} UNION SELECT order_id FROM refunds", TestName = "UnionAllAndUnion")]
    [TestCase("SELECT id FROM orders {cache=c} INTERSECT SELECT order_id FROM refunds", "SELECT id FROM orders {cache=c} EXCEPT SELECT order_id FROM refunds", TestName = "IntersectAndExcept")]
    [TestCase("SELECT o.id, r.id AS r FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id", "SELECT o.id, r.id AS r FROM orders o {cache=c} LEFT JOIN refunds r ON r.order_id = o.id", TestName = "AnInnerJoinAndALeftJoin")]
    [TestCase("SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id AND o.amount > 1", "SELECT o.id FROM orders o {cache=c} JOIN refunds r ON r.order_id = o.id AND o.amount > 2", TestName = "TwoLiteralsInAJoinCondition")]
    [TestCase("SELECT o.id, l.n FROM orders o {cache=c}, LATERAL (SELECT o.amount + 1 AS n) AS l", "SELECT o.id, l.n FROM orders o {cache=c}, LATERAL (SELECT o.amount + 2 AS n) AS l", TestName = "TwoLiteralsInALateralTable")]
    [TestCase("SELECT o.id, v.n FROM orders o {cache=c} JOIN (VALUES ('a', 1)) AS v (k, n) ON v.k = o.id", "SELECT o.id, v.n FROM orders o {cache=c} JOIN (VALUES ('a', 2)) AS v (k, n) ON v.k = o.id", TestName = "TwoLiteralsInAValuesList")]
    [TestCase("SELECT o.id FROM orders o {cache=c} JOIN generate_series(1, 2) AS s ON s = o.amount", "SELECT o.id FROM orders o {cache=c} JOIN generate_series(1, 3) AS s ON s = o.amount", TestName = "TwoLiteralsInAFunctionInFrom")]
    [TestCase("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS n FROM orders {cache=c}", "SELECT id, ROW_NUMBER() OVER (ORDER BY id DESC) AS n FROM orders {cache=c}", TestName = "TwoSortDirectionsOfAWindow")]
    public async Task TwoStatements_DoNotShareAnEntry(string first, string second)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        Assert.That((await Select(dbname, database, executor, first)).Status, Is.EqualTo(QueryCacheStatus.Miss), "the first statement");

        string expected = await LiveRows(dbname, database, executor, second);
        Assert.That(expected, Is.Not.EqualTo(await LiveRows(dbname, database, executor, first)), "the pair must return different rows");

        Read read = await Select(dbname, database, executor, second);
        Assert.That(read.Rows, Is.EqualTo(expected), "the second statement must not be served the rows of the first");
        Assert.That(read.Status, Is.EqualTo(QueryCacheStatus.Miss));

        Assert.That(await Select(dbname, database, executor, second), Is.EqualTo(new Read(expected, QueryCacheStatus.Hit, null)), "the second statement again");
        Assert.That((await Select(dbname, database, executor, first)).Status, Is.EqualTo(QueryCacheStatus.Hit), "the first statement again");
    }

    [Test]
    public async Task OneStatementWithAParameter_HitsForAnEqualValueOnly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT id FROM orders {cache=c} WHERE id = @id";

        static Dictionary<string, ColumnValue> Id(string id) => new() { ["@id"] = new ColumnValue(Core.Catalogs.Models.ColumnType.String, id) };

        Assert.That(await Select(dbname, database, executor, sql, Id("a")), Is.EqualTo(new Read("id='a'", QueryCacheStatus.Miss, null)));
        Assert.That(await Select(dbname, database, executor, sql, Id("a")), Is.EqualTo(new Read("id='a'", QueryCacheStatus.Hit, null)));
        Assert.That(await Select(dbname, database, executor, sql, Id("b")), Is.EqualTo(new Read("id='b'", QueryCacheStatus.Miss, null)));
    }

    /// <summary>An array with no value that shows its type still has one, and the functions of arrays read it.</summary>
    [Test]
    public async Task TwoArraysOfDifferentTypes_DoNotShareAnEntry([Values] bool onlyNulls)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        IReadOnlyList<ColumnValue> elements = onlyNulls ? [ColumnValue.Null] : [];
        const string sql = "SELECT @x AS res FROM orders {cache=c, strict} WHERE id = 'a'";

        foreach (ColumnType type in (ColumnType[])[ColumnType.Integer64, ColumnType.String])
        {
            CacheMetadataHolder meta = new();
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
                new ExecuteSQLTicket(database.Transactions.BeginReadOnly(), dbname, sql, new() { ["@x"] = ColumnValue.FromArray(type, elements) }), meta);

            Assert.That((await cursor.SingleAsync()).Row["res"].ArrayElementType, Is.EqualTo(type));
            Assert.That(meta.Status, Is.EqualTo(QueryCacheStatus.Miss));
        }
    }

    [Test]
    public async Task ACallThatFailsForTheTypeOfAnArray_FailsBesideAnEntryOfAnotherType()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT array_contains(@x, 1) AS res FROM orders {cache=c, strict} WHERE id = 'a'";

        static Dictionary<string, ColumnValue> NullsOf(ColumnType type) => new() { ["@x"] = ColumnValue.FromArray(type, [ColumnValue.Null]) };

        Assert.That((await Select(dbname, database, executor, sql, NullsOf(ColumnType.Integer64))).Rows, Is.EqualTo("res=NULL"));
        Assert.ThrowsAsync<CamusDBException>(() => LiveRows(dbname, database, executor, sql, NullsOf(ColumnType.String)));
        Assert.ThrowsAsync<CamusDBException>(() => Select(dbname, database, executor, sql, NullsOf(ColumnType.String)));
    }

    // The engine runs each of these subqueries once and puts its value in the plan. The read of the inner table is
    // a dependency of the entry.
    [TestCase("SELECT id FROM orders {cache=c} WHERE id IN (SELECT order_id FROM refunds GROUP BY order_id)", TestName = "AMaterializedList")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id = (SELECT MAX(order_id) FROM refunds)", TestName = "AScalarInTheWhere")]
    [TestCase("SELECT id FROM orders {cache=c, strict} WHERE id = (SELECT MAX(order_id) FROM refunds)", TestName = "AScalarInTheWhereOfAStrictRead")]
    [TestCase("SELECT id, (SELECT MAX(order_id) FROM refunds) AS m FROM orders {cache=c}", TestName = "AScalarInTheSelectList")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE EXISTS (SELECT 1 FROM refunds WHERE order_id = 'b')", TestName = "AnUncorrelatedExists")]
    [TestCase("SELECT id FROM orders {cache=c} GROUP BY id HAVING MAX(id) = (SELECT MAX(order_id) FROM refunds)", TestName = "AScalarInTheHaving")]
    public async Task AWriteToATableOfAnUncorrelatedSubquery_IsSeenByTheNextRead(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        string before = (await Select(dbname, database, executor, sql)).Rows;
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(before, QueryCacheStatus.Hit, null)), "the second read");

        await Write(dbname, database, executor, "UPDATE refunds SET order_id = 'c' WHERE id = 'r1'");

        string expected = await LiveRows(dbname, database, executor, sql);
        Assert.That(expected, Is.Not.EqualTo(before), "the write must change the answer");
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo(expected));
    }

    /// <summary>
    /// The type of a column can change the rows of a statement whose text and data stay the same: here it decides
    /// between an integer and a float division. The new table has another id, so the key differs.
    /// </summary>
    [Test]
    public async Task TheColumnTypeOfAnEmptySubquery_ChangesTheAnswer()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        const string sql = "SELECT id, COALESCE((SELECT x FROM limits), amount) / 4 AS q FROM orders {cache=c}";

        await Ddl(dbname, database, executor, "CREATE TABLE limits (id STRING NOT NULL PRIMARY KEY, x FLOAT64)");
        string asFloat = (await Select(dbname, database, executor, sql)).Rows;

        await Ddl(dbname, database, executor, "DROP TABLE limits");
        await Ddl(dbname, database, executor, "CREATE TABLE limits (id STRING NOT NULL PRIMARY KEY, x INT64)");

        string expected = await LiveRows(dbname, database, executor, sql);
        Assert.That(expected, Is.Not.EqualTo(asFloat), "the column type must change the answer");
        Assert.That((await Select(dbname, database, executor, sql)).Rows, Is.EqualTo(expected));
    }

    [TestCase("SELECT id, (SELECT gen_id() FROM refunds) AS g FROM orders {cache=c}", TestName = "InTheSelectList")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id <> (SELECT gen_id() FROM refunds)", TestName = "InTheWhere")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id NOT IN (SELECT g FROM marks)", TestName = "InsideAView")]
    [TestCase("SELECT id FROM orders {cache=c} GROUP BY id HAVING MAX(id) <> (SELECT gen_id() FROM refunds)", TestName = "InTheHaving")]
    public async Task AVolatileFunctionInASubquery_Bypasses(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        await Ddl(dbname, database, executor, "CREATE VIEW marks AS SELECT id, gen_id() AS g FROM refunds");

        for (int run = 0; run < 2; run++)
        {
            Read read = await Select(dbname, database, executor, sql);

            Assert.That(read.Status, Is.EqualTo(QueryCacheStatus.Bypass));
            Assert.That(read.Reason, Is.EqualTo("non-deterministic"));
        }

        Assert.That(Cache.EntryCount, Is.Zero);
    }

    [Test]
    public async Task AReadOfThePast_NeitherStoresNorReadsAnEntry([Values] bool pastFirst)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        await Task.Delay(50);
        long time = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds();
        await Task.Delay(50);
        await Write(dbname, database, executor, "UPDATE orders SET amount = 10 WHERE id = 'a'");

        string past = $"SELECT id, amount FROM orders {{cache=c}} AS OF SYSTEM TIME {time} WHERE id = 'a'";
        const string current = "SELECT id, amount FROM orders {cache=c} WHERE id = 'a'";
        Read expectedPast = new("amount=1/id='a'", QueryCacheStatus.Bypass, "as-of-system-time");

        if (pastFirst)
        {
            Assert.That(await Select(dbname, database, executor, past), Is.EqualTo(expectedPast));
            Assert.That(Cache.EntryCount, Is.Zero);
        }

        Assert.That(await Select(dbname, database, executor, current), Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Miss, null)));
        Assert.That(await Select(dbname, database, executor, past), Is.EqualTo(expectedPast));
        Assert.That(await Select(dbname, database, executor, current), Is.EqualTo(new Read("amount=10/id='a'", QueryCacheStatus.Hit, null)));
    }

    // One hint covers the statement at any place, and the entry holds the rows of the whole statement.
    [TestCase("SELECT id FROM (SELECT id FROM orders {cache=c} WHERE id = 'a') d", TestName = "OnADerivedTable")]
    [TestCase("SELECT id FROM orders {cache=c} WHERE id = 'a' UNION ALL SELECT id FROM orders WHERE id = 'b'", TestName = "OnAnOperandOfAUnion")]
    [TestCase("SELECT id FROM orders WHERE id = (SELECT MAX(order_id) FROM refunds {cache=c})", TestName = "OnAScalarSubquery")]
    [TestCase("SELECT id FROM orders WHERE id IN (SELECT order_id FROM refunds {cache=c} GROUP BY order_id)", TestName = "OnAnInSubquery")]
    [TestCase("SELECT id FROM orders o WHERE amount > 5 OR EXISTS (SELECT 1 FROM refunds r {cache=c} WHERE r.order_id = o.id)", TestName = "OnASubqueryOfEachRow")]
    [TestCase("WITH d AS (SELECT id FROM orders {cache=c} WHERE id = 'a') SELECT id FROM d", TestName = "OnACommonTableExpression")]
    [TestCase("SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS n FROM orders {cache=c}", TestName = "OnAWindowedQuery")]
    [TestCase("SELECT o.id, d.n FROM orders o CROSS JOIN LATERAL (SELECT COUNT(*) AS n FROM refunds {cache=c} WHERE order_id = o.id) d", TestName = "OnALateralTable")]
    public async Task AHintInsideTheStatement_CachesTheWholeStatement(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();
        string expected = await LiveRows(dbname, database, executor, sql);

        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(expected, QueryCacheStatus.Miss, null)));
        Assert.That(await Select(dbname, database, executor, sql), Is.EqualTo(new Read(expected, QueryCacheStatus.Hit, null)));
        Assert.That(Cache.EntryCount, Is.EqualTo(1), "no part of the statement has an entry of its own");
    }

    [Test]
    public async Task ALongList_IsHashedInFull()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateOrders();

        static string Sql(string last) =>
            "SELECT id FROM orders {cache=c} WHERE id IN (" + string.Join(", ", Enumerable.Range(0, 10_000).Select(i => $"'k{i}'")) + $", '{last}')";

        Assert.That(await Select(dbname, database, executor, Sql("a")), Is.EqualTo(new Read("id='a'", QueryCacheStatus.Miss, null)));
        Assert.That(await Select(dbname, database, executor, Sql("a")), Is.EqualTo(new Read("id='a'", QueryCacheStatus.Hit, null)));
        Assert.That(await Select(dbname, database, executor, Sql("b")), Is.EqualTo(new Read("id='b'", QueryCacheStatus.Miss, null)));
    }

    // A tree of 200,000 levels, on a stack that a recursive walk of it overflows. An overflow ends the test
    // process, so this test fails by ending the run.
    [Test]
    public void ADeepTree_IsHashedWithoutRecursion()
    {
        UInt128 first = 0, second = 0;

        Thread thread = new(() =>
        {
            first = HashOfList(200_000, "0");
            second = HashOfList(200_000, "1");
        }, maxStackSize: 256 * 1024);

        thread.Start();
        thread.Join();

        Assert.That(first, Is.Not.EqualTo(second), "the deepest value must change the hash");

        static UInt128 HashOfList(int length, string deepest)
        {
            NodeAst list = Leaf(deepest);

            for (int i = 0; i < length; i++)
                list = new NodeAst(NodeType.ExprList, list, Leaf("7"), null, null, null, null, null, null);

            return StatementValueHash.Compute(list);
        }

        static NodeAst Leaf(string text) => new(NodeType.Integer, null, null, null, null, null, null, null, text);
    }
}
