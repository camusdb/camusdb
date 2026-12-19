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

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A SELECT that aggregates without GROUP BY may also carry select-list items that read no column:
/// a literal, a parameter, or an expression over them. Such an item has one value for the single
/// group, so the query returns one row, also over an empty input. PostgreSQL and MySQL accept the
/// same form, and reports use it for a total row under UNION ALL. An item that reads a column is
/// refused, and the error names the column.
/// </summary>
public sealed class TestConstantNextToGlobalAggregate : SharedNodeBaseTest
{
    private static async Task Exec(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql, bool ddl)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        if (ddl)
            await executor.ExecuteDDLSQL(ticket);
        else
            await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> Query(
        DatabaseDescriptor database,
        CommandExecutor executor,
        string dbname,
        string sql,
        Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: parameters);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private async Task<(string, DatabaseDescriptor, CommandExecutor)> SetupAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Exec(database, executor, dbname, "CREATE TABLE players (id int64 primary key, region string(16), score int64)", ddl: true);
        await Exec(database, executor, dbname, "CREATE TABLE nobody (id int64 primary key, region string(16), score int64)", ddl: true);
        await Exec(database, executor, dbname,
            "INSERT INTO players (id, region, score) VALUES (1, 'north', 10), (2, 'north', 20), (3, 'south', 30), (4, 'west', NULL)",
            ddl: false);

        return (dbname, database, executor);
    }

    [Test]
    public async Task LiteralNextToCount_ReturnsOneRow()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> rows = await Query(database, executor, dbname, "SELECT 'all' AS region, COUNT(*) AS n FROM players");

        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(2, rows[0].Row.Count);
        Assert.AreEqual("all", rows[0].Row["region"].StrValue);
        Assert.AreEqual(4L, rows[0].Row["n"].LongValue);
    }

    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM nobody")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players WHERE id > 100")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players p JOIN nobody q ON p.id = q.id")]
    public async Task EmptyInput_StillReturnsOneRowWithTheConstant(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> rows = await Query(database, executor, dbname, sql);

        Assert.AreEqual(1, rows.Count, sql);
        Assert.AreEqual("all", rows[0].Row["region"].StrValue, sql);
        Assert.AreEqual(0L, rows[0].Row["n"].LongValue, sql);
    }

    [Test]
    public async Task ParameterNextToCount()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        // Two executions with different values: the second must not reuse the value of the first.
        foreach (string label in new[] { "all", "total" })
        {
            List<QueryResultRow> rows = await Query(database, executor, dbname,
                "SELECT @label AS region, COUNT(*) AS n FROM players",
                new() { { "@label", new ColumnValue(ColumnType.String, label) } });

            Assert.AreEqual(1, rows.Count);
            Assert.AreEqual(label, rows[0].Row["region"].StrValue);
            Assert.AreEqual(4L, rows[0].Row["n"].LongValue);
        }
    }

    [Test]
    public async Task ExpressionsOverConstants_BetweenSeveralAggregates()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> rows = await Query(database, executor, dbname,
            "SELECT COUNT(*) AS n, 1 + 1 AS two, SUM(score) AS total, upper('x') AS u, NULL AS z, " +
            "CASE WHEN 1 = 1 THEN 'y' ELSE 'n' END AS c, SUM(score) + 1 AS plus, CAST('5' AS int64) AS five FROM players");

        Assert.AreEqual(1, rows.Count);

        IReadOnlyDictionary<string, ColumnValue> row = rows[0].Row;
        Assert.AreEqual(4L, row["n"].LongValue);
        Assert.AreEqual(ColumnType.Integer64, row["two"].Type);
        Assert.AreEqual(2L, row["two"].LongValue);
        Assert.AreEqual(60L, row["total"].LongValue);
        Assert.AreEqual("X", row["u"].StrValue);
        Assert.AreEqual(ColumnType.Null, row["z"].Type);
        Assert.AreEqual("y", row["c"].StrValue);
        Assert.AreEqual(61L, row["plus"].LongValue);
        Assert.AreEqual(5L, row["five"].LongValue);
    }

    [Test]
    public async Task TotalRowUnderUnionAll()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> rows = await Query(database, executor, dbname,
            "SELECT region, COUNT(*) AS n FROM players GROUP BY region UNION ALL SELECT 'all', COUNT(*) FROM players");

        Dictionary<string, long> counts = rows.ToDictionary(r => r.Row["region"].StrValue!, r => r.Row["n"].LongValue);

        Assert.AreEqual(4, rows.Count);
        Assert.AreEqual(2L, counts["north"]);
        Assert.AreEqual(1L, counts["south"]);
        Assert.AreEqual(1L, counts["west"]);
        Assert.AreEqual(4L, counts["all"]);
    }

    [TestCase("SELECT x.region AS region, x.n AS n FROM (SELECT 'all' AS region, COUNT(*) AS n FROM players) x")]
    [TestCase("WITH t AS (SELECT 'all' AS region, COUNT(*) AS n FROM players) SELECT region, n FROM t")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players HAVING COUNT(*) > 1")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players ORDER BY region")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players ORDER BY 1 LIMIT 1")]
    [TestCase("SELECT (SELECT 'all') AS region, COUNT(*) AS n FROM players")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players p LEFT JOIN nobody q ON p.id = q.id")]
    public async Task OtherClausesAndSources_KeepTheConstant(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        List<QueryResultRow> rows = await Query(database, executor, dbname, sql);

        Assert.AreEqual(1, rows.Count, sql);
        Assert.AreEqual("all", rows[0].Row["region"].StrValue, sql);
        Assert.AreEqual(4L, rows[0].Row["n"].LongValue, sql);
    }

    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players HAVING COUNT(*) > 100")]
    [TestCase("SELECT 'all' AS region, COUNT(*) AS n FROM players LIMIT 0")]
    public async Task HavingAndLimit_CanRemoveTheRow(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        Assert.AreEqual(0, (await Query(database, executor, dbname, sql)).Count, sql);
    }

    [Test]
    public async Task ViewAndInsertSelect_ReadTheSameRow()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        await Exec(database, executor, dbname, "CREATE VIEW totals AS SELECT 'all' AS region, COUNT(*) AS n FROM players", ddl: true);

        List<QueryResultRow> fromView = await Query(database, executor, dbname, "SELECT region, n FROM totals");
        Assert.AreEqual(1, fromView.Count);
        Assert.AreEqual("all", fromView[0].Row["region"].StrValue);
        Assert.AreEqual(4L, fromView[0].Row["n"].LongValue);

        await Exec(database, executor, dbname, "CREATE TABLE summary (region string(16) primary key, n int64)", ddl: true);
        await Exec(database, executor, dbname, "INSERT INTO summary (region, n) SELECT 'all', COUNT(*) FROM players", ddl: false);

        List<QueryResultRow> stored = await Query(database, executor, dbname, "SELECT region, n FROM summary");
        Assert.AreEqual(1, stored.Count);
        Assert.AreEqual("all", stored[0].Row["region"].StrValue);
        Assert.AreEqual(4L, stored[0].Row["n"].LongValue);
    }

    [TestCase("SELECT region, COUNT(*) FROM players", "Column 'region' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT p.region, COUNT(*) FROM players p", "Column 'p.region' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT 'all' AS label, upper(region) AS r, COUNT(*) FROM players", "Column 'region' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT COUNT(*), 'x' || region AS r FROM players", "Column 'region' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT COUNT(*), CASE WHEN score > 1 THEN 1 ELSE 0 END AS c FROM players", "Column 'score' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT COUNT(*), region IN ('north') AS r FROM players", "Column 'region' must appear in the GROUP BY clause or be used in an aggregate function")]
    [TestCase("SELECT *, COUNT(*) FROM players", "SELECT * cannot be used with an aggregate function without GROUP BY")]
    public async Task ColumnNextToAggregate_IsRefusedByName(string sql, string message)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupAsync();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await Query(database, executor, dbname, sql))!;

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, sql);
        Assert.AreEqual(message, ex.Message, sql);
    }
}
