/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>CURRENT_DATE</c>, <c>CURRENT_TIMESTAMP</c> and <c>LOCALTIMESTAMP</c> without parentheses, as the SQL
/// standard writes them, in each place an expression can be, and as a column <c>DEFAULT</c>. Every test
/// compares with the start of the transaction, the clock of the form with parentheses. The tests also
/// cover a table that has a column with one of these names, which the words no longer read.
/// </summary>
[NonParallelizable]
internal sealed class TestClockWordsWithoutParentheses : SharedNodeBaseTest
{
    private sealed record Session(string Name, DatabaseDescriptor Database, CommandExecutor Executor)
    {
        public async Task Ddl(string sql)
        {
            KvTransaction tx = await Database.Transactions.BeginAsync();
            try
            {
                await Executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, Name, sql, null));
                await Database.Transactions.CommitAsync(tx);
            }
            finally
            {
                await Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        /// <summary>Runs a write and returns the start of its transaction.</summary>
        public async Task<DateTime> Write(string sql)
        {
            KvTransaction tx = await Database.Transactions.BeginAsync();
            try
            {
                await Executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, Name, sql, null));
                await Database.Transactions.CommitAsync(tx);
                return tx.StartTime;
            }
            finally
            {
                await Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }

        public async Task<(List<Dictionary<string, ColumnValue>> Rows, DateTime Start)> Query(string sql)
        {
            KvTransaction tx = await Database.Transactions.BeginAsync();
            try
            {
                // The statement runs after the start of the transaction, so a value that a call reads
                // from the clock could not equal the start.
                await Task.Delay(5);

                (_, IAsyncEnumerable<QueryResultRow> cursor) =
                    await Executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, Name, sql, null));

                List<Dictionary<string, ColumnValue>> rows = [];
                await foreach (QueryResultRow row in cursor)
                    rows.Add(new Dictionary<string, ColumnValue>(row.Row, StringComparer.OrdinalIgnoreCase));

                return (rows, tx.StartTime);
            }
            finally
            {
                await Database.Transactions.RollbackIfNotCompletedAsync(tx);
            }
        }
    }

    private async Task<Session> Open()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        return new Session(dbname, database, executor);
    }

    private static string DateText(DateTime value) => value.ToString("yyyy-MM-dd");

    [Test]
    public async Task EachWordInASelectListIsTheStartOfTheTransaction()
    {
        Session session = await Open();

        (List<Dictionary<string, ColumnValue>> rows, DateTime start) = await session.Query(
            "SELECT current_date AS d, CURRENT_TIMESTAMP AS c, localtimestamp AS l, localtimestamp() AS lp, " +
            "current_date() AS dp, current_timestamp() AS cp, now() AS n, current_date - 1 AS y, " +
            "age(current_date, current_date - 1) AS a, current_date = current_date() AS same");

        Dictionary<string, ColumnValue> row = rows.Single();

        foreach (string column in new[] { "c", "l", "lp", "cp", "n" })
        {
            Assert.That(row[column].Type, Is.EqualTo(ColumnType.DateTime), column);
            Assert.That(row[column].LongValue, Is.EqualTo(start.Ticks), column);
        }

        foreach (string column in new[] { "d", "dp" })
        {
            Assert.That(row[column].Type, Is.EqualTo(ColumnType.Date), column);
            Assert.That(row[column].LongValue, Is.EqualTo(start.Date.Ticks), column);
        }

        Assert.That(row["y"].Type, Is.EqualTo(ColumnType.Date));
        Assert.That(row["y"].LongValue, Is.EqualTo(start.Date.AddDays(-1).Ticks));
        Assert.That(row["same"].BoolValue, Is.True);

        (List<Dictionary<string, ColumnValue>> call, _) =
            await session.Query("SELECT age(current_date(), current_date() - 1) AS a");
        Assert.That(row["a"].CompareTo(call.Single()["a"]), Is.EqualTo(0));
    }

    /// <summary>A word and its call form are one expression, so an unaliased result column has the same name.</summary>
    [Test]
    public async Task AnUnaliasedWordGivesTheColumnNameOfItsCallForm()
    {
        Session session = await Open();

        (List<Dictionary<string, ColumnValue>> word, _) = await session.Query("SELECT current_date");
        (List<Dictionary<string, ColumnValue>> call, _) = await session.Query("SELECT current_date()");

        Assert.That(word.Single().Keys, Is.EqualTo(call.Single().Keys));
    }

    [Test]
    public async Task AWordFiltersGroupsAndOrdersRows()
    {
        Session session = await Open();
        DateTime today = DateTime.UtcNow.Date;

        await session.Ddl("CREATE TABLE people (id INT64 PRIMARY KEY, born DATE, seen DATETIME, KEY born_idx (born))");
        await session.Write(
            "INSERT INTO people (id, born, seen) VALUES " +
            $"(1, '{DateText(today.AddDays(-10))}', '2020-01-01T00:00:00Z'), " +
            $"(2, '{DateText(today.AddDays(10))}', '2999-01-01T00:00:00Z')");

        async Task<long[]> Ids(string where) =>
            (await session.Query("SELECT id FROM people WHERE " + where + " ORDER BY id")).Rows.Select(r => r["id"].LongValue).ToArray();

        Assert.That(await Ids("born < current_date"), Is.EqualTo(new[] { 1L }));
        Assert.That(await Ids("born > current_date - 2"), Is.EqualTo(new[] { 2L }));
        Assert.That(await Ids("seen > CURRENT_TIMESTAMP"), Is.EqualTo(new[] { 2L }));
        Assert.That(await Ids("seen < localtimestamp"), Is.EqualTo(new[] { 1L }));
        Assert.That(await Ids("born BETWEEN current_date - 20 AND current_date"), Is.EqualTo(new[] { 1L }));
        Assert.That(await Ids("age(current_date, born) > INTERVAL '1 day'"), Is.EqualTo(new[] { 1L }));
        Assert.That(await Ids("id = (SELECT max(id) FROM people WHERE born < current_date)"), Is.EqualTo(new[] { 1L }));

        (List<Dictionary<string, ColumnValue>> rows, DateTime start) = await session.Query(
            "SELECT born < current_date AS past, count(*) AS n FROM people GROUP BY born < current_date " +
            "HAVING max(seen) < current_timestamp ORDER BY born < current_date");
        Assert.That(rows.Single()["past"].BoolValue, Is.True);

        (rows, start) = await session.Query("SELECT CASE WHEN id = 1 THEN current_date ELSE born END AS d FROM people ORDER BY id");
        Assert.That(rows[0]["d"].LongValue, Is.EqualTo(start.Date.Ticks));
    }

    [Test]
    public async Task InsertAndUpdateWriteTheStartOfTheTransaction()
    {
        Session session = await Open();

        await session.Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, d DATE, ts DATETIME)");
        DateTime start = await session.Write("INSERT INTO t (id, d, ts) VALUES (1, current_date, CURRENT_TIMESTAMP), (2, CURRENT_DATE, localtimestamp)");

        List<Dictionary<string, ColumnValue>> rows = (await session.Query("SELECT d, ts FROM t")).Rows;
        Assert.That(rows.Select(r => r["ts"].LongValue), Is.EqualTo(new[] { start.Ticks, start.Ticks }));
        Assert.That(rows.Select(r => r["d"].LongValue), Is.EqualTo(new[] { start.Date.Ticks, start.Date.Ticks }));

        start = await session.Write("UPDATE t SET ts = CURRENT_TIMESTAMP, d = current_date - 1 WHERE d <= current_date");

        rows = (await session.Query("SELECT d, ts FROM t")).Rows;
        Assert.That(rows.Select(r => r["ts"].LongValue), Is.EqualTo(new[] { start.Ticks, start.Ticks }));
        Assert.That(rows.Select(r => r["d"].LongValue).Distinct().Single(), Is.EqualTo(start.Date.AddDays(-1).Ticks));
    }

    [Test]
    public async Task ADefaultWithoutParenthesesWritesTheStartOfTheTransaction()
    {
        Session session = await Open();

        await session.Ddl(
            "CREATE TABLE t (id INT64 NOT NULL, a DATETIME DEFAULT now(), b DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP, " +
            "c DATE DEFAULT CURRENT_DATE NOT NULL, d DATETIME DEFAULT LOCALTIMESTAMP COMMENT 'local', " +
            "e DATETIME DEFAULT (CURRENT_TIMESTAMP), f DATETIME DEFAULT current_date, u UUID DEFAULT gen_uuid_v7(), " +
            "n INT64 DEFAULT abs(-4), PRIMARY KEY (id))");

        DateTime start = await session.Write("INSERT INTO t (id) VALUES (1), (2)");

        List<Dictionary<string, ColumnValue>> rows = (await session.Query("SELECT * FROM t")).Rows;
        Assert.That(rows, Has.Count.EqualTo(2));

        foreach (Dictionary<string, ColumnValue> row in rows)
        {
            foreach (string column in new[] { "a", "b", "d", "e" })
                Assert.That(row[column].LongValue, Is.EqualTo(start.Ticks), column);

            Assert.That(row["c"].LongValue, Is.EqualTo(start.Date.Ticks));
            Assert.That(row["f"].Type, Is.EqualTo(ColumnType.DateTime));
            Assert.That(row["f"].LongValue, Is.EqualTo(start.Date.Ticks));
            Assert.That(row["n"].LongValue, Is.EqualTo(4));
        }

        Assert.That(rows[0]["u"].CompareTo(rows[1]["u"]), Is.Not.EqualTo(0), "a volatile default runs for each row");
    }

    /// <summary>SHOW CREATE TABLE must print each default in a form that creates the same table again.</summary>
    [Test]
    public async Task ShowCreateTableOfAClockDefaultCreatesTheSameTable()
    {
        Session session = await Open();

        await session.Ddl(
            "CREATE TABLE t (id INT64 PRIMARY KEY, a DATETIME DEFAULT CURRENT_TIMESTAMP, b DATE DEFAULT CURRENT_DATE, " +
            "c DATETIME DEFAULT LOCALTIMESTAMP, d DATETIME DEFAULT now())");

        async Task<string> Show(string table) =>
            (await session.Query("SHOW CREATE TABLE " + table)).Rows.Single()["Create Table"].StrValue!;

        string shown = await Show("t");
        await session.Ddl(shown.Replace("CREATE TABLE `t`", "CREATE TABLE `copy`"));

        Assert.That((await Show("copy")).Replace("`copy`", "`t`"), Is.EqualTo(shown));

        DateTime start = await session.Write("INSERT INTO copy (id) VALUES (1)");
        Dictionary<string, ColumnValue> row = (await session.Query("SELECT * FROM copy")).Rows.Single();
        Assert.That(row["a"].LongValue, Is.EqualTo(start.Ticks));
        Assert.That(row["b"].LongValue, Is.EqualTo(start.Date.Ticks));
        Assert.That(row["c"].LongValue, Is.EqualTo(start.Ticks));
    }

    [Test]
    public async Task AnAddedColumnTakesADefaultWithoutParentheses()
    {
        Session session = await Open();

        await session.Ddl("CREATE TABLE t (id INT64 PRIMARY KEY)");
        await session.Write("INSERT INTO t (id) VALUES (1), (2)");

        DateTime before = DateTime.UtcNow.AddSeconds(-5);
        await session.Ddl("ALTER TABLE t ADD COLUMN ts DATETIME NOT NULL DEFAULT CURRENT_TIMESTAMP");

        List<Dictionary<string, ColumnValue>> rows = (await session.Query("SELECT ts FROM t")).Rows;
        Assert.That(rows.Select(r => r["ts"].LongValue).Distinct().Single(), Is.GreaterThan(before.Ticks));

        DateTime start = await session.Write("INSERT INTO t (id) VALUES (3)");
        rows = (await session.Query("SELECT ts FROM t WHERE id = 3")).Rows;
        Assert.That(rows.Single()["ts"].LongValue, Is.EqualTo(start.Ticks));
    }

    [Test]
    public async Task AViewReadsTheClockOfTheStatementThatUsesIt()
    {
        Session session = await Open();

        await session.Ddl("CREATE TABLE t (id INT64 PRIMARY KEY)");
        await session.Write("INSERT INTO t (id) VALUES (1)");
        await session.Ddl("CREATE VIEW v AS SELECT id, current_date AS today, CURRENT_TIMESTAMP AS ts FROM t WHERE current_date > DATE '2020-01-01'");

        await Task.Delay(10);
        (List<Dictionary<string, ColumnValue>> rows, DateTime start) = await session.Query("SELECT today, ts FROM v");

        Assert.That(rows.Single()["ts"].LongValue, Is.EqualTo(start.Ticks));
        Assert.That(rows.Single()["today"].LongValue, Is.EqualTo(start.Date.Ticks));
    }

    /// <summary>
    /// A table can have a column with the name of a clock word, such as one created before the words were
    /// reserved. Quoted or qualified, the name reads the column; alone, it reads the clock.
    /// </summary>
    [Test]
    public async Task AColumnNamedAfterAClockWordIsReadQuotedOrQualified()
    {
        Session session = await Open();

        await session.Ddl(
            "CREATE TABLE t (id INT64 PRIMARY KEY, `current_date` DATE, `localtime` STRING, " +
            "CHECK (`current_date` < DATE '2001-01-01'))");
        await session.Write("INSERT INTO t (id, `current_date`, `localtime`) VALUES (1, '2000-02-03', '10:00')");

        long stored = new DateTime(2000, 2, 3, 0, 0, 0, DateTimeKind.Utc).Ticks;

        (List<Dictionary<string, ColumnValue>> rows, DateTime start) = await session.Query(
            "SELECT `current_date` AS q, t.current_date AS t, current_date AS clock, t.localtime AS lt FROM t " +
            "WHERE `current_date` < current_date AND t.localtime = '10:00' ORDER BY `current_date`");

        Assert.That(rows.Single()["q"].LongValue, Is.EqualTo(stored));
        Assert.That(rows.Single()["t"].LongValue, Is.EqualTo(stored));
        Assert.That(rows.Single()["clock"].LongValue, Is.EqualTo(start.Date.Ticks));
        Assert.That(rows.Single()["lt"].StrValue, Is.EqualTo("10:00"));

        // The stored text of the CHECK keeps the quotes, so it compares the column and not the clock.
        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () =>
            await session.Write("INSERT INTO t (id, `current_date`) VALUES (2, '2005-01-01')"))!;
        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.CheckConstraintViolation), ex.Message);

        await session.Ddl("CREATE VIEW v AS SELECT id, `current_date` FROM t WHERE `current_date` < DATE '2001-01-01'");
        rows = (await session.Query("SELECT v.current_date AS d FROM v")).Rows;
        Assert.That(rows.Single()["d"].LongValue, Is.EqualTo(stored));

        string view = (await session.Query("SHOW CREATE VIEW v")).Rows.Single().Values.Last().StrValue!;
        await session.Ddl(view.Replace("`v`", "`w`"));
        rows = (await session.Query("SELECT * FROM w")).Rows;
        Assert.That(rows.Single()["current_date"].LongValue, Is.EqualTo(stored), view);
    }

    [TestCase("CREATE TABLE c (id INT64 PRIMARY KEY, d DATE, CHECK (d < current_date))", "volatile")]
    [TestCase("CREATE TABLE c (id INT64 PRIMARY KEY, d DATE DEFAULT (current_date - 1))", "volatile function default")]
    [TestCase("CREATE TABLE c (id INT64 PRIMARY KEY, s STRING DEFAULT CURRENT_TIMESTAMP)", "returns DateTime but column 's' is String")]
    [TestCase("CREATE TABLE c (id INT64 PRIMARY KEY, n INT64 DEFAULT max(1))", "cannot contain an aggregate function")]
    [TestCase("CREATE TABLE c (id INT64 PRIMARY KEY, n INT64 DEFAULT abs(id))", "cannot reference a column ('id')")]
    public async Task ADefinitionThatCannotHoldAClockCallIsRefusedByName(string sql, string expected)
    {
        Session session = await Open();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await session.Ddl(sql))!;

        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.InvalidInput), ex.Message);
        Assert.That(ex.Message, Does.Contain(expected));
    }
}
