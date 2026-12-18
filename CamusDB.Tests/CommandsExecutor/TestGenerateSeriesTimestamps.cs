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
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>generate_series(start, stop, step)</c> over datetimes and dates with an interval step. Every case
/// goes through SQL, so the binder that picks the timestamp variant from the argument types, the leaf
/// scan that finds it again from the declared column type, and the planner's row count are all on the
/// path. The expected results are PostgreSQL's for <c>timestamp</c> arguments.
///
/// <para>This fixture runs the engine in cluster mode; <see cref="TestGenerateSeriesTimestampsStandalone"/>
/// runs every test again in standalone mode.</para>
/// </summary>
[NonParallelizable]
public class TestGenerateSeriesTimestamps : SharedNodeBaseTest
{
    private static async Task ExecDdl(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        await executor.ExecuteDDLSQL(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task ExecNonQuery(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> ExecQuery(
        CommandExecutor executor,
        DatabaseDescriptor database,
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

    /// <summary>The values of <paramref name="column"/>, each asserted to be a datetime.</summary>
    private static async Task<List<DateTime>> DateTimes(
        CommandExecutor executor,
        DatabaseDescriptor database,
        string dbname,
        string sql,
        string column,
        Dictionary<string, ColumnValue>? parameters = null)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, sql, parameters);
        return rows.Select(r =>
        {
            ColumnValue value = r.Row[column];
            Assert.AreEqual(ColumnType.DateTime, value.Type, sql);
            return new DateTime(value.LongValue, DateTimeKind.Utc);
        }).ToList();
    }

    private static async Task<CamusDBException> AssertFails(
        CommandExecutor executor,
        DatabaseDescriptor database,
        string dbname,
        string sql,
        string code,
        string messagePart,
        Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: parameters);

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            await cursor.ToListAsync();
        }, sql);

        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.AreEqual(code, ex!.Code, sql + ": " + ex.Message);
        Assert.That(ex.Message, Does.Contain(messagePart), sql);
        return ex;
    }

    private static DateTime Utc(int year, int month, int day, int hour = 0, int minute = 0, int second = 0) =>
        new(year, month, day, hour, minute, second, DateTimeKind.Utc);

    private static ColumnValue DateTimeValue(DateTime value) => new(ColumnType.DateTime, value.Ticks);

    // ── PostgreSQL results ─────────────────────────────────────────────────────

    [Test]
    public async Task CastToDate_GivesOneDatePerDay()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
            "SELECT jour::date AS day FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', interval '1 day') AS jour");

        Assert.AreEqual(3, rows.Count);
        Assert.That(rows.Select(r => r.Row["day"].Type), Is.All.EqualTo(ColumnType.Date));
        CollectionAssert.AreEqual(new[] { Utc(2012, 9, 1), Utc(2012, 9, 2), Utc(2012, 9, 3) },
            rows.Select(r => new DateTime(r.Row["day"].LongValue, DateTimeKind.Utc)).ToArray());
    }

    [Test]
    public async Task DailyCalendar_OneRowPerDayOfTheYear()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<DateTime> days = await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2026-01-01', timestamp '2026-12-31', interval '1 day') AS d", "d");

        Assert.AreEqual(365, days.Count);
        Assert.AreEqual(Utc(2026, 1, 1), days[0]);
        Assert.AreEqual(Utc(2026, 3, 1), days[59]);
        Assert.AreEqual(Utc(2026, 12, 31), days[^1]);
        Assert.That(days.Zip(days.Skip(1), (a, b) => b - a), Is.All.EqualTo(TimeSpan.FromDays(1)));

        List<QueryResultRow> leap = await ExecQuery(executor, database, dbname,
            "SELECT COUNT(*) AS c FROM generate_series(date '2024-01-01', date '2024-12-31', interval '1 day')");
        Assert.AreEqual(366L, leap[0].Row["c"].LongValue);
    }

    [Test]
    public async Task MonthStep_FromJanuary31_ClampsAndStaysOnTheClampedDay()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // Each value is the one before it plus a month, so after February the day stays at 29.
        CollectionAssert.AreEqual(
            new[] { Utc(2024, 1, 31), Utc(2024, 2, 29), Utc(2024, 3, 29), Utc(2024, 4, 29), Utc(2024, 5, 29), Utc(2024, 6, 29) },
            await DateTimes(executor, database, dbname,
                "SELECT m FROM generate_series(timestamp '2024-01-31', timestamp '2024-06-30', interval '1 month') AS m", "m"));

        CollectionAssert.AreEqual(
            new[] { Utc(2025, 1, 31), Utc(2025, 2, 28), Utc(2025, 3, 28) },
            await DateTimes(executor, database, dbname,
                "SELECT m FROM generate_series(timestamp '2025-01-31', timestamp '2025-03-31', interval '1 month') AS m", "m"));

        CollectionAssert.AreEqual(
            new[] { Utc(2020, 2, 29), Utc(2021, 2, 28), Utc(2022, 2, 28) },
            await DateTimes(executor, database, dbname,
                "SELECT y FROM generate_series(timestamp '2020-02-29', timestamp '2022-03-01', interval '1 year') AS y", "y"));

        // The month ends, as the set-returning functions page shows them: step from the first day.
        List<QueryResultRow> monthEnds = await ExecQuery(executor, database, dbname,
            "SELECT LAST_DAY(m) AS month_end FROM generate_series(timestamp '2024-01-01', timestamp '2024-12-01', interval '1 month') AS m");
        Assert.That(monthEnds.Select(r => r.Row["month_end"].Type), Is.All.EqualTo(ColumnType.Date));
        CollectionAssert.AreEqual(
            Enumerable.Range(1, 12).Select(month => Utc(2024, month, DateTime.DaysInMonth(2024, month))).ToArray(),
            monthEnds.Select(r => new DateTime(r.Row["month_end"].LongValue, DateTimeKind.Utc)).ToArray());
    }

    [Test]
    public async Task HourStep_MatchesThePostgresManualExample()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CollectionAssert.AreEqual(
            new[]
            {
                Utc(2008, 3, 1, 0), Utc(2008, 3, 1, 10), Utc(2008, 3, 1, 20),
                Utc(2008, 3, 2, 6), Utc(2008, 3, 2, 16),
                Utc(2008, 3, 3, 2), Utc(2008, 3, 3, 12), Utc(2008, 3, 3, 22),
                Utc(2008, 3, 4, 8),
            },
            await DateTimes(executor, database, dbname,
                "SELECT * FROM generate_series(timestamp '2008-03-01 00:00', timestamp '2008-03-04 12:00', interval '10 hours')",
                "generate_series"));
    }

    [Test]
    public async Task Direction_FollowsTheSignOfTheStep()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CollectionAssert.AreEqual(new[] { Utc(2012, 9, 3), Utc(2012, 9, 2), Utc(2012, 9, 1) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '2012-09-03', timestamp '2012-09-01', interval '-1 day') d", "d"));

        CollectionAssert.AreEqual(new[] { Utc(2012, 9, 1, 12) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '2012-09-01 12:00', timestamp '2012-09-01 12:00', interval '1 hour') d", "d"));

        // A step that goes away from stop gives no rows.
        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2012-09-03', timestamp '2012-09-01', interval '1 day') d"));

        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', interval '-1 day') d"));

        // A step with months and days of opposite signs adds the months first, then the days:
        // 03-01 + 1 month = 04-01, - 1 day = 03-31; 03-31 + 1 month = 04-30, - 1 day = 04-29.
        CollectionAssert.AreEqual(new[] { Utc(2025, 3, 1), Utc(2025, 3, 31), Utc(2025, 4, 29) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '2025-03-01', timestamp '2025-05-01', interval '1 month -1 day') d", "d"));
    }

    [Test]
    public async Task DateAndTextArguments_GiveDatetimeRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        DateTime[] expected = { Utc(2012, 9, 1), Utc(2012, 9, 2), Utc(2012, 9, 3) };

        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(date '2012-09-01', date '2012-09-03', interval '1 day') d", "d"));

        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(date '2012-09-01', timestamp '2012-09-03', interval '1 day') d", "d"));

        // Text is read as CAST(text AS datetime) reads it, as PostgreSQL reads an untyped literal.
        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series('2012-09-01', '2012-09-03', interval '1 day') d", "d"));

        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(date '2012-09-01', date '2012-09-01' + 2, interval '1 day') d", "d"));
    }

    [Test]
    public async Task NullArgument_GivesNoRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(NULL, timestamp '2012-09-03', interval '1 day') d"));

        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2012-09-01', NULL, interval '1 day') d"));

        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', CAST(NULL AS interval)) d"));

        // The NULL rule applies before the step check.
        CollectionAssert.IsEmpty(await ExecQuery(executor, database, dbname,
            "SELECT d FROM generate_series(NULL, timestamp '2012-09-03', interval '0 days') d"));
    }

    [Test]
    public async Task RangeEnd_EndsTheSeries()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CollectionAssert.AreEqual(new[] { Utc(9999, 12, 30), Utc(9999, 12, 31) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '9999-12-30', timestamp '9999-12-31 23:59:59', interval '1 day') d", "d"));

        CollectionAssert.AreEqual(new[] { Utc(1, 1, 2), Utc(1, 1, 1) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '0001-01-02', timestamp '0001-01-01', interval '-1 day') d", "d"));

        CollectionAssert.AreEqual(new[] { Utc(9999, 11, 30), Utc(9999, 12, 30) },
            await DateTimes(executor, database, dbname,
                "SELECT d FROM generate_series(timestamp '9999-11-30', timestamp '9999-12-31', interval '1 month') d", "d"));

        // A step with no months is added as one span, so its day part cannot leave the range on its own:
        // '1 day -23 hours' is one hour, right up to the last hour of year 9999.
        List<DateTime> hours = await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '9999-12-31 12:00', timestamp '9999-12-31 23:00', interval '1 day -23 hours') d", "d");
        Assert.AreEqual(12, hours.Count);
        Assert.AreEqual(Utc(9999, 12, 31, 23), hours[^1]);
    }

    [Test]
    public async Task Limit_OnAHugeSeries_ReturnsAtOnce()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // Billions of seconds: only a streamed series returns, because the row limit stops a full read.
        CollectionAssert.AreEqual(new[] { Utc(2000, 1, 1, 0, 0, 0), Utc(2000, 1, 1, 0, 0, 1), Utc(2000, 1, 1, 0, 0, 2) },
            await DateTimes(executor, database, dbname,
                "SELECT s FROM generate_series(timestamp '2000-01-01', timestamp '9999-12-31', interval '1 second') s LIMIT 3", "s"));
    }

    [Test]
    public async Task Errors_NameTheProblem()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', interval '0 days')",
            CamusDBErrorCodes.InvalidInput, "step size cannot equal zero");

        // '1 month' equals '30 days' as an interval, so this step is zero, as in PostgreSQL.
        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', interval '1 month -30 days')",
            CamusDBErrorCodes.InvalidInput, "step size cannot equal zero");

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03')",
            CamusDBErrorCodes.InvalidInput, "expects 3 arguments");

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(1, 10, interval '1 day')",
            CamusDBErrorCodes.InvalidInput, "argument 1 must be a datetime or a date");

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(timestamp '2012-09-01', 10, interval '1 day')",
            CamusDBErrorCodes.InvalidInput, "argument 2 must be a datetime or a date");

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series(timestamp '2012-09-01', timestamp '2012-09-03', 1)",
            CamusDBErrorCodes.InvalidInput, "argument 3 must be an interval");

        await AssertFails(executor, database, dbname,
            "SELECT * FROM generate_series('yesterday', '2012-09-03', interval '1 day')",
            CamusDBErrorCodes.InvalidInput, "cannot parse 'yesterday' as datetime");
    }

    [Test]
    public async Task StuckStep_StopsAtTheRowLimit()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) =
            await CreateDatabase(Options with { MaxTableFunctionRows = 100 });

        // 2024-01-31 + 1 month = 2024-02-29, - 29 days = 2024-01-31 again. PostgreSQL repeats the value
        // without end; the row limit stops the read.
        await AssertFails(executor, database, dbname,
            "SELECT d FROM generate_series(timestamp '2024-01-31', timestamp '2024-12-31', interval '1 month -29 days') d",
            CamusDBErrorCodes.TableFunctionRowLimitExceeded, "max_table_function_rows");
    }

    // ── Argument types and parameters ──────────────────────────────────────────

    [Test]
    public async Task Parameters_TheStatementShowsTheSeriesType()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Dictionary<string, ColumnValue> range = new()
        {
            { "@from", DateTimeValue(Utc(2012, 9, 1)) },
            { "@to", DateTimeValue(Utc(2012, 9, 3)) },
            { "@n", new ColumnValue(ColumnType.Integer64, 1) },
        };

        DateTime[] expected = { Utc(2012, 9, 1), Utc(2012, 9, 2), Utc(2012, 9, 3) };

        // The interval step shows the type, so bare parameters can carry start and stop.
        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(@from, @to, interval '1 day') d", "d", range));

        // INTERVAL @n DAY is @n * '1 day'::interval: an interval whatever the amount is.
        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(@from, @to, INTERVAL @n DAY) d", "d", range));

        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(@from::timestamp, @to, @n * interval '1 day') d", "d", range));

        // A step given as a parameter with nothing else typed: the statement shows the integer series.
        Dictionary<string, ColumnValue> untyped = new()
        {
            { "@from", DateTimeValue(Utc(2012, 9, 1)) },
            { "@to", DateTimeValue(Utc(2012, 9, 3)) },
            { "@step", ColumnValue.FromInterval(IntervalMath.Parse("1 day")) },
        };

        await AssertFails(executor, database, dbname,
            "SELECT d FROM generate_series(@from, @to, @step) d",
            CamusDBErrorCodes.InvalidInput, "CAST(@step AS interval)", untyped);

        CollectionAssert.AreEqual(expected, await DateTimes(executor, database, dbname,
            "SELECT d FROM generate_series(@from, @to, CAST(@step AS interval)) d", "d", untyped));

        // The integer series with integer parameters is unchanged.
        List<QueryResultRow> integers = await ExecQuery(executor, database, dbname,
            "SELECT n FROM generate_series(@a, @b) n",
            new Dictionary<string, ColumnValue>
            {
                { "@a", new ColumnValue(ColumnType.Integer64, 1) },
                { "@b", new ColumnValue(ColumnType.Integer64, 3) },
            });
        CollectionAssert.AreEqual(new long[] { 1, 2, 3 }, integers.Select(r => r.Row["n"].LongValue).ToArray());
    }

    // ── Relations around the series ────────────────────────────────────────────

    private static async Task SeedBookings(CommandExecutor executor, DatabaseDescriptor database, string dbname)
    {
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE bookings (id int64 PRIMARY KEY, starts datetime, ends datetime)");

        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO bookings (id, starts, ends) VALUES " +
            "(1, TIMESTAMP '2026-03-01 00:00', TIMESTAMP '2026-03-02 00:00'), " +
            "(2, TIMESTAMP '2026-03-02 00:00', TIMESTAMP '2026-03-04 00:00'), " +
            "(3, TIMESTAMP '2026-03-10 00:00', TIMESTAMP '2026-03-09 00:00')");
    }

    [Test]
    public async Task Lateral_ReadsTheDatetimeColumnsOfTheRowToItsLeft()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SeedBookings(executor, database, dbname);

        List<QueryResultRow> nights = await ExecQuery(executor, database, dbname,
            "SELECT b.id, d FROM bookings b, generate_series(b.starts, b.ends, interval '1 day') AS d ORDER BY b.id, d");

        CollectionAssert.AreEqual(
            new[]
            {
                (1L, Utc(2026, 3, 1)), (1L, Utc(2026, 3, 2)),
                (2L, Utc(2026, 3, 2)), (2L, Utc(2026, 3, 3)), (2L, Utc(2026, 3, 4)),
            },
            nights.Select(r => (r.Row["id"].LongValue, new DateTime(r.Row["d"].LongValue, DateTimeKind.Utc))).ToArray());

        // An outer column in a correlated EXISTS body.
        List<QueryResultRow> onThe3rd = await ExecQuery(executor, database, dbname,
            "SELECT id FROM bookings b WHERE EXISTS " +
            "(SELECT 1 FROM generate_series(b.starts, b.ends, interval '1 day') g WHERE g::date = date '2026-03-03') ORDER BY id");
        CollectionAssert.AreEqual(new long[] { 2 }, onThe3rd.Select(r => r.Row["id"].LongValue).ToArray());
    }

    [Test]
    public async Task CalendarReport_LeftJoinCountsEveryDay()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await SeedBookings(executor, database, dbname);

        List<QueryResultRow> report = await ExecQuery(executor, database, dbname,
            "SELECT d, COUNT(b.id) AS n FROM generate_series(timestamp '2026-03-01', timestamp '2026-03-04', interval '1 day') AS d " +
            "LEFT JOIN bookings b ON b.starts = d GROUP BY d ORDER BY d");

        CollectionAssert.AreEqual(
            new[] { (Utc(2026, 3, 1), 1L), (Utc(2026, 3, 2), 1L), (Utc(2026, 3, 3), 0L), (Utc(2026, 3, 4), 0L) },
            report.Select(r => (new DateTime(r.Row["d"].LongValue, DateTimeKind.Utc), r.Row["n"].LongValue)).ToArray());
    }

    [Test]
    public async Task ViewAndCreateTableAs_KeepTheDatetimeType()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecDdl(executor, database, dbname,
            "CREATE VIEW march AS SELECT d FROM generate_series(timestamp '2026-03-01', timestamp '2026-03-31', interval '1 day') AS d");

        await ExecDdl(executor, database, dbname,
            "CREATE TABLE weeks AS SELECT w FROM generate_series(date '2026-01-05', date '2026-01-26', interval '1 week') AS w");

        List<DateTime> march = await DateTimes(executor, database, dbname, "SELECT d FROM march ORDER BY d", "d");
        Assert.AreEqual(31, march.Count);
        Assert.AreEqual(Utc(2026, 3, 31), march[^1]);

        string table = (await ExecQuery(executor, database, dbname, "SHOW CREATE TABLE weeks"))[0].Row["Create Table"].StrValue!;
        StringAssert.Contains("DATETIME", table);

        CollectionAssert.AreEqual(new[] { Utc(2026, 1, 5), Utc(2026, 1, 12), Utc(2026, 1, 19), Utc(2026, 1, 26) },
            await DateTimes(executor, database, dbname, "SELECT w FROM weeks ORDER BY w", "w"));

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor reopened = await executor.OpenDatabase(dbname);

        Assert.AreEqual(31, (await DateTimes(executor, reopened, dbname, "SELECT d FROM march", "d")).Count);
    }

    [Test]
    public async Task Explain_CountsAFixedStepExactly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<QueryResultRow> plan = await ExecQuery(executor, database, dbname,
            "EXPLAIN SELECT d FROM generate_series(timestamp '2026-01-01', timestamp '2026-12-31', interval '1 day') AS d");
        QueryResultRow scan = plan.Single(r => r.Row["node"].StrValue == "function-scan");
        Assert.AreEqual(365L, scan.Row["estimated_rows"].LongValue);

        List<QueryResultRow> hours = await ExecQuery(executor, database, dbname,
            "EXPLAIN SELECT d FROM generate_series(timestamp '2026-01-01', timestamp '2026-01-01 23:30', interval '90 minutes') AS d");
        Assert.AreEqual(16L, hours.Single(r => r.Row["node"].StrValue == "function-scan").Row["estimated_rows"].LongValue);

        // A month has no fixed length, so the planner uses its default estimate; the run still makes every row.
        List<QueryResultRow> analyzed = await ExecQuery(executor, database, dbname,
            "EXPLAIN (ANALYZE) SELECT d FROM generate_series(timestamp '2026-01-31', timestamp '2026-12-31', interval '1 month') AS d");
        Assert.AreEqual(12L, analyzed.Single(r => r.Row["node"].StrValue == "function-scan").Row["actual_rows"].LongValue);
    }
}

/// <summary>
/// Every <see cref="TestGenerateSeriesTimestamps"/> case again, with the engine in standalone mode, where
/// DDL persists inside the caller's transaction instead of going through the replicated schema log.
/// </summary>
[NonParallelizable]
public sealed class TestGenerateSeriesTimestampsStandalone : TestGenerateSeriesTimestamps
{
    protected override CommandExecutor BuildCommandExecutor(CamusDBOptions options)
    {
        CommandValidator validator = new(options);
        CatalogsManager catalogsManager = new(logger);
        return new(validator, catalogsManager, logger, options,
            sharedNode: SharedNode, registry: sharedRegistry!, isClusterMode: false);
    }
}
