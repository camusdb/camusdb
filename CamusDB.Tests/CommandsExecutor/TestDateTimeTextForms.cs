/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The text forms of a datetime: a 'T' or a space before the time, a time with or without seconds and
/// with one to seven fraction digits, and a zone that is absent (UTC), 'Z', or an offset with or
/// without minutes. PostgreSQL prints and dumps the forms with a space and an hour-only offset. Every
/// combination must give the same instant in a CAST, a typed literal, an INSERT and a comparison,
/// because the four share one parse.
/// </summary>
public sealed class TestDateTimeTextForms : SharedNodeBaseTest
{
    private static readonly DateTime Day = new(2012, 12, 31, 0, 0, 0, DateTimeKind.Utc);

    private static readonly (string text, TimeSpan time)[] Times =
    [
        ("12:36", new TimeSpan(12, 36, 0)),
        ("12:36:07", new TimeSpan(12, 36, 7)),
        ("12:36:07.1", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1000000)),
        ("12:36:07.12", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1200000)),
        ("12:36:07.123", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1230000)),
        ("12:36:07.1234", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1234000)),
        ("12:36:07.12345", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1234500)),
        ("12:36:07.123456", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1234560)),
        ("12:36:07.1234567", new TimeSpan(12, 36, 7) + TimeSpan.FromTicks(1234567)),
    ];

    private static readonly (string text, TimeSpan offset)[] Zones =
    [
        ("", TimeSpan.Zero),
        ("Z", TimeSpan.Zero),
        ("+00", TimeSpan.Zero),
        ("-05", TimeSpan.FromHours(-5)),
        ("+14", TimeSpan.FromHours(14)),
        ("+00:00", TimeSpan.Zero),
        ("+05:30", new TimeSpan(5, 30, 0)),
        ("-0330", new TimeSpan(-3, -30, 0)),
    ];

    /// <summary>Every separator × time × zone, with the instant it spells.</summary>
    private static List<(string text, DateTime utc)> AllForms()
    {
        List<(string, DateTime)> forms = [];

        foreach (char separator in new[] { 'T', ' ' })
            foreach ((string time, TimeSpan timeOfDay) in Times)
                foreach ((string zone, TimeSpan offset) in Zones)
                    forms.Add(($"2012-12-31{separator}{time}{zone}", Day + timeOfDay - offset));

        return forms;
    }

    private static string Iso(DateTime utc) => utc.ToString("o", CultureInfo.InvariantCulture);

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
        _ = await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<List<QueryResultRow>> ExecQuery(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql,
        Dictionary<string, ColumnValue>? parameters = null)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: parameters);
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
        List<QueryResultRow> rows = await cursor.ToListAsync();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private static long[] Ids(List<QueryResultRow> rows) => rows.Select(r => r.Row["id"].LongValue).ToArray();

    [Test]
    public async Task EveryForm_InACastAndATypedLiteral()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<string> failures = [];

        foreach ((string text, DateTime utc) in AllForms())
        {
            List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
                $"SELECT CAST('{text}' AS timestamp), TIMESTAMP '{text}', DATETIME '{text}', to_datetime('{text}'), '{text}'::datetime");

            for (int i = 0; i < 5; i++)
            {
                ColumnValue value = rows[0].Row[i.ToString(CultureInfo.InvariantCulture)];
                if (value.Type != ColumnType.DateTime || value.IsoValue != Iso(utc))
                    failures.Add($"{text} in column {i} gave {value.IsoValue}, expected {Iso(utc)}");
            }
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    [Test]
    public async Task EveryForm_InAnInsertAndAComparison()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<(string text, DateTime utc)> forms = AllForms();

        StringBuilder values = new();
        for (int i = 0; i < forms.Count; i++)
            values.Append(i == 0 ? "" : ", ").Append($"({i}, '{forms[i].text}')");

        foreach (string table in new[] { "plain", "indexed" })
        {
            await ExecDdl(executor, database, dbname, $"CREATE TABLE {table} (id int64 PRIMARY KEY, ts datetime)");
            await ExecNonQuery(executor, database, dbname, $"INSERT INTO {table} (id, ts) VALUES {values}");
        }

        await ExecDdl(executor, database, dbname, "CREATE INDEX indexed_ts ON indexed (ts)");

        List<QueryResultRow> stored = await ExecQuery(executor, database, dbname, "SELECT id, ts FROM plain ORDER BY id");
        Assert.That(stored.Select(r => r.Row["ts"].IsoValue).ToArray(), Is.EqualTo(forms.Select(f => Iso(f.utc)).ToArray()));

        // Two texts of one instant select the same rows, and the index returns what the scan returns.
        List<string> failures = [];
        foreach ((string text, DateTime utc) in forms)
        {
            long[] expected = Enumerable.Range(0, forms.Count).Where(i => forms[i].utc == utc).Select(i => (long)i).ToArray();

            foreach (string table in new[] { "plain", "indexed" })
            {
                long[] ids = Ids(await ExecQuery(executor, database, dbname, $"SELECT id FROM {table} WHERE ts = '{text}' ORDER BY id"));
                if (!ids.SequenceEqual(expected))
                    failures.Add($"{table}: ts = '{text}' gave [{string.Join(", ", ids)}], expected [{string.Join(", ", expected)}]");
            }
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));
    }

    [Test]
    public async Task PostgreSqlForms_SeekTheIndex()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // The filler rows in 2050 make a range in 2012 selective, so the planner seeks the index.
        StringBuilder values = new("(1, '2012-12-31 11:00:00'), (2, '2012-12-31 12:36:00'), (3, '2012-12-31 18:00+00')");
        for (int i = 0; i < 40; i++)
            values.Append(CultureInfo.InvariantCulture, $", ({100 + i}, '{new DateTime(2050, 1, 1).AddDays(i):yyyy-MM-dd} 12:00')");

        foreach (string table in new[] { "plain", "indexed" })
        {
            await ExecDdl(executor, database, dbname, $"CREATE TABLE {table} (id int64 PRIMARY KEY, ts datetime)");
            await ExecNonQuery(executor, database, dbname, $"INSERT INTO {table} (id, ts) VALUES {values}");
        }

        await ExecDdl(executor, database, dbname, "CREATE INDEX indexed_ts ON indexed (ts)");

        Dictionary<string, ColumnValue> parameters = new()
        {
            ["@at"] = new ColumnValue(ColumnType.String, "2012-12-31 07:36-05"),
        };

        foreach ((string where, long[] expected) in new[]
        {
            ("ts > '2012-12-31 12:00:00' AND ts < '2013-01-01 00:00'", new long[] { 2, 3 }),
            ("ts BETWEEN '2012-12-31 11:00' AND '2012-12-31 12:36:00.0'", new long[] { 1, 2 }),
            ("ts >= @at AND ts <= @at", new long[] { 2 }),
        })
        {
            List<QueryResultRow> plan = await ExecQuery(executor, database, dbname, $"EXPLAIN SELECT id FROM indexed WHERE {where}", parameters);
            Assert.That(plan.Select(r => r.Row["node"].StrValue), Has.Some.Contains("index-range-scan"), where);

            foreach (string table in new[] { "plain", "indexed" })
                Assert.That(Ids(await ExecQuery(executor, database, dbname, $"SELECT id FROM {table} WHERE {where} ORDER BY id", parameters)),
                    Is.EqualTo(expected), $"{table}: {where}");
        }

        // More than eight items make the list a hash set, which stores the converted values.
        string many = string.Join(", ", Enumerable.Range(1, 12).Select(i => $"'1990-01-{i:D2} 10:00'"));
        foreach (string table in new[] { "plain", "indexed" })
        {
            Assert.That(Ids(await ExecQuery(executor, database, dbname, $"SELECT id FROM {table} WHERE ts IN ('2012-12-31 11:00', '2012-12-31 13:00+01:00') ORDER BY id")),
                Is.EqualTo(new long[] { 1 }), table);
            Assert.That(Ids(await ExecQuery(executor, database, dbname, $"SELECT id FROM {table} WHERE ts IN ({many}, '2012-12-31 12:36') ORDER BY id")),
                Is.EqualTo(new long[] { 2 }), table);
        }
    }

    [Test]
    public async Task ColumnDefaultAndCheck_TakeTheSpaceForm()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecDdl(executor, database, dbname,
            "CREATE TABLE t (id int64 PRIMARY KEY, a datetime DEFAULT('2012-12-31 12:36'), b datetime DEFAULT(TIMESTAMP '2012-12-31 12:36:00+00'), " +
            "CONSTRAINT recent CHECK (a >= '2012-01-01 00:00'))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id) VALUES (1)");

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SELECT a, b FROM t");
        Assert.AreEqual("2012-12-31T12:36:00.0000000Z", rows[0].Row["a"].IsoValue);
        Assert.AreEqual("2012-12-31T12:36:00.0000000Z", rows[0].Row["b"].IsoValue);

        Assert.ThrowsAsync<CamusDBException>(async () =>
            await ExecNonQuery(executor, database, dbname, "INSERT INTO t (id, a) VALUES (2, '2011-12-31 23:59')"));
    }

    /// <summary>
    /// A string argument of a date function takes the parse of a cast. Each form, and a bare date, gives
    /// the same result in <c>date_trunc</c>, <c>date_part</c>, <c>to_char</c> and <c>date_add</c> as the
    /// cast of the same text does, with and without a zone argument.
    /// </summary>
    [Test]
    public async Task EveryForm_InTheDateFunctions_AgreesWithTheCast()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<(string text, DateTime utc)> forms = AllForms();
        forms.Add(("2012-12-31", Day));

        (string label, string call)[] calls =
        [
            ("date_trunc day", "date_trunc('day', {0})"),
            ("date_trunc hour in a zone", "date_trunc('hour', {0}, 'America/Bogota')"),
            ("date_part hour", "date_part('hour', {0})"),
            ("date_part day in a zone", "date_part('day', {0}, 'Asia/Kolkata')"),
            ("EXTRACT epoch", "EXTRACT(epoch FROM {0})"),
            ("to_char", "to_char({0}, 'YYYY-MM-DD HH24:MI:SS.US')"),
            ("to_char in a zone", "to_char({0}, 'YYYY-MM-DD HH24:MI:SS.US OF', 'Asia/Kolkata')"),
            ("date_add", "date_add({0}, 0, 'day')"),
        ];

        string select = "SELECT " + string.Join(", ", calls.Select(c => string.Format(CultureInfo.InvariantCulture, c.call, "'{0}'")
            + ", " + string.Format(CultureInfo.InvariantCulture, c.call, "CAST('{0}' AS datetime)")));

        List<string> failures = [];

        foreach ((string text, DateTime utc) in forms)
        {
            List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, string.Format(CultureInfo.InvariantCulture, select, text));
            IReadOnlyDictionary<string, ColumnValue> row = rows[0].Row;

            for (int i = 0; i < calls.Length; i++)
            {
                ColumnValue fromText = row[(2 * i).ToString(CultureInfo.InvariantCulture)];
                ColumnValue fromCast = row[(2 * i + 1).ToString(CultureInfo.InvariantCulture)];

                if (fromText.Type != fromCast.Type || fromText.CompareTo(fromCast) != 0)
                    failures.Add($"{calls[i].label} of '{text}' gave {Show(fromText)}, the cast gave {Show(fromCast)}");
            }

            if (row["14"].IsoValue != Iso(utc))
                failures.Add($"date_add of '{text}' gave {row["14"].IsoValue}, expected {Iso(utc)}");

            if (row["4"].LongValue != utc.Hour)
                failures.Add($"date_part hour of '{text}' gave {row["4"].LongValue}, expected {utc.Hour}");
        }

        Assert.That(failures, Is.Empty, string.Join("\n", failures));

        static string Show(ColumnValue value) => $"{value.Type} {value.IsoValue ?? value.StrValue ?? value.LongValue.ToString(CultureInfo.InvariantCulture)}";
    }

    /// <summary>
    /// Text that a cast refuses is refused by a date function too. The forms with a '.' and no fraction
    /// digits were taken by the date functions before they shared the parse of a cast.
    /// </summary>
    [TestCase("2012-12-31 12:36:00.Z")]
    [TestCase("2012-12-31T12:36:00.Z")]
    [TestCase("2012-12-31T12:36:00.+05:00")]
    [TestCase("2012-12-31 24:00")]
    [TestCase("2012-02-30 12:36")]
    [TestCase("2012-12-31 12:36:00 Z")]
    [TestCase("2012-12-31t12:36")]
    [TestCase("2012-12-31Z")]
    public async Task RefusedText_IsRefusedByTheDateFunctions(string text)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        foreach (string call in new[]
                 {
                     $"CAST('{text}' AS datetime)",
                     $"date_trunc('day', '{text}')",
                     $"date_part('hour', '{text}')",
                     $"to_char('{text}', 'YYYY')",
                 })
        {
            CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () =>
                await ExecQuery(executor, database, dbname, $"SELECT {call}"))!;
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, call);
        }
    }

    /// <summary>
    /// The statements of the report: text with a space and a 'Z' gives the value of the text with a 'T',
    /// and text with no zone is UTC.
    /// </summary>
    [Test]
    public async Task SpaceForm_InDateTruncAndDatePart()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
            "SELECT date_trunc('day', '2026-11-29 03:30:00Z'), date_trunc('day', '2026-11-29T03:30:00Z'), " +
            "date_part('hour', '2026-11-29 03:30:00Z'), date_trunc('day', '2026-11-29 03:30:00'), " +
            "date_trunc('day', TIMESTAMP '2026-11-29 03:30:00Z'), date_trunc('day', '2026-11-29 03:30'), " +
            "date_part('hour', '2026-03-15 20:10', 'Asia/Kolkata'), date_part('hour', '2026-03-15 20:10+05:30', 'Asia/Kolkata')");

        IReadOnlyDictionary<string, ColumnValue> row = rows[0].Row;
        Assert.AreEqual("2026-11-29T00:00:00.0000000Z", row["0"].IsoValue);
        Assert.AreEqual("2026-11-29T00:00:00.0000000Z", row["1"].IsoValue);
        Assert.AreEqual(3, row["2"].LongValue);
        Assert.AreEqual("2026-11-29T00:00:00.0000000Z", row["3"].IsoValue);
        Assert.AreEqual("2026-11-29T00:00:00.0000000Z", row["4"].IsoValue);
        Assert.AreEqual("2026-11-29T00:00:00.0000000Z", row["5"].IsoValue);

        // The zone argument does not change how the text is read: text with no zone is UTC.
        Assert.AreEqual(1, row["6"].LongValue);
        Assert.AreEqual(20, row["7"].LongValue);
    }

    /// <summary>
    /// Forms the parse took before it took the space form, beyond the documented ones. Stored text and
    /// client code can depend on them.
    /// </summary>
    [TestCase("2012-12-31", "2012-12-31T00:00:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00z", "2012-12-31T12:36:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00GMT", "2012-12-31T12:36:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00gmt", "2012-12-31T12:36:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00+5:30", "2012-12-31T07:06:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00-00:00", "2012-12-31T12:36:00.0000000Z")]
    [TestCase("2012-12-31T12:36:00-14:00", "2013-01-01T02:36:00.0000000Z")]
    [TestCase("0001-01-01T00:00:00Z", "0001-01-01T00:00:00.0000000Z")]
    [TestCase("9999-12-31T23:59:59.9999999Z", "9999-12-31T23:59:59.9999999Z")]
    [TestCase("2024-02-29 00:00", "2024-02-29T00:00:00.0000000Z")]
    public void AcceptedText_GivesTheInstant(string text, string expected)
    {
        Assert.IsTrue(CastScalarFunctions.TryParseTemporalText(text, ColumnType.DateTime, out ColumnValue value), text);
        Assert.AreEqual(ColumnType.DateTime, value.Type);
        Assert.AreEqual(expected, value.IsoValue);
    }

    [TestCase("")]
    [TestCase("2012-12-3")]
    [TestCase("2012-12-31T")]
    [TestCase("2012-12-31 ")]
    [TestCase(" 2012-12-31")]
    [TestCase("2012-12-31Z")]
    [TestCase("2012-12-31+00")]
    [TestCase("2012-12-31  12:36")]
    [TestCase("2012-12-31_12:36")]
    [TestCase("2012-12-31t12:36")]
    [TestCase("2012-12-31 12")]
    [TestCase("2012-12-31 12:")]
    [TestCase("2012-12-31 12:3")]
    [TestCase("2012-12-31 2:36")]
    [TestCase("2012-12-31 12:36:")]
    [TestCase("2012-12-31 12:36:0")]
    [TestCase("2012-12-31 12:36.5")]
    [TestCase("2012-12-31 12:36:00.")]
    [TestCase("2012-12-31 12:36:00.Z")]
    [TestCase("2012-12-31 12:36:00,5")]
    [TestCase("2012-12-31 12:36:00.12345678")]
    [TestCase("2012-12-31 12:36:00 ")]
    [TestCase("2012-12-31 12:36:00 Z")]
    [TestCase("2012-12-31 12:36:00Z ")]
    [TestCase("2012-12-31 12:36:00ZZ")]
    [TestCase("2012-12-31 12:36:00UTC")]
    [TestCase("2012-12-31 12:36:00+")]
    [TestCase("2012-12-31 12:36:00+05:")]
    [TestCase("2012-12-31 12:36:00+05:3")]
    [TestCase("2012-12-31 12:36:00+05:60")]
    [TestCase("2012-12-31 12:36:00+05:30:00")]
    [TestCase("2012-12-31 12:36:00+14:01")]
    [TestCase("2012-12-31 12:36:00-15")]
    [TestCase("2012-12-31 12:36:00+٠٥")]
    [TestCase("٢٠١٢-12-31 12:36:00")]
    [TestCase("2012-12-31 24:00")]
    [TestCase("2012-12-31 12:60")]
    [TestCase("2012-02-30 12:36")]
    [TestCase("0000-01-01 00:00")]
    [TestCase("0001-01-01 00:00+01")]
    [TestCase("9999-12-31 23:59-01")]
    public void RefusedText_HasNoValue(string text)
    {
        Assert.IsFalse(CastScalarFunctions.TryParseTemporalText(text, ColumnType.DateTime, out ColumnValue value), text);
        Assert.AreEqual(ColumnType.Null, value.Type);
    }

    /// <summary>A date takes only the date form. Text with a time is refused, not cut to its day.</summary>
    [TestCase("2012-12-31 12:36:00")]
    [TestCase("2012-12-31 00:00")]
    [TestCase("2012-12-31T00:00:00Z")]
    public void DateTarget_RefusesATime(string text)
    {
        Assert.IsFalse(CastScalarFunctions.TryParseTemporalText(text, ColumnType.Date, out _), text);
        Assert.IsTrue(CastScalarFunctions.TryParseTemporalText(text[..10], ColumnType.Date, out ColumnValue value), text);
        Assert.AreEqual("2012-12-31", value.IsoValue);
    }
}
