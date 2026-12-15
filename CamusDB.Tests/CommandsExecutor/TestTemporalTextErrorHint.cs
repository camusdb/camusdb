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
/// The parse error for date and datetime text points at the fault. Text copied from a word processor
/// often holds an en dash (U+2013) in place of '-'; the two look the same in a terminal, so the error
/// names the first non-ASCII character, its code point and position, and the ASCII character to type
/// when there is a clear match. Text with the right form and a field out of range, such as
/// '2026-02-30', names that field instead of the expected form. CAST, a typed literal, a comparison
/// and an INSERT share one parse, so each must give the same message.
/// </summary>
public sealed class TestTemporalTextErrorHint : SharedNodeBaseTest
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
        _ = await executor.ExecuteNonSQLQuery(ticket);
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<string> QueryError(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            await cursor.ToListAsync();
        }, sql);

        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex!.Code, sql);
        return ex.Message;
    }

    private static async Task<string> NonQueryError(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);

        CamusDBException? ex = Assert.ThrowsAsync<CamusDBException>(async () =>
            await executor.ExecuteNonSQLQuery(ticket), sql);

        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex!.Code, sql);
        return ex.Message;
    }

    private const string EnDashHint = "contains the non-ASCII character '–' (U+2013) at position 5, type '-' in its place";

    private async Task<(string, DatabaseDescriptor, CommandExecutor)> CreateEmployees()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await ExecDdl(executor, database, dbname, "CREATE TABLE employees (id int64 PRIMARY KEY, name string, hired date, at datetime)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO employees VALUES (1, 'Ana', '2018-03-01', '2018-03-01T10:00:00Z')");
        return (dbname, database, executor);
    }

    [Test]
    public async Task Comparison_NamesTheEnDash()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateEmployees();

        string message = await QueryError(executor, database, dbname, """
            SELECT name,
              CASE WHEN DATE_TRUNC('year', at) <= '2019–01–01' THEN 'Veteran' ELSE 'Recent' END AS tenure_group
            FROM employees
            """);

        Assert.That(message, Does.Contain("Cannot compare a datetime with '2019–01–01'"));
        Assert.That(message, Does.Contain(EnDashHint));

        message = await QueryError(executor, database, dbname, "SELECT id FROM employees WHERE hired = '2019–01–01'");
        Assert.That(message, Does.Contain("Cannot compare a date with"));
        Assert.That(message, Does.Contain(EnDashHint));
    }

    [TestCase("SELECT CAST('2019–01–01' AS date)")]
    [TestCase("SELECT CAST('2019–01–01' AS datetime)")]
    [TestCase("SELECT DATE '2019–01–01'")]
    [TestCase("SELECT TIMESTAMP '2019–01–01T10:00:00Z'")]
    public async Task Cast_NamesTheEnDash(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Assert.That(await QueryError(executor, database, dbname, sql), Does.Contain(EnDashHint));
    }

    [Test]
    public async Task Insert_NamesTheEnDash()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateEmployees();

        string message = await NonQueryError(executor, database, dbname,
            "INSERT INTO employees VALUES (2, 'Luis', '2019–01–01', '2019-01-01T10:00:00Z')");

        Assert.That(message, Does.Contain(EnDashHint));
    }

    [Test]
    public async Task OtherLookalikes_NameTheAsciiCharacter()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // U+2212 minus sign in a date, and U+FF1A fullwidth colon in a time.
        Assert.That(await QueryError(executor, database, dbname, "SELECT DATE '2019−01-01'"),
            Does.Contain("'−' (U+2212) at position 5, type '-' in its place"));
        Assert.That(await QueryError(executor, database, dbname, "SELECT TIMESTAMP '2019-01-01T10：00:00Z'"),
            Does.Contain("'：' (U+FF1A) at position 14, type ':' in its place"));

        // U+00A0 no-break space between the date and the time, common in text copied from a web page.
        Assert.That(await QueryError(executor, database, dbname, "SELECT TIMESTAMP '2019-01-01\u00A010:00:00'"),
            Does.Contain("(U+00A0) at position 11, type ' ' in its place"));
    }

    [Test]
    public async Task UnmatchedNonAscii_NamesTheCharacterOnly()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        string message = await QueryError(executor, database, dbname, "SELECT DATE '2019-01-0é'");

        Assert.That(message, Does.Contain("contains the non-ASCII character 'é' (U+00E9) at position 10"));
        Assert.That(message, Does.Not.Contain("in its place"));
    }

    [Test]
    public async Task AsciiOnlyText_HasNoHint()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        string message = await QueryError(executor, database, dbname, "SELECT DATE '2026/02/03'");

        Assert.That(message, Does.Contain("expected yyyy-MM-dd"));
        Assert.That(message, Does.Not.Contain("non-ASCII"));
    }

    private const string DateTimeForm =
        "expected yyyy-MM-dd or yyyy-MM-dd HH:mm[:ss[.fffffff]], with a space or 'T' before the time and Z, " +
        "an offset such as +00 or -05:30, or no zone (UTC) after it";

    private const string February30 = "day 30 is out of range for February 2026, which has 28 days";

    [TestCase("SELECT DATE '2026-02-30'", February30)]
    [TestCase("SELECT CAST('2026-02-30' AS date)", February30)]
    [TestCase("SELECT DATE '2026-13-01'", "month 13 is out of range (1-12)")]
    [TestCase("SELECT DATE '2026-00-10'", "month 0 is out of range (1-12)")]
    [TestCase("SELECT DATE '2026-04-31'", "day 31 is out of range for April 2026, which has 30 days")]
    [TestCase("SELECT DATE '2026-04-00'", "day 0 is out of range for April 2026, which has 30 days")]
    [TestCase("SELECT DATE '2024-02-30'", "day 30 is out of range for February 2024, which has 29 days")]
    [TestCase("SELECT DATE '0000-01-01'", "year 0 is outside the years 1-9999")]
    [TestCase("SELECT DATETIME '2026-02-30T00:00:00Z'", February30)]
    [TestCase("SELECT TIMESTAMP '2026-02-30T00:00:00.123Z'", February30)]
    [TestCase("SELECT TIMESTAMP '2026-02-30T00:00:00+02:00'", February30)]
    [TestCase("SELECT CAST('2026-02-30' AS datetime)", February30)]
    [TestCase("SELECT TIMESTAMP '2026-02-30T00:00'", February30)]
    [TestCase("SELECT TIMESTAMP '2026-02-30 00:00:00'", February30)]
    [TestCase("SELECT TIMESTAMP '2026-02-30 00:00:00.25+00'", February30)]
    [TestCase("SELECT TIMESTAMP '2026-01-01T25:00:00Z'", "hour 25 is out of range (0-23)")]
    [TestCase("SELECT TIMESTAMP '2026-01-01 25:00'", "hour 25 is out of range (0-23)")]
    [TestCase("SELECT TIMESTAMP '2026-01-01 10:60'", "minute 60 is out of range (0-59)")]
    [TestCase("SELECT TIMESTAMP '2026-01-01T10:60:00Z'", "minute 60 is out of range (0-59)")]
    [TestCase("SELECT TIMESTAMP '2026-01-01T10:00:60'", "second 60 is out of range (0-59)")]
    [TestCase("SELECT TIMESTAMP '0001-01-01T00:00:00+01:00'", "the time zone offset moves the value outside the years 1-9999 in UTC")]
    public async Task WellFormedText_NamesTheFieldOutOfRange(string sql, string reason)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        string message = await QueryError(executor, database, dbname, sql);

        Assert.That(message, Does.Contain(reason));
        Assert.That(message, Does.Not.Contain("expected"));
    }

    [TestCase("SELECT DATE '2026/02/03'", "expected yyyy-MM-dd")]
    [TestCase("SELECT DATE '2026-2-03'", "expected yyyy-MM-dd")]
    [TestCase("SELECT DATE '2026-02-30T00:00:00Z'", "expected yyyy-MM-dd")]
    [TestCase("SELECT TIMESTAMP '2026-02-30T00'", DateTimeForm)]
    [TestCase("SELECT TIMESTAMP '2026-01-01  10:00'", DateTimeForm)]
    [TestCase("SELECT TIMESTAMP '2026-01-01T10:00:00+15:00'", DateTimeForm)]
    public async Task MalformedText_NamesTheExpectedForm(string sql, string reason)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        string message = await QueryError(executor, database, dbname, sql);

        Assert.That(message, Does.Contain(reason));
        Assert.That(message, Does.Not.Contain("out of range"));
    }

    [Test]
    public async Task Insert_NamesTheFieldOutOfRange()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateEmployees();

        string message = await NonQueryError(executor, database, dbname,
            "INSERT INTO employees VALUES (2, 'Luis', '2026-02-30', '2019-01-01T10:00:00Z')");
        Assert.That(message, Does.Contain(February30));

        message = await NonQueryError(executor, database, dbname,
            "INSERT INTO employees VALUES (2, 'Luis', '2019-01-01', '2019-01-01T24:00:00Z')");
        Assert.That(message, Does.Contain("hour 24 is out of range (0-23)"));
    }

    /// <summary>
    /// Hour 24 is out of range in every text form of a datetime. From .NET 11 the parse of the framework
    /// reads '24:00:00' as midnight of the next day, so these assertions fail on a net11.0 run
    /// (-p:CamusDBTestFramework=net11.0) if the engine does not refuse it. A minute or a second of 24
    /// is in range.
    /// </summary>
    [Test]
    public async Task HourTwentyFour_IsOutOfRangeInEveryForm()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateEmployees();

        foreach (string text in new[] { "2019-01-01T24:00:00Z", "2019-01-01T24:00:00.000Z", "2019-01-01T24:00:00+02:00", "2019-01-01T24:00:00",
                     "2019-01-01 24:00:00", "2019-01-01 24:00" })
        {
            string message = await QueryError(executor, database, dbname, $"SELECT CAST('{text}' AS datetime)");
            Assert.That(message, Does.Contain("hour 24 is out of range (0-23)"), text);

            message = await QueryError(executor, database, dbname, $"SELECT id FROM employees WHERE at = '{text}'");
            Assert.That(message, Does.Contain("hour 24 is out of range (0-23)"), text);
        }

        string function = await QueryError(executor, database, dbname, "SELECT date_add('2019-01-01T24:00:00Z', 1, 'day')");
        Assert.That(function, Does.Contain("2019-01-01T24:00:00Z"));

        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO employees VALUES (3, 'Eva', '2019-01-01', '2019-01-01T10:24:24Z')");
    }

    [Test]
    public async Task Comparison_NamesTheFieldOutOfRange()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateEmployees();

        string message = await QueryError(executor, database, dbname, "SELECT id FROM employees WHERE hired = '2026-02-30'");

        Assert.That(message, Does.Contain("Cannot compare a date with '2026-02-30': " + February30));
    }
}
