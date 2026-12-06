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
/// The SQL-standard <c>TRIM([BOTH | LEADING | TRAILING] [characters] FROM value)</c> form. It runs as
/// <c>trim</c>, <c>ltrim</c> or <c>rtrim</c>, so each case is compared with the call form. Every case goes
/// through SQL, so the lexer, the parser, the function registry and the evaluator are all on the path.
/// The words BOTH, LEADING and TRAILING are not reserved, so the tests also check that columns with
/// those names keep working inside and outside TRIM.
/// </summary>
public sealed class TestTrimStandardForm : SharedNodeBaseTest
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

    private static async Task<ColumnValue> Scalar(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string expression)
    {
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SELECT " + expression);
        Assert.AreEqual(1, rows.Count, expression);
        return rows[0].Row["0"];
    }

    private static async Task<CamusDBException> AssertThrows(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: sql, parameters: null);
        return Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            await cursor.ToListAsync();
        })!;
    }

    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor)> SetupWords()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        // Columns named after the three sides: the words are not reserved.
        await ExecDdl(executor, database, dbname,
            "CREATE TABLE words (id int64 PRIMARY KEY, w string, pad string, both string, leading string, trailing string)");
        await ExecNonQuery(executor, database, dbname,
            "INSERT INTO words (id, w, pad, both, leading, trailing) VALUES " +
            "(1, 'xxaxx', 'x', ' b ', ' l ', ' t '), (2, '--b--', '-', 'xbx', 'xlx', 'xtx')");

        return (dbname, database, executor);
    }

    [TestCase("TRIM(BOTH 'x' FROM 'xxaxx')", "a")]
    [TestCase("TRIM(LEADING 'x' FROM 'xxaxx')", "axx")]
    [TestCase("TRIM(TRAILING 'x' FROM 'xxaxx')", "xxa")]
    [TestCase("TRIM('x' FROM 'xxaxx')", "a")]
    [TestCase("TRIM(BOTH 'xy' FROM 'yxaxy')", "a")]
    [TestCase("TRIM(BOTH FROM '  a  ')", "a")]
    [TestCase("TRIM(LEADING FROM '  a  ')", "a  ")]
    [TestCase("TRIM(TRAILING FROM '  a  ')", "  a")]
    [TestCase("TRIM(FROM '  a  ')", "a")]
    // Any case, any spacing, and a line break between the words.
    [TestCase("trim(leading 'x' from 'xxaxx')", "axx")]
    [TestCase("Trim ( Trailing 'x' From 'xxaxx' )", "xxa")]
    [TestCase("TRIM(\nBOTH\n'x'\nFROM 'xxaxx')", "a")]
    [TestCase("TRIM(BOTH'x' FROM 'xxaxx')", "a")]
    // Double quotes are string literals too.
    [TestCase("TRIM(BOTH \"x\" FROM 'xxaxx')", "a")]
    // The characters and the value are full expressions.
    [TestCase("TRIM(BOTH 'x' || 'y' FROM 'xyaxy')", "a")]
    [TestCase("TRIM(LEADING ('x') FROM 'xxaxx')", "axx")]
    [TestCase("TRIM(BOTH lower('X') FROM upper('xxaxx'))", "XXAXX")]
    [TestCase("TRIM(BOTH 'x' FROM concat('xx', 'a', 'xx'))", "a")]
    [TestCase("upper(TRIM(BOTH 'x' FROM 'xxaxx'))", "A")]
    // An empty set leaves the value unchanged, as trim(s, '') does.
    [TestCase("TRIM(BOTH '' FROM 'xxaxx')", "xxaxx")]
    public async Task StandardForm_MatchesTheCallForm(string expression, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        ColumnValue value = await Scalar(executor, database, dbname, expression);

        Assert.AreEqual(ColumnType.String, value.Type, expression);
        Assert.AreEqual(expected, value.StrValue, expression);
    }

    [Test]
    public async Task StandardForm_NullOperand_ReturnsNull()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Assert.AreEqual(ColumnType.Null, (await Scalar(executor, database, dbname, "TRIM(BOTH 'x' FROM NULL)")).Type);
        Assert.AreEqual(ColumnType.Null, (await Scalar(executor, database, dbname, "TRIM(LEADING NULL FROM 'xxaxx')")).Type);
    }

    [Test]
    public async Task StandardForm_OnBytes_UsesTheBytesTrims()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Assert.AreEqual("41", (await Scalar(executor, database, dbname, "encode(TRIM(BOTH X'00' FROM X'00410000'), 'hex')")).StrValue);
        Assert.AreEqual("410000", (await Scalar(executor, database, dbname, "encode(TRIM(LEADING X'00' FROM X'00410000'), 'hex')")).StrValue);
        Assert.AreEqual("0041", (await Scalar(executor, database, dbname, "encode(TRIM(TRAILING FROM X'00410000'), 'hex')")).StrValue);
    }

    [Test]
    public async Task StandardForm_TakesColumnsAndParameters()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupWords();

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
            "SELECT TRIM(BOTH pad FROM w) AS b, TRIM(LEADING pad FROM w) AS l, TRIM(pad FROM w) AS p FROM words ORDER BY id");

        CollectionAssert.AreEqual(new[] { "a", "b" }, rows.Select(r => r.Row["b"].StrValue).ToArray());
        CollectionAssert.AreEqual(new[] { "axx", "b--" }, rows.Select(r => r.Row["l"].StrValue).ToArray());
        CollectionAssert.AreEqual(new[] { "a", "b" }, rows.Select(r => r.Row["p"].StrValue).ToArray());

        Dictionary<string, ColumnValue> parameters = new() { { "@chars", new ColumnValue(ColumnType.String, "x") } };

        rows = await ExecQuery(executor, database, dbname,
            "SELECT TRIM(TRAILING @chars FROM w) AS t, TRIM(@chars FROM w) AS p FROM words WHERE id = 1", parameters);

        Assert.AreEqual("xxa", rows[0].Row["t"].StrValue);
        Assert.AreEqual("a", rows[0].Row["p"].StrValue);
    }

    [Test]
    public async Task StandardForm_InWhereAndOrderBy()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupWords();

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
            "SELECT id FROM words WHERE TRIM(BOTH pad FROM w) = 'b' ORDER BY TRIM(LEADING pad FROM w)");

        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual(2L, rows[0].Row["id"].LongValue);
    }

    [Test]
    public async Task ColumnsNamedAfterTheSides_StillWork()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupWords();

        // Inside a trim call, as the one argument, as the value of the standard form, and in an expression.
        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname,
            "SELECT trim(both) AS a, trim(leading) AS b, trim(trailing, 'x') AS c, " +
            "TRIM(BOTH 'x' FROM leading) AS d, TRIM(LEADING FROM trailing) AS e, " +
            "trim(leading || 'x') AS f, trim(both, 'x') AS g FROM words ORDER BY id");

        Assert.AreEqual("b", rows[0].Row["a"].StrValue);
        Assert.AreEqual("l", rows[0].Row["b"].StrValue);
        Assert.AreEqual(" t ", rows[0].Row["c"].StrValue);
        Assert.AreEqual("l", rows[1].Row["d"].StrValue);
        Assert.AreEqual("t ", rows[0].Row["e"].StrValue);
        Assert.AreEqual("l x", rows[0].Row["f"].StrValue);
        Assert.AreEqual("b", rows[1].Row["g"].StrValue);

        // Outside trim the names are ordinary columns.
        rows = await ExecQuery(executor, database, dbname,
            "SELECT both, leading, trailing FROM words WHERE leading = 'xlx'");
        Assert.AreEqual(1, rows.Count);
        Assert.AreEqual("xbx", rows[0].Row["both"].StrValue);
    }

    [Test]
    public async Task StandardForm_ViewBody_RendersAsACallAndReadsBack()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await SetupWords();

        await ExecDdl(executor, database, dbname,
            "CREATE VIEW trimmed AS SELECT id, TRIM(LEADING pad FROM w) AS l, TRIM(TRAILING FROM both) AS t FROM words");

        List<QueryResultRow> shown = await ExecQuery(executor, database, dbname, "SHOW CREATE VIEW trimmed");
        string body = shown[0].Row["create view"].StrValue!;
        StringAssert.Contains("ltrim(w, pad)", body);
        StringAssert.Contains("rtrim(both)", body);

        List<QueryResultRow> rows = await ExecQuery(executor, database, dbname, "SELECT l, t FROM trimmed ORDER BY id");
        CollectionAssert.AreEqual(new[] { "axx", "b--" }, rows.Select(r => r.Row["l"].StrValue).ToArray());
        CollectionAssert.AreEqual(new[] { " b", "xbx" }, rows.Select(r => r.Row["t"].StrValue).ToArray());
    }

    [Test]
    public async Task StandardForm_CheckConstraint_IsEnforced()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await ExecDdl(executor, database, dbname,
            "CREATE TABLE codes (id int64 PRIMARY KEY, code string, CHECK (TRIM(LEADING '0' FROM code) <> ''))");
        await ExecNonQuery(executor, database, dbname, "INSERT INTO codes (id, code) VALUES (1, '007')");

        KvTransaction tx = await database.Transactions.BeginAsync();
        ExecuteSQLTicket ticket = new(txnState: tx, database: dbname, sql: "INSERT INTO codes (id, code) VALUES (2, '000')", parameters: null);
        Assert.ThrowsAsync<CamusDBException>(async () => await executor.ExecuteNonSQLQuery(ticket));
    }

    [TestCase("SELECT BOTH 'x'", "BOTH is valid only right after TRIM(", "trim(value, 'x')")]
    [TestCase("SELECT leading 'x'", "LEADING is valid only right after TRIM(", "ltrim(value, 'x')")]
    [TestCase("SELECT TRIM /* note */ (TRAILING 'x' FROM 'xxaxx')", "TRAILING is valid only right after TRIM(", "rtrim(value, 'x')")]
    public async Task SideWordOutsideTheForm_NamesTheForm(string sql, string message, string replacement)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CamusDBException ex = await AssertThrows(executor, database, dbname, sql);
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code, sql);
        StringAssert.Contains(message, ex.Message, sql);
        StringAssert.Contains(replacement, ex.Message, sql);
        StringAssert.DoesNotContain("column type", ex.Message, sql);
    }

    [Test]
    public async Task FromInsideAnotherFunction_NamesBothForms()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CamusDBException ex = await AssertThrows(executor, database, dbname, "SELECT upper('x' FROM 'xxaxx')");
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code);
        StringAssert.Contains("EXTRACT(field FROM value)", ex.Message);
        StringAssert.Contains("TRIM([BOTH | LEADING | TRAILING] [characters] FROM value)", ex.Message);
    }

    [TestCase("SELECT TRIM(BOTH 'x')")]
    [TestCase("SELECT TRIM(LEADING 'x' FROM)")]
    [TestCase("SELECT TRIM(BOTH 'x' FROM 'a', 'b')")]
    // The PostgreSQL form with the characters after a comma is not supported.
    [TestCase("SELECT TRIM(BOTH FROM 'xax', 'x')")]
    public async Task IncompleteForm_IsASyntaxError(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        CamusDBException ex = await AssertThrows(executor, database, dbname, sql);
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, ex.Code, sql);
    }

    [Test]
    public async Task TypedLiterals_StillParse()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Assert.AreEqual(ColumnType.Date, (await Scalar(executor, database, dbname, "DATE '2026-01-01'")).Type);
        Assert.AreEqual(ColumnType.Jsonb, (await Scalar(executor, database, dbname, "JSONB '{\"a\": 1}'")).Type);

        CamusDBException ex = await AssertThrows(executor, database, dbname, "SELECT FOO 'x'");
        StringAssert.Contains("'FOO' is not a column type", ex.Message);
    }
}
