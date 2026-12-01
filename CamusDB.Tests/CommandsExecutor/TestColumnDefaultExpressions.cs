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
/// A column <c>DEFAULT ( … )</c> takes any expression inside its parentheses, as PostgreSQL does. A
/// deterministic expression is evaluated once, when the DDL runs, and the column stores its value. A
/// volatile call must be the whole default, so that the insert path can call it for each row. An
/// expression that reads a column, runs a subquery or a window function, or takes a parameter is
/// refused with a message that names the rule. These forms used to fail in the parser with
/// "unexpected TADD, expecting RPAREN", which did not name the rule.
/// </summary>
public sealed class TestColumnDefaultExpressions : SharedNodeBaseTest
{
    private static async Task Ddl(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task Write(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<IReadOnlyDictionary<string, ColumnValue>>> Rows(
        DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        List<IReadOnlyDictionary<string, ColumnValue>> rows = (await cursor.ToListAsync()).Select(r => r.Row).ToList();
        await database.Transactions.CommitAsync(tx);
        return rows;
    }

    private async Task<CamusDBException> CreateTableFails(string columnDefinition)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        return Assert.ThrowsAsync<CamusDBException>(async () =>
            await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, " + columnDefinition + ")"))!;
    }

    [Test]
    public async Task DeterministicExpressionDefaultsAreEvaluatedOnce()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, " +
            "a INT64 DEFAULT (1 + 2), " +
            "b STRING DEFAULT (upper('a') || 'b'), " +
            "c INT64 DEFAULT (abs(1 + 2) * 10), " +
            "d INT64 DEFAULT (-5), " +
            "e FLOAT64 DEFAULT (2.5 * 2), " +
            "f BOOL DEFAULT (1 < 2), " +
            "g STRING DEFAULT (CASE WHEN 1 > 0 THEN 'y' ELSE 'n' END), " +
            "h INT64 DEFAULT ((7))" +
            ")");

        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1)");
        await Write(database, executor, dbname, "INSERT INTO t (id, a) VALUES (2, DEFAULT)");

        List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname,
            "SELECT id, a, b, c, d, e, f, g, h FROM t ORDER BY id");

        Assert.AreEqual(2, rows.Count);

        foreach (IReadOnlyDictionary<string, ColumnValue> row in rows)
        {
            Assert.AreEqual(3L, row["a"].LongValue, "DEFAULT (1 + 2)");
            Assert.AreEqual("Ab", row["b"].StrValue, "DEFAULT (upper('a') || 'b')");
            Assert.AreEqual(30L, row["c"].LongValue, "DEFAULT (abs(1 + 2) * 10)");
            Assert.AreEqual(-5L, row["d"].LongValue, "DEFAULT (-5)");
            Assert.AreEqual(5.0, row["e"].FloatValue, "DEFAULT (2.5 * 2)");
            Assert.AreEqual(true, row["f"].BoolValue, "DEFAULT (1 < 2)");
            Assert.AreEqual("y", row["g"].StrValue, "DEFAULT (CASE …)");
            Assert.AreEqual(7L, row["h"].LongValue, "DEFAULT ((7))");
        }
    }

    /// <summary>
    /// The column stores the value of a deterministic default, so SHOW CREATE TABLE (and a logical
    /// dump, which replays it) shows that value.
    /// </summary>
    [Test]
    public async Task ShowCreateTableShowsTheEvaluatedValue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, a INT64 DEFAULT (1 + 2), b STRING DEFAULT (upper('a') || 'b'))");

        string shown = (await Rows(database, executor, dbname, "SHOW CREATE TABLE t")).Single()["Create Table"].StrValue!;

        StringAssert.Contains("`a` INT64 NULL DEFAULT(3)", shown);
        StringAssert.Contains("`b` STRING NULL DEFAULT('Ab')", shown);
    }

    [Test]
    public async Task AddColumnWithAnExpressionDefaultFillsExistingRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY)");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1), (2)");

        await Ddl(database, executor, dbname, "ALTER TABLE t ADD COLUMN n INT64 NOT NULL DEFAULT (40 + 2)");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (3)");

        List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname, "SELECT id, n FROM t ORDER BY id");

        Assert.AreEqual(3, rows.Count);
        CollectionAssert.AreEqual(new[] { 42L, 42L, 42L }, rows.Select(r => r["n"].LongValue));
    }

    [TestCase("r INT64 DEFAULT (random() * 10)")]
    [TestCase("r FLOAT64 DEFAULT (round(random()))")]
    [TestCase("r DATETIME DEFAULT (now() + INTERVAL '1 day')")]
    [TestCase("r STRING DEFAULT (gen_uuid_v7()::string || '-x')")]
    public async Task VolatileCallInsideAnExpressionStatesTheVolatileDefaultRule(string columnDefinition)
    {
        CamusDBException ex = await CreateTableFails(columnDefinition);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, ex.Message);
        StringAssert.Contains("volatile function default must be one zero-argument function call and nothing else", ex.Message);
    }

    [TestCase("r INT64 DEFAULT (id + 1)", "cannot reference a column ('id')")]
    [TestCase("r INT64 DEFAULT (abs(id))", "cannot reference a column ('id')")]
    [TestCase("r INT64 DEFAULT (other)", "cannot reference a column ('other')")]
    [TestCase("r INT64 DEFAULT ((SELECT 1))", "cannot contain a subquery")]
    [TestCase("r INT64 DEFAULT (1 + (SELECT 1))", "cannot contain a subquery")]
    [TestCase("r BOOL DEFAULT (EXISTS (SELECT 1))", "cannot contain a subquery")]
    [TestCase("r BOOL DEFAULT (1 IN (SELECT 1))", "cannot contain a subquery")]
    [TestCase("r INT64 DEFAULT (row_number() OVER ())", "cannot contain a window function")]
    [TestCase("r INT64 DEFAULT (@p + 1)", "cannot contain a parameter (@p)")]
    [TestCase("r INT64 DEFAULT (max(1) + 1)", "cannot contain an aggregate function")]
    [TestCase("r STRING DEFAULT (current_user())", "Function 'current_user' cannot be used as a column default")]
    [TestCase("r DATETIME DEFAULT (CURRENT_TIMESTAMP)", "cannot reference a column ('CURRENT_TIMESTAMP')")]
    [TestCase("r INT64 DEFAULT (1 / 0)", "Division by zero")]
    public async Task ExpressionThatNeedsAStatementIsRefusedByName(string columnDefinition, string expected)
    {
        CamusDBException ex = await CreateTableFails(columnDefinition);

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, ex.Code, ex.Message);
        StringAssert.Contains(expected, ex.Message);
    }

    [Test]
    public async Task RefusedDefaultLeavesNoTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Assert.ThrowsAsync<CamusDBException>(async () =>
            await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, r INT64 DEFAULT (random() * 10))"));

        // The name is free, so the corrected statement succeeds.
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, r FLOAT64 DEFAULT (random()))");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1)");

        List<IReadOnlyDictionary<string, ColumnValue>> rows = await Rows(database, executor, dbname, "SELECT r FROM t");
        Assert.AreEqual(ColumnType.Float64, rows.Single()["r"].Type);
    }
}
