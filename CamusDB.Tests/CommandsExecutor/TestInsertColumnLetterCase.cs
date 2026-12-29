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
/// The column list of an <c>INSERT</c> finds its columns without letter case. The type conversion and the
/// default of a column must follow the same rule: a list in another letter case used to store NULL for
/// <c>DEFAULT</c>, wrong elements for an array, and refuse a value that needs a conversion.
/// </summary>
public sealed class TestInsertColumnLetterCase : SharedNodeBaseTest
{
    private static async Task Ddl(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<int> Write(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            int modified = (await executor.ExecuteNonSQLQuery(
                new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null))).ModifiedRows;
            await database.Transactions.CommitAsync(tx);
            return modified;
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

    private static string RefusalCode(System.Func<Task> act) =>
        Assert.ThrowsAsync<CamusDBException>(async () => await act())!.Code;

    /// <summary>Writes the same value with the column name in both letter cases and compares what the table holds.</summary>
    [TestCase("FLOAT64", "3")]
    [TestCase("FLOAT64", "'NaN'")]
    [TestCase("FLOAT32", "2.5")]
    [TestCase("NUMERIC", "4")]
    [TestCase("NUMERIC", "'1.5'")]
    [TestCase("DATE", "'2026-01-02'")]
    [TestCase("TIMESTAMP", "'2026-01-02'")]
    [TestCase("TIMESTAMP", "CAST('2026-01-02' AS DATE)")]
    [TestCase("UUID", "'018f3f1e-7c3a-7b1c-8d2e-0123456789ab'")]
    [TestCase("OID", "'0123456789abcdef01234567'")]
    [TestCase("BYTES", "'0x0102'")]
    [TestCase("JSONB", "'{\"a\": 1}'")]
    [TestCase("SMALLINT", "5")]
    [TestCase("array(FLOAT64)", "ARRAY[1, 2]")]
    [TestCase("array(FLOAT32)", "ARRAY[1, NULL]")]
    [TestCase("array(DATE)", "ARRAY['2026-01-02']")]
    [TestCase("array(UUID)", "ARRAY['018f3f1e-7c3a-7b1c-8d2e-0123456789ab']")]
    [TestCase("array(INT64)", "ARRAY[]")]
    public async Task AValueIsConvertedToTheTypeOfItsColumn(string type, string value)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t (id INT64 PRIMARY KEY, someValue {type})");

        await Write(database, executor, dbname, $"INSERT INTO t (id, someValue) VALUES (1, {value})");
        await Write(database, executor, dbname, $"INSERT INTO t (ID, SOMEVALUE) VALUES (2, {value})");
        await Write(database, executor, dbname, $"INSERT INTO t (Id, somevalue) SELECT 3, {value}");
        await Write(database, executor, dbname, $"UPSERT INTO t (ID, SomeValue) VALUES (4, {value})");

        List<IReadOnlyDictionary<string, ColumnValue>> rows =
            await Rows(database, executor, dbname, "SELECT id, someValue FROM t ORDER BY id");
        Assert.AreEqual(4, rows.Count);

        ColumnValue expected = rows[0]["someValue"];
        Assert.AreNotEqual(ColumnType.Null, expected.Type);

        for (int i = 1; i < rows.Count; i++)
        {
            Assert.AreEqual(expected.Type, rows[i]["someValue"].Type);
            Assert.AreEqual(0, expected.CompareTo(rows[i]["someValue"]), $"row {i + 1}: {rows[i]["someValue"]}");
        }
    }

    [Test]
    public async Task ArrayElementsKeepTheirValues()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, f array(FLOAT64), d array(DATE))");

        await Write(database, executor, dbname, "INSERT INTO t (id, F, D) VALUES (1, ARRAY[1, 2], ARRAY['2026-01-02'])");
        await Write(database, executor, dbname, "INSERT INTO t (id, F, D) SELECT 2, ARRAY[1, 2], ARRAY['2026-01-02']");

        List<IReadOnlyDictionary<string, ColumnValue>> rows =
            await Rows(database, executor, dbname, "SELECT f FROM t WHERE d[1] = '2026-01-02'");
        Assert.AreEqual(2, rows.Count, "the date in the array is the date of the statement");

        foreach (IReadOnlyDictionary<string, ColumnValue> row in rows)
            CollectionAssert.AreEqual(new[] { 1.0, 2.0 }, row["f"].ArrayValues!.Select(v => v.FloatValue));
    }

    /// <summary>Text that is not a date gives the error of the conversion, in either letter case.</summary>
    [Test]
    public async Task AValueThatDoesNotConvertGivesTheSameError()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, d DATE)");

        string expected = RefusalCode(() => Write(database, executor, dbname, "INSERT INTO t (id, d) VALUES (1, 'bad')"));

        Assert.AreEqual(expected, RefusalCode(() => Write(database, executor, dbname, "INSERT INTO t (id, D) VALUES (1, 'bad')")));
        Assert.AreEqual(expected, RefusalCode(() => Write(database, executor, dbname, "INSERT INTO t (id, D) SELECT 1, 'bad'")));
        Assert.AreEqual(CamusDBErrorCodes.UnknownType,
            RefusalCode(() => Write(database, executor, dbname, "INSERT INTO t (id, D) VALUES (1, 5)")));
    }

    [Test]
    public async Task DefaultGivesTheDefaultOfTheColumn()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, q INT64 NOT NULL DEFAULT (7), u STRING DEFAULT ('dflt'), " +
            "f FLOAT64 DEFAULT (1), at TIMESTAMP DEFAULT (now()), k OID DEFAULT (gen_id()))");

        await Write(database, executor, dbname,
            "INSERT INTO t (ID, Q, U, F, AT, K) VALUES (1, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT), (2, 5, 'x', 2, DEFAULT, DEFAULT)");
        await Write(database, executor, dbname, "UPSERT INTO t (ID, Q, U, F, AT, K) VALUES (3, DEFAULT, DEFAULT, DEFAULT, DEFAULT, DEFAULT)");
        await Write(database, executor, dbname,
            "INSERT INTO t (ID, Q, U) VALUES (4, DEFAULT, DEFAULT) ON CONFLICT (ID) DO UPDATE SET Q = excluded.Q + 1");
        await Write(database, executor, dbname,
            "INSERT INTO t (ID, Q, U) VALUES (4, DEFAULT, DEFAULT) ON CONFLICT (ID) DO UPDATE SET Q = excluded.Q + 1");

        List<IReadOnlyDictionary<string, ColumnValue>> rows =
            await Rows(database, executor, dbname, "SELECT id, q, u, f, at, k FROM t ORDER BY id");

        CollectionAssert.AreEqual(new long[] { 7, 5, 7, 8 }, rows.Select(r => r["q"].LongValue));
        CollectionAssert.AreEqual(new[] { "dflt", "x", "dflt", "dflt" }, rows.Select(r => r["u"].StrValue));
        CollectionAssert.AreEqual(new[] { 1.0, 2.0, 1.0, 1.0 }, rows.Select(r => r["f"].FloatValue));

        foreach (IReadOnlyDictionary<string, ColumnValue> row in rows)
            Assert.AreEqual(ColumnType.DateTime, row["at"].Type);

        Assert.AreEqual(4, rows.Select(r => r["k"].ToString()).Distinct().Count(), "each row takes its own generated id");
    }

    /// <summary>
    /// A listed column does not take its default, so it must not reserve a value of its sequence. The next
    /// default shows a reserved value that no row used as a gap.
    /// </summary>
    [Test]
    public async Task AListedSequenceColumnDrawsNoValue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE SEQUENCE order_no");
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, n INT64 DEFAULT (nextval('order_no')))");

        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (1)");
        await Write(database, executor, dbname, "INSERT INTO t (ID, N) VALUES (2, 100), (3, 101)");
        await Write(database, executor, dbname, "INSERT INTO t (ID, N) SELECT id + 10, n + 200 FROM t");
        await Write(database, executor, dbname, "INSERT INTO t (ID, N) VALUES (4, DEFAULT)");
        await Write(database, executor, dbname, "INSERT INTO t (id) VALUES (5)");

        Dictionary<long, long> n = (await Rows(database, executor, dbname, "SELECT id, n FROM t"))
            .ToDictionary(r => r["id"].LongValue, r => r["n"].LongValue);

        Assert.AreEqual(8, n.Count);
        Assert.AreEqual(1, n[1]);
        Assert.AreEqual(100, n[2]);
        Assert.AreEqual(201, n[11]);
        Assert.AreEqual(2, n[4], "DEFAULT takes the next value, because the listed values drew none");
        Assert.AreEqual(3, n[5]);
    }

    [Test]
    public async Task AnIdentityColumnFollowsItsRules()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE d (id INT64 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v INT64)");
        await Ddl(database, executor, dbname, "CREATE TABLE a (id INT64 GENERATED ALWAYS AS IDENTITY PRIMARY KEY, v INT64)");

        foreach (string table in new[] { "d", "a" })
        {
            await Write(database, executor, dbname, $"INSERT INTO {table} (ID, V) VALUES (DEFAULT, 1)");
            await Write(database, executor, dbname, $"INSERT INTO {table} (ID, V) OVERRIDING USER VALUE VALUES (70, 2)");
            await Write(database, executor, dbname, $"INSERT INTO {table} (ID, V) OVERRIDING USER VALUE VALUES (DEFAULT, 3)");
            await Write(database, executor, dbname, $"INSERT INTO {table} (ID, V) OVERRIDING USER VALUE SELECT 80, 4");
            await Write(database, executor, dbname, $"INSERT INTO {table} (ID, V) OVERRIDING SYSTEM VALUE VALUES (90, 5)");
            await Write(database, executor, dbname, $"INSERT INTO {table} (V) VALUES (6)");

            CollectionAssert.AreEqual(new long[] { 1, 2, 3, 4, 90, 5 },
                (await Rows(database, executor, dbname, $"SELECT id FROM {table} ORDER BY v")).Select(r => r["id"].LongValue), table);
        }

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput,
            RefusalCode(() => Write(database, executor, dbname, "INSERT INTO a (ID, V) VALUES (50, 7)")));
    }

    /// <summary>Two spellings of one column are one column, so a list with both is refused.</summary>
    [TestCase("INSERT INTO t (id, q, Q) VALUES (1, 2, 3)")]
    [TestCase("INSERT INTO t (id, q, Q) VALUES (1, DEFAULT, 3)")]
    [TestCase("INSERT INTO t (id, q, Q) SELECT 1, 2, 3")]
    public async Task OneColumnInTwoSpellingsIsRefused(string sql)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, q INT64 DEFAULT (7))");

        Assert.AreEqual(CamusDBErrorCodes.DuplicateColumn, RefusalCode(() => Write(database, executor, dbname, sql)));
        Assert.AreEqual(0, (await Rows(database, executor, dbname, "SELECT id FROM t")).Count);
    }
}
