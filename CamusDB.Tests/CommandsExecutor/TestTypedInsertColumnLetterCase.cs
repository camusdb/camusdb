/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The typed row insert (REST <c>/insert</c>, gRPC <c>InsertRow</c>) matches a key of the row to its column
/// without letter case, for the stored value and for every rule of the table. The transports send a
/// case-sensitive dictionary. On a table with no default, a key in another letter case lost its value with a
/// success result, and a CHECK that wrote a column in another letter case than the table did not see the value.
/// Every row here is a case-sensitive dictionary, as the transports build it.
/// </summary>
internal sealed class TestTypedInsertColumnLetterCase : BaseTest
{
    private static ColumnValue Int(long value) => new(ColumnType.Integer64, value);

    private static ColumnValue Text(string value) => new(ColumnType.String, value);

    private static async Task Ddl(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static Task<int> Insert(DatabaseDescriptor database, CommandExecutor executor, string dbname, Dictionary<string, ColumnValue> row) =>
        InsertRows(database, executor, dbname, [row]);

    private static async Task<int> InsertRows(DatabaseDescriptor database, CommandExecutor executor, string dbname, List<Dictionary<string, ColumnValue>> rows)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            int inserted = (await executor.Insert(new InsertTicket(tx, dbname, "t", rows))).InsertedRows;
            await database.Transactions.CommitAsync(tx);
            return inserted;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task<List<Dictionary<string, ColumnValue>>> Rows(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
            return (await cursor.ToListAsync()).Select(r => r.Row.ToDictionary(c => c.Key, c => c.Value)).ToList();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static CamusDBException Refused(Func<Task> act) => Assert.ThrowsAsync<CamusDBException>(async () => await act())!;

    [TestCase("id INT64 PRIMARY KEY, someValue INT64", TestName = "{m}(no default)")]
    [TestCase("id INT64 PRIMARY KEY, someValue INT64 NOT NULL", TestName = "{m}(not null)")]
    [TestCase("id INT64 PRIMARY KEY, someValue INT64 UNIQUE", TestName = "{m}(unique)")]
    [TestCase("id INT64 PRIMARY KEY, someValue INT64, q INT64 DEFAULT (7)", TestName = "{m}(default)")]
    [TestCase("id INT64 PRIMARY KEY, someValue INT64, CHECK (someValue > 0)", TestName = "{m}(check)")]
    [TestCase("id INT64 PRIMARY KEY, someValue INT64, CHECK (SOMEVALUE > 0)", TestName = "{m}(check in another letter case)")]
    public async Task AValueReachesItsColumn(string columns)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t ({columns})");

        int inserted = await InsertRows(database, executor, dbname,
        [
            new() { ["id"] = Int(1), ["someValue"] = Int(41) },
            new() { ["id"] = Int(2), ["SOMEVALUE"] = Int(42) },
            new() { ["ID"] = Int(3), ["somevalue"] = Int(43) },
        ]);

        Assert.AreEqual(3, inserted);
        CollectionAssert.AreEqual(
            new[] { (1L, 41L), (2L, 42L), (3L, 43L) },
            (await Rows(database, executor, dbname, "SELECT id, someValue FROM t ORDER BY id")).Select(r => (r["id"].LongValue, r["someValue"].LongValue)));
    }

    /// <summary>
    /// The keys of the row have the spelling of the table here, and the condition does not. The row was
    /// accepted, because the condition did not find the value and read NULL.
    /// </summary>
    [TestCase("v > 0", "v")]
    [TestCase("v > 0", "V")]
    [TestCase("V > 0", "v")]
    [TestCase("V > 0", "V")]
    public async Task ACheckSeesTheValue(string condition, string key)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, CHECK ({condition}))");

        CamusDBException error = Refused(() => Insert(database, executor, dbname, new() { ["id"] = Int(1), [key] = Int(-1) }));

        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, error.Code, error.Message);
        Assert.IsEmpty(await Rows(database, executor, dbname, "SELECT id FROM t"));
    }

    /// <summary>A column that the row leaves out is NULL in the condition, whatever its letter case there.</summary>
    [Test]
    public async Task ACheckReadsAnOmittedColumnAsNull()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, s STRING, CHECK (length(S) + V > 0))");

        Assert.AreEqual(1, await Insert(database, executor, dbname, new() { ["id"] = Int(1), ["v"] = Int(5) }));
    }

    [TestCase("S", "abcdef", CamusDBErrorCodes.ValueTooLong)]
    [TestCase("W", 99999L, CamusDBErrorCodes.IntegerValueOutOfRange)]
    [TestCase("PID", 9L, CamusDBErrorCodes.ForeignKeyViolation)]
    [TestCase("N", null, CamusDBErrorCodes.NotNullViolation)]
    [TestCase("U", 1L, CamusDBErrorCodes.DuplicateUniqueKeyValue)]
    [TestCase("U", "x", CamusDBErrorCodes.UnknownType)]
    public async Task EachRuleOfTheColumnApplies(string key, object? value, string code)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE p (id INT64 PRIMARY KEY)");
        await Ddl(database, executor, dbname,
            "CREATE TABLE t (id INT64 PRIMARY KEY, s STRING(3), w SMALLINT, pid INT64, n INT64 NOT NULL, u INT64 UNIQUE, FOREIGN KEY (pid) REFERENCES p (id))");
        await Insert(database, executor, dbname, new() { ["id"] = Int(1), ["n"] = Int(1), ["u"] = Int(1) });

        Dictionary<string, ColumnValue> row = new() { ["ID"] = Int(2) };
        if (key != "N")
            row["N"] = Int(1);
        row[key] = value switch { long number => Int(number), string text => Text(text), _ => ColumnValue.Null };

        CamusDBException error = Refused(() => Insert(database, executor, dbname, row));

        Assert.AreEqual(code, error.Code, error.Message);
        Assert.AreEqual(1, (await Rows(database, executor, dbname, "SELECT id FROM t")).Count);
    }

    /// <summary>The index entries and the statistics come from the same row as the stored value.</summary>
    [Test]
    public async Task TheIndexesAndTheStatisticsHoldTheValue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, s STRING)");
        await Ddl(database, executor, dbname, "CREATE INDEX iv ON t (v) INCLUDE (s)");
        await Ddl(database, executor, dbname, "CREATE INDEX lowered ON t (lower(s))");

        await Insert(database, executor, dbname, new() { ["ID"] = Int(1), ["V"] = Int(42), ["S"] = Text("AB") });

        Assert.AreEqual("AB", (await Rows(database, executor, dbname, "SELECT s FROM t@{FORCE_INDEX=iv} WHERE v = 42")).Single()["s"].StrValue);
        Assert.AreEqual(1L, (await Rows(database, executor, dbname, "SELECT id FROM t@{FORCE_INDEX=lowered} WHERE lower(s) = 'ab'")).Single()["id"].LongValue);

        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(dbname, "t"));
        Assert.AreEqual(1L, executor.Statistics.GetIndexEntryCount(database, table, "iv"));
        Assert.AreEqual(42L, executor.Statistics.GetColumnMinMax(database, table, "v")!.Max!.LongValue);
    }

    /// <summary>A typed update already stored the value; the range of the column in the statistics did not follow it.</summary>
    [TestCase("v")]
    [TestCase("V")]
    public async Task ATypedUpdateWidensTheRangeOfTheColumn(string key)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)");
        await Ddl(database, executor, dbname, "CREATE INDEX iv ON t (v)");
        await Insert(database, executor, dbname, new() { ["id"] = Int(1), ["v"] = Int(1) });

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.Update(new UpdateTicket(tx, dbname, "t", new() { [key] = Int(900) }, null, null, [new QueryFilter("id", "=", Int(1))], null, null));
        await database.Transactions.CommitAsync(tx);

        Assert.AreEqual(900L, (await Rows(database, executor, dbname, "SELECT v FROM t")).Single()["v"].LongValue);

        TableDescriptor table = await executor.OpenTable(new OpenTableTicket(dbname, "t"));
        Assert.AreEqual(900L, executor.Statistics.GetColumnMinMax(database, table, "v")!.Max!.LongValue);
    }

    /// <summary>A transport sends the same row again on a retry, so the insert must not change it.</summary>
    [TestCase("id INT64 PRIMARY KEY, v INT64")]
    [TestCase("id INT64 PRIMARY KEY, v INT64, q INT64 DEFAULT (7)")]
    public async Task TheRowOfTheCallerDoesNotChange(string columns)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t ({columns})");
        Dictionary<string, ColumnValue> row = new() { ["ID"] = Int(1), ["V"] = Int(42) };

        await Insert(database, executor, dbname, row);

        CollectionAssert.AreEqual(new[] { "ID", "V" }, row.Keys);
    }

    [TestCase("id INT64 PRIMARY KEY, v INT64")]
    [TestCase("id INT64 PRIMARY KEY, v INT64, q INT64 DEFAULT (7)")]
    public async Task ARepeatedOrUnknownColumnIsRefused(string columns)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t ({columns})");

        CamusDBException repeated = Refused(() => Insert(database, executor, dbname, new() { ["id"] = Int(1), ["v"] = Int(1), ["V"] = Int(2) }));
        Assert.AreEqual(CamusDBErrorCodes.DuplicateColumn, repeated.Code, repeated.Message);

        CamusDBException unknown = Refused(() => Insert(database, executor, dbname, new() { ["ID"] = Int(1), ["Nope"] = Int(1) }));
        Assert.AreEqual((CamusDBErrorCodes.UnknownColumn, "Unknown column 'Nope' in column list"), (unknown.Code, unknown.Message));
    }

    private async Task<InsertResponse> Post(CommandExecutor executor, string dbname, string values)
    {
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes($"{{\"databaseName\":\"{dbname}\",\"tableName\":\"t\",\"values\":{{{values}}}}}"));

        JsonResult result = await new InsertController(executor, new HttpTransactionCoordinator(executor), logger, Options)
            { ControllerContext = new ControllerContext { HttpContext = http } }.Insert();
        return (InsertResponse)result.Value!;
    }

    [Test]
    public async Task OverRest_AValueReachesItsColumn_AndACheckSeesIt()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v INT64, CHECK (V > 0))");

        InsertResponse stored = await Post(executor, dbname, "\"id\":{\"type\":2,\"longValue\":1},\"V\":{\"type\":2,\"longValue\":42}");
        Assert.AreEqual("ok", stored.Status, stored.Message);

        InsertResponse refused = await Post(executor, dbname, "\"id\":{\"type\":2,\"longValue\":2},\"v\":{\"type\":2,\"longValue\":-1}");
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, refused.Code, refused.Message);

        Dictionary<string, ColumnValue> row = (await Rows(database, executor, dbname, "SELECT id, v FROM t")).Single();
        Assert.AreEqual((1L, 42L), (row["id"].LongValue, row["v"].LongValue));
    }
}
