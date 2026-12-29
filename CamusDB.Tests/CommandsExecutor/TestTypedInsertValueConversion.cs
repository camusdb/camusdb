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
/// The typed row insert (REST <c>/insert</c>, gRPC <c>InsertRow</c>) converts a value to the type of its
/// column with the implicit conversions of SQL <c>INSERT</c>. Before, it converted nothing: a scalar of
/// another type was refused, and an array with another element type was stored as wrong bytes with a success
/// result, so the integers 1 and 2 in an <c>array(float64)</c> column became 5E-324 and 1E-323.
/// </summary>
internal sealed class TestTypedInsertValueConversion : BaseTest
{
    private static ColumnValue Int(long value) => new(ColumnType.Integer64, value);

    private static ColumnValue Float(double value) => new(ColumnType.Float64, value);

    private static ColumnValue Text(string value) => new(ColumnType.String, value);

    /// <summary>An array with no check of its elements, as the JSON constructor builds it.</summary>
    private static ColumnValue Array(ColumnType declared, params ColumnValue[] elements) =>
        new(ColumnType.Array, null, 0, 0, false, null, elements, declared);

    private static string Show(ColumnValue value) => value.Type switch
    {
        ColumnType.Null => "NULL",
        ColumnType.Array => $"ARRAY<{value.ArrayElementType}>[{string.Join(", ", value.ArrayValues!.Select(Show))}]",
        ColumnType.Bytes => "Bytes:" + Convert.ToHexString(value.BytesValue!),
        ColumnType.Jsonb => "Jsonb:" + Convert.ToHexString(value.BytesValue!),
        ColumnType.Float64 or ColumnType.Float32 => $"{value.Type}:{value.FloatValue:R}",
        _ => value.ToString()!,
    };

    private static async Task Ddl(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task Write(DatabaseDescriptor database, Func<KvTransaction, Task> write)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await write(tx);
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static Task Insert(DatabaseDescriptor database, CommandExecutor executor, string dbname, Dictionary<string, ColumnValue> row) =>
        Write(database, tx => executor.Insert(new InsertTicket(tx, dbname, "t", [row])));

    private static async Task<List<ColumnValue>> Values(DatabaseDescriptor database, CommandExecutor executor, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
            return (await cursor.ToListAsync()).Select(r => r.Row.Single().Value).ToList();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static CamusDBException Refused(Func<Task> act) => Assert.ThrowsAsync<CamusDBException>(async () => await act())!;

    private static IEnumerable<TestCaseData> Converted()
    {
        const string uuid = "0190b4a2-7b1c-7e3a-9c55-0123456789ab";
        const string oid = "507f1f77bcf86cd799439011";

        TestCaseData Case(string column, ColumnValue value, string stored, string name) =>
            new TestCaseData(column, value, stored).SetName("{m}(" + name + ")");

        yield return Case("FLOAT64", Int(3), "Float64:3", "integer to float64");
        yield return Case("FLOAT32", Float(2.5), "Float32:2.5", "float64 to float32");
        yield return Case("FLOAT64", Text("NaN"), "Float64:NaN", "string to float64");
        yield return Case("NUMERIC", Int(3), "ColumnValue(Numeric:3)", "integer to numeric");
        yield return Case("DATE", Text("2026-01-02"), "ColumnValue(Date:2026-01-02)", "string to date");
        yield return Case("UUID", Text(uuid), $"ColumnValue(Uuid:{uuid})", "string to uuid");
        yield return Case("OID", Text(oid), $"ColumnValue(Id:{oid})", "string to oid");
        yield return Case("BYTES", Text("0x0102"), "Bytes:0102", "string to bytes");
        yield return Case("JSONB", Text("[1]"), "Jsonb:", "string to jsonb");
        yield return Case("INT64", Int(3), "ColumnValue(Integer64:3)", "the type of the column");
        yield return Case("FLOAT64", ColumnValue.Null, "NULL", "null");

        yield return Case("array(float64)", Array(ColumnType.Integer64, Int(1), ColumnValue.Null, Int(2)), "ARRAY<Float64>[Float64:1, NULL, Float64:2]", "integer array to float64 array");
        yield return Case("array(date)", Array(ColumnType.String, Text("2026-01-02")), "ARRAY<Date>[ColumnValue(Date:2026-01-02)]", "string array to date array");
        yield return Case("array(float64)", Array(ColumnType.Null, Int(1), Float(2.5)), "ARRAY<Float64>[Float64:1, Float64:2.5]", "array with no declared type");
        yield return Case("array(float64)", Array(ColumnType.Float64, Float(2.5), Int(1)), "ARRAY<Float64>[Float64:2.5, Float64:1]", "array with a wrong declared type");
        yield return Case("array(int64)", Array(ColumnType.String), "ARRAY<Integer64>[]", "empty array");
        yield return Case("array(int64)", Array(ColumnType.String, ColumnValue.Null), "ARRAY<Integer64>[NULL]", "array of nulls");
    }

    /// <summary>The expected text is checked, and also that SQL INSERT stores the same value from a parameter.</summary>
    [TestCaseSource(nameof(Converted))]
    public async Task AValueIsConvertedAsInSqlInsert(string column, ColumnValue value, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t (id INT64 PRIMARY KEY, v {column})");

        await Insert(database, executor, dbname, new() { ["id"] = Int(1), ["v"] = value });
        await Write(database, tx => executor.ExecuteNonSQLQuery(
            new ExecuteSQLTicket(tx, dbname, "INSERT INTO t (id, v) VALUES (2, @v)", new() { ["@v"] = value })));

        List<ColumnValue> stored = await Values(database, executor, dbname, "SELECT v FROM t ORDER BY id");

        StringAssert.StartsWith(expected, Show(stored[0]));
        Assert.AreEqual(Show(stored[1]), Show(stored[0]), "SQL INSERT stores another value");
    }

    private static IEnumerable<TestCaseData> NotConverted()
    {
        TestCaseData Case(string column, ColumnValue value, string code, string message, string name) =>
            new TestCaseData(column, value, code, message).SetName("{m}(" + name + ")");

        yield return Case("INT64", Text("7"), CamusDBErrorCodes.UnknownType, "Type String cannot be assigned to v (Integer64)", "string to integer");
        yield return Case("INT64", Float(7), CamusDBErrorCodes.UnknownType, "Type Float64 cannot be assigned to v (Integer64)", "float64 to integer");
        yield return Case("DATE", Text("zzz"), CamusDBErrorCodes.InvalidInput, "cannot parse 'zzz' as date", "text that is no date");
        yield return Case("array(int64)", Array(ColumnType.String, Text("abc")), CamusDBErrorCodes.InvalidInput, "Array element at index 0 has type String but array element type is Integer64", "string array to integer array");
        yield return Case("array(int64)", Int(1), CamusDBErrorCodes.UnknownType, "Type Integer64 cannot be assigned to v (Array)", "scalar to array");
        yield return Case("array(int64)", Array(ColumnType.Integer64, Text("abc")), CamusDBErrorCodes.InvalidInput, "Array element at index 0 has type String but array element type is Integer64", "array with a wrong declared type");
        yield return Case("array(float64)", Array(ColumnType.String, Text("zzz")), CamusDBErrorCodes.InvalidInput, "zzz", "array element that is no number");
    }

    [TestCaseSource(nameof(NotConverted))]
    public async Task AValueWithNoConversionIsRefused_AndNoRowIsStored(string column, ColumnValue value, string code, string message)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, $"CREATE TABLE t (id INT64 PRIMARY KEY, v {column})");

        CamusDBException refused = Refused(() => Insert(database, executor, dbname, new() { ["id"] = Int(1), ["v"] = value }));

        Assert.AreEqual(code, refused.Code, refused.Message);
        StringAssert.Contains(message, refused.Message);
        Assert.IsEmpty(await Values(database, executor, dbname, "SELECT id FROM t"));
    }

    [Test]
    public async Task IndexesAndChecksUseTheConvertedValue()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, d DATE, f FLOAT64 UNIQUE, af array(float64), CHECK (d > '2026-01-01'))");
        await Ddl(database, executor, dbname, "CREATE INDEX covering ON t (d) INCLUDE (af)");

        await Insert(database, executor, dbname, new()
            { ["id"] = Int(1), ["d"] = Text("2026-01-02"), ["f"] = Int(3), ["af"] = Array(ColumnType.Integer64, Int(1)) });

        CamusDBException duplicate = Refused(() => Insert(database, executor, dbname, new() { ["id"] = Int(2), ["f"] = Float(3) }));
        Assert.AreEqual(CamusDBErrorCodes.DuplicateUniqueKeyValue, duplicate.Code, duplicate.Message);

        CamusDBException check = Refused(() => Insert(database, executor, dbname, new() { ["id"] = Int(3), ["d"] = Text("2025-01-01") }));
        Assert.AreEqual(CamusDBErrorCodes.CheckConstraintViolation, check.Code, check.Message);

        ColumnValue covered = (await Values(database, executor, dbname, "SELECT af FROM t@{FORCE_INDEX=covering} WHERE d = '2026-01-02'")).Single();
        Assert.AreEqual("ARRAY<Float64>[Float64:1]", Show(covered));
    }

    [Test]
    public async Task ARefusedValueUsesNoValueOfTheSequence()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, d DATE)");

        Refused(() => Insert(database, executor, dbname, new() { ["d"] = Text("zzz") }));
        await Insert(database, executor, dbname, new() { ["d"] = Text("2026-01-02") });

        Assert.AreEqual(1, (await Values(database, executor, dbname, "SELECT id FROM t")).Single().LongValue);
    }

    /// <summary>The transports send the row of the request again on a serializable retry.</summary>
    [Test]
    public async Task TheRowOfTheCallerKeepsItsValues()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, f FLOAT64)");
        ColumnValue three = Int(3);
        Dictionary<string, ColumnValue> row = new() { ["id"] = Int(1), ["f"] = three };

        await Insert(database, executor, dbname, row);

        Assert.AreSame(three, row["f"]);
    }

    [Test]
    public async Task ATypedUpdateConvertsAnArray_AndRefusesOneThatDoesNotConvert()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v array(float64))");
        await Insert(database, executor, dbname, new() { ["id"] = Int(1) });

        Task Update(ColumnValue value) => Write(database, tx => executor.Update(
            new UpdateTicket(tx, dbname, "t", new() { ["v"] = value }, null, null, [new QueryFilter("id", "=", Int(1))], null, null)));

        await Update(Array(ColumnType.Integer64, Int(1)));
        Assert.AreEqual("ARRAY<Float64>[Float64:1]", Show((await Values(database, executor, dbname, "SELECT v FROM t")).Single()));

        await Update(Array(ColumnType.Float64, Int(2)));
        Assert.AreEqual("ARRAY<Float64>[Float64:2]", Show((await Values(database, executor, dbname, "SELECT v FROM t")).Single()));

        CamusDBException refused = Refused(() => Update(Array(ColumnType.Float64, new ColumnValue(ColumnType.Bool, true))));
        Assert.AreEqual((CamusDBErrorCodes.InvalidInput, "Array element at index 0 has type Bool but array element type is Float64"), (refused.Code, refused.Message));
        Assert.AreEqual("ARRAY<Float64>[Float64:2]", Show((await Values(database, executor, dbname, "SELECT v FROM t")).Single()));
    }

    /// <summary>
    /// A table can already have a default with a wrong element, from a server without the check of the request.
    /// The table must still open, and a row that takes the default gets the converted array. No statement
    /// changes the default of a column, so a refusal would leave no way to use it.
    /// </summary>
    [Test]
    public async Task AStoredDefaultWithAWrongElement_KeepsTheTableOpen_AndIsConverted()
    {
        (string dbname, _, CommandExecutor executor) = await CreateDatabase();
        await executor.CreateTable(new CreateTableTicket(dbname, "t",
            [
                new ColumnInfo("id", ColumnType.Integer64),
                new ColumnInfo("v", ColumnType.Array, defaultValue: Array(ColumnType.Float64, Int(7)), arrayElementType: ColumnType.Float64),
            ],
            [new ConstraintInfo(ConstraintType.PrimaryKey, "~pk", [new ColumnIndexInfo("id", OrderType.Ascending)])],
            ifNotExists: false));

        await executor.CloseDatabase(new CloseDatabaseTicket(dbname));
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);

        await Insert(database, executor, dbname, new() { ["id"] = Int(1) });
        await Write(database, tx => executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "INSERT INTO t (id) VALUES (2)", null)));

        CollectionAssert.AreEqual(
            new[] { "ARRAY<Float64>[Float64:7]", "ARRAY<Float64>[Float64:7]" },
            (await Values(database, executor, dbname, "SELECT v FROM t ORDER BY id")).Select(Show));
    }

    // ── REST ─────────────────────────────────────────────────────────────────

    private const string IntegerElement = "{\"type\":2,\"longValue\":1}";

    /// <summary>A FLOAT64 array that holds an integer: the declared type is the type of the column.</summary>
    private const string WrongElement = "{\"type\":10,\"arrayElementType\":5,\"arrayValues\":[" + IntegerElement + "]}";

    private const string WrongElementMessage = "Array element at index 0 has type Integer64 but array element type is Float64";

    private static ControllerContext Body(string json)
    {
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes(json));
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    /// <summary>Sends one array value to each REST request that writes it, and returns the code and the message of each reply.</summary>
    private async Task<List<(string Request, string? Code, string? Message)>> SendToEachRequest(CommandExecutor executor, string dbname, string value)
    {
        HttpTransactionCoordinator transactions = new(executor);
        string table = $"\"databaseName\":\"{dbname}\",\"tableName\":\"t\"";
        List<(string, string?, string?)> replies = [];

        InsertResponse insert = (InsertResponse)(await new InsertController(executor, transactions, logger, Options)
            { ControllerContext = Body($"{{{table},\"values\":{{\"id\":{{\"type\":2,\"longValue\":2}},\"v\":{value}}}}}") }.Insert()).Value!;
        replies.Add(("insert", insert.Code, insert.Message));

        UpdateResponse update = (UpdateResponse)(await new UpdateController(executor, transactions, logger, Options)
            { ControllerContext = Body($"{{{table},\"values\":{{\"v\":{value}}},\"filters\":[{{\"columnName\":\"id\",\"op\":\"=\",\"value\":{IntegerElement}}}]}}") }.Update()).Value!;
        replies.Add(("update", update.Code, update.Message));

        ExecuteNonSQLQueryResponse sql = (ExecuteNonSQLQueryResponse)(await new ExecuteSQLController(executor, transactions, new PreparedStatementRegistry(Options), logger, Options)
            { ControllerContext = Body($"{{\"databaseName\":\"{dbname}\",\"sql\":\"INSERT INTO t (id, v) VALUES (3, @v)\",\"parameters\":{{\"@v\":{value}}}}}") }.ExecuteNonSQLQuery()).Value!;
        replies.Add(("sql parameter", sql.Code, sql.Message));

        return replies;
    }

    [Test]
    public async Task OverRest_AnArrayWithAnElementOfAnotherTypeThanItDeclaresIsRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v array(float64))");
        await Insert(database, executor, dbname, new() { ["id"] = Int(1) });

        foreach ((string request, string? code, string? message) in await SendToEachRequest(executor, dbname, WrongElement))
            Assert.AreEqual((CamusDBErrorCodes.InvalidInput, WrongElementMessage), (code, message), request);

        Assert.AreEqual("NULL", Show((await Values(database, executor, dbname, "SELECT v FROM t")).Single()));
    }

    [TestCase("{\"type\":10,\"arrayElementType\":2,\"arrayValues\":[" + IntegerElement + "]}", "ARRAY<Float64>[Float64:1]", TestName = "{m}(another element type)")]
    [TestCase("{\"type\":10,\"arrayValues\":[" + IntegerElement + "]}", "ARRAY<Float64>[Float64:1]", TestName = "{m}(no declared type)")]
    [TestCase("{\"type\":10,\"arrayElementType\":5,\"arrayValues\":[null,{\"type\":0}]}", "ARRAY<Float64>[NULL, NULL]", TestName = "{m}(null elements)")]
    [TestCase("{\"type\":10,\"arrayElementType\":2}", "ARRAY<Float64>[]", TestName = "{m}(no elements)")]
    public async Task OverRest_EachRequestStoresTheSameArray(string value, string expected)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();
        await Ddl(database, executor, dbname, "CREATE TABLE t (id INT64 PRIMARY KEY, v array(float64))");
        await Insert(database, executor, dbname, new() { ["id"] = Int(1) });

        foreach ((string request, string? code, string? message) in await SendToEachRequest(executor, dbname, value))
            Assert.IsNull(code, $"{request}: {message}");

        CollectionAssert.AreEqual(Enumerable.Repeat(expected, 3), (await Values(database, executor, dbname, "SELECT v FROM t")).Select(Show));
    }

    /// <summary>
    /// A column default is stored with the table and read again by each open of it, so a wrong array must not
    /// get there: each INSERT that took the default stored wrong values.
    /// </summary>
    [Test]
    public async Task OverRest_AColumnDefaultWithAWrongElementIsRefused()
    {
        (string dbname, _, CommandExecutor executor) = await CreateDatabase();

        CreateTableResponse reply = (CreateTableResponse)(await new CreateTableController(executor, new HttpTransactionCoordinator(executor), logger, Options)
        {
            ControllerContext = Body($"{{\"databaseName\":\"{dbname}\",\"tableName\":\"t\",\"columns\":[{{\"name\":\"id\",\"type\":\"int64\",\"primary\":true}}," +
                                     $"{{\"name\":\"v\",\"type\":\"array\",\"arrayElementType\":\"float64\",\"defaultValue\":{WrongElement}}}]}}"),
        }.CreateTable()).Value!;

        Assert.AreEqual((CamusDBErrorCodes.InvalidInput, WrongElementMessage), (reply.Code, reply.Message));
    }
}
