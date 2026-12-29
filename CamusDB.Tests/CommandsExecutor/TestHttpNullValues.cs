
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
using System.Text.Json;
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
/// A REST request can write NULL as the JSON token <c>null</c> or as <c>{"type": 0}</c>, and both give the
/// same result in each place that takes a value. The token gave an internal error before, because the JSON
/// reader returns a null reference for it. Each test sends the JSON text to the real controller, because a
/// serialized <see cref="ColumnValue"/> never has the token.
/// </summary>
[TestFixture]
internal sealed class TestHttpNullValues : BaseTest
{
    private const string Token = "null";

    private const string TypedNull = "{\"type\":0}";

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator transactions = null!;
    private PreparedStatementRegistry statements = null!;
    private DatabaseDescriptor database = null!;
    private string dbname = null!;

    [SetUp]
    public async Task SetUpDatabase()
    {
        (dbname, database, executor) = await CreateDatabase();
        transactions = new(executor);
        statements = new(Options);
    }

    private static string Int(long value) => $"{{\"type\":2,\"longValue\":{value}}}";

    private static string Filter(string column, string op, string value) =>
        $"\"filters\":[{{\"columnName\":\"{column}\",\"op\":\"{op}\",\"value\":{value}}}]";

    /// <summary>A request body with the database, the table <c>t</c> and the given members.</summary>
    private ControllerContext Body(string members)
    {
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes($"{{\"databaseName\":\"{dbname}\",\"tableName\":\"t\",{members}}}"));
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private async Task<(int, string?, string?)> Insert(string values, string transaction = "")
    {
        InsertResponse reply = (InsertResponse)(await new InsertController(executor, transactions, logger, Options)
            { ControllerContext = Body($"{transaction}\"values\":{values}") }.Insert()).Value!;
        return (reply.Rows, reply.Code, reply.Message);
    }

    private async Task<(int, string?, string?)> Update(string members)
    {
        UpdateResponse reply = (UpdateResponse)(await new UpdateController(executor, transactions, logger, Options)
            { ControllerContext = Body(members) }.Update()).Value!;
        return (reply.Rows, reply.Code, reply.Message);
    }

    private async Task<(int, string?, string?)> Delete(string members)
    {
        DeleteResponse reply = (DeleteResponse)(await new DeleteController(executor, transactions, logger, Options)
            { ControllerContext = Body(members) }.Delete()).Value!;
        return (reply.Rows, reply.Code, reply.Message);
    }

    private async Task<(int, string?, string?)> Query(string members)
    {
        QueryResponse reply = (QueryResponse)(await new QueryController(executor, transactions, logger, Options)
            { ControllerContext = Body(members) }.Query()).Value!;
        return (reply.Total, reply.Code, reply.Message);
    }

    private ExecuteSQLController Sql(string members) =>
        new(executor, transactions, statements, logger, Options) { ControllerContext = Body(members) };

    private ExecuteSQLController Sql(string sql, string value) => Sql($"\"sql\":\"{sql}\",\"parameters\":{{\"@v\":{value}}}");

    private static string RowsOf(ExecuteSQLQueryResponse reply) =>
        reply.Code is null ? JsonSerializer.Serialize(reply.Rows) : $"{reply.Code} {reply.Message}";

    private async Task Ddl(string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, sql, null));
        await database.Transactions.CommitAsync(tx);
    }

    /// <summary>The committed rows of a query, one text for each row.</summary>
    private async Task<string[]> Rows(string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
            List<string> rows = [];
            await foreach (QueryResultRow row in cursor)
                rows.Add(string.Join(",", row.Row.Values.Select(v => v.Type == ColumnType.Null ? "NULL" : v.LongValue.ToString())));
            return rows.ToArray();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>A default does not replace a supplied NULL: the column is supplied, and not omitted.</summary>
    [TestCase(Token)]
    [TestCase(TypedNull)]
    public async Task ATypedRowStoresNull(string value)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 DEFAULT (9))");

        Assert.AreEqual((1, (string?)null, (string?)null), await Insert($"{{\"id\":{Int(1)},\"v\":{value}}}"));
        Assert.AreEqual((1, (string?)null, (string?)null), await Insert($"{{\"id\":{Int(2)}}}"));
        CollectionAssert.AreEqual(new[] { "1,NULL", "2,9" }, await Rows("SELECT id, v FROM t ORDER BY id"));

        Assert.AreEqual((1, (string?)null, (string?)null), await Update($"\"values\":{{\"v\":{value}}},{Filter("id", "=", Int(2))}"));
        CollectionAssert.AreEqual(new[] { "1,NULL", "2,NULL" }, await Rows("SELECT id, v FROM t ORDER BY id"));
    }

    /// <summary>The error ended the transaction of the client before, so the rows of its other requests were lost.</summary>
    [TestCase(Token)]
    [TestCase(TypedNull)]
    public async Task ATypedRowInATransactionStoresNull(string value)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 DEFAULT (9))");

        TransactionsController Controller(string members) => new(executor, transactions, logger, Options) { ControllerContext = Body(members) };
        StartTransactionResponse started = (StartTransactionResponse)(await Controller("\"transactionMode\":\"ReadWrite\"").StartTransaction()).Value!;
        string transaction = $"\"txnIdPT\":{started.TxnIdPT},\"txnIdCounter\":{started.TxnIdCounter}";

        Assert.AreEqual((1, (string?)null, (string?)null), await Insert($"{{\"id\":{Int(1)}}}", transaction + ","));
        Assert.AreEqual((1, (string?)null, (string?)null), await Insert($"{{\"id\":{Int(2)},\"v\":{value}}}", transaction + ","));
        CommitTransactionResponse committed = (CommitTransactionResponse)(await Controller(transaction).CommitTransaction()).Value!;

        Assert.IsNull(committed.Code, committed.Message);
        CollectionAssert.AreEqual(new[] { "1,9", "2,NULL" }, await Rows("SELECT id, v FROM t ORDER BY id"));
    }

    [TestCase(Token)]
    [TestCase(TypedNull)]
    public async Task ARuleOfTheColumnAppliesToNull(string value)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, n INT64 NOT NULL DEFAULT (9), a INT64 GENERATED ALWAYS AS IDENTITY)");

        (_, string? code, _) = await Insert($"{{\"id\":{Int(1)},\"n\":{value}}}");
        Assert.AreEqual(CamusDBErrorCodes.NotNullViolation, code);

        (_, code, string? message) = await Insert($"{{\"id\":{Int(1)},\"a\":{value}}}");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, code);
        StringAssert.Contains("GENERATED ALWAYS", message);

        CollectionAssert.IsEmpty(await Rows("SELECT id FROM t"));
    }

    /// <summary>A comparison with NULL is never true, so a filter with NULL matches no row, whatever its operator.</summary>
    [TestCase(Token, "=")]
    [TestCase(Token, "!=")]
    [TestCase(TypedNull, "=")]
    [TestCase(TypedNull, "!=")]
    public async Task AFilterWithNullMatchesNoRow(string value, string op)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)");
        await Insert($"{{\"id\":{Int(1)},\"v\":{Int(5)}}}");
        await Insert($"{{\"id\":{Int(2)}}}");

        Assert.AreEqual((0, (string?)null, (string?)null), await Query(Filter("v", op, value)));
        Assert.AreEqual((0, (string?)null, (string?)null), await Update($"\"values\":{{\"v\":{Int(7)}}},{Filter("v", op, value)}"));
        Assert.AreEqual((0, (string?)null, (string?)null), await Delete(Filter("v", op, value)));
        CollectionAssert.AreEqual(new[] { "1,5", "2,NULL" }, await Rows("SELECT id, v FROM t ORDER BY id"));
    }

    /// <summary>
    /// A filter with no value is a mistake of the client, such as a misspelled field. To read it as NULL would
    /// give an empty result and no error.
    /// </summary>
    [Test]
    public async Task AFilterWithNoValueIsRefused()
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)");
        await Insert($"{{\"id\":{Int(1)},\"v\":{Int(5)}}}");
        string filter = $"\"filters\":[{{\"columnName\":\"v\",\"op\":\"=\",\"vaule\":{Int(5)}}}]";
        (int, string?, string?) refused = (0, CamusDBErrorCodes.InvalidInput, "The filter on column 'v' has no value");

        Assert.AreEqual(refused, await Query(filter));
        Assert.AreEqual(refused, await Update($"\"values\":{{\"v\":{Int(7)}}},{filter}"));
        Assert.AreEqual(refused, await Delete(filter));
        CollectionAssert.AreEqual(new[] { "1,5" }, await Rows("SELECT id, v FROM t"));

        Assert.AreEqual((0, CamusDBErrorCodes.InvalidInput, "The filter on column '' has no value"), await Query("\"filters\":[null]"));
    }

    /// <summary>The refusal ends an explicit transaction, as a failed SQL statement does.</summary>
    [Test]
    public async Task AFilterWithNoValueEndsTheTransaction()
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64)");
        TransactionsController Controller(string members) => new(executor, transactions, logger, Options) { ControllerContext = Body(members) };
        StartTransactionResponse started = (StartTransactionResponse)(await Controller("\"transactionMode\":\"ReadWrite\"").StartTransaction()).Value!;
        string transaction = $"\"txnIdPT\":{started.TxnIdPT},\"txnIdCounter\":{started.TxnIdCounter}";
        await Insert($"{{\"id\":{Int(1)}}}", transaction + ",");

        (_, string? code, _) = await Delete(transaction + ",\"filters\":[{\"columnName\":\"v\",\"op\":\"=\"}]");
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, code);

        Assert.IsNotNull(((CommitTransactionResponse)(await Controller(transaction).CommitTransaction()).Value!).Code);
        CollectionAssert.IsEmpty(await Rows("SELECT id FROM t"));
    }

    /// <summary>A value that does not parse is reported with its place in the body.</summary>
    [Test]
    public async Task AFilterValueThatIsNotAnObjectIsRefusedWithItsPlace()
    {
        (_, string? code, string? message) = await Query(Filter("v", "=", "5"));

        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, code);
        StringAssert.Contains("$.filters[0].value", message);
    }

    [TestCase(Token)]
    [TestCase(TypedNull)]
    public async Task ASqlParameterIsNull(string value)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, v INT64 DEFAULT (9))");

        ExecuteNonSQLQueryResponse inserted = (ExecuteNonSQLQueryResponse)(await Sql("INSERT INTO t (id, v) VALUES (1, @v), (2, 5)", value).ExecuteNonSQLQuery()).Value!;
        Assert.AreEqual((2, (string?)null), (inserted.Rows, inserted.Code), inserted.Message);
        CollectionAssert.AreEqual(new[] { "1,NULL", "2,5" }, await Rows("SELECT id, v FROM t ORDER BY id"));

        async Task<string> Select(string sql) => RowsOf((ExecuteSQLQueryResponse)(await Sql(sql, value).ExecuteSQLQuery()).Value!);
        Assert.AreEqual("[[null]]", await Select("SELECT @v AS x"));
        Assert.AreEqual("[[1]]", await Select("SELECT id FROM t WHERE v IS NOT DISTINCT FROM @v"));
        Assert.AreEqual("[]", await Select("SELECT id FROM t WHERE v = @v"));

        ExecuteSQLController stream = Sql("SELECT id FROM t WHERE v IS NOT DISTINCT FROM @v", value);
        await stream.ExecuteSQLQueryStream();
        string[] lines = Encoding.UTF8.GetString(((MemoryStream)stream.Response.Body).ToArray()).Split('\n', StringSplitOptions.RemoveEmptyEntries);
        Assert.AreEqual((200, 3, "[1]"), (stream.Response.StatusCode, lines.Length, lines.ElementAtOrDefault(1)));
    }

    /// <summary>The other parameters of the statement keep their values and their positions.</summary>
    [TestCase(Token)]
    [TestCase(TypedNull)]
    public async Task APositionalParameterIsNull(string value)
    {
        PrepareStatementResponse prepared = (PrepareStatementResponse)(await new PreparedStatementsController(executor, transactions, statements, logger, Options)
            { ControllerContext = Body("\"sql\":\"SELECT @a AS a, @b AS b, @c AS c, @d AS d\"") }.PrepareSQLStatement()).Value!;
        Assert.IsNull(prepared.Code, prepared.Message);

        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(Encoding.UTF8.GetBytes($"{{\"statementId\":\"{prepared.StatementId}\",\"positionalParameters\":[{Int(1)},{value},{Int(3)},{value}]}}"));
        ExecuteSQLController controller = new(executor, transactions, statements, logger, Options) { ControllerContext = new() { HttpContext = http } };

        Assert.AreEqual("[[1,null,3,null]]", RowsOf((ExecuteSQLQueryResponse)(await controller.ExecuteSQLQuery()).Value!));
    }

    /// <summary>SQL NULL and a document that holds JSON null are two values of a <c>jsonb</c> column.</summary>
    [TestCase(Token, "1")]
    [TestCase(TypedNull, "1")]
    [TestCase("{\"type\":13,\"strValue\":\"null\"}", "0")]
    public async Task NullForAJsonbColumnIsSqlNull(string value, string isNull)
    {
        await Ddl("CREATE TABLE t (id INT64 PRIMARY KEY, j JSONB)");

        Assert.AreEqual((1, (string?)null, (string?)null), await Insert($"{{\"id\":{Int(1)},\"j\":{value}}}"));

        CollectionAssert.AreEqual(new[] { isNull }, await Rows("SELECT CASE WHEN j IS NULL THEN 1 ELSE 0 END AS n FROM t"));
    }

    /// <summary>
    /// The one place where the two forms differ. Clients send <c>"defaultValue": null</c> for a column with no
    /// default, and a stored default of NULL is another schema.
    /// </summary>
    [TestCase("", false)]
    [TestCase(",\"defaultValue\":" + Token, false)]
    [TestCase(",\"defaultValue\":" + TypedNull, true)]
    public async Task ANullColumnDefaultIsNoDefault(string member, bool hasDefault)
    {
        CreateTableResponse reply = (CreateTableResponse)(await new CreateTableController(executor, transactions, logger, Options)
        {
            ControllerContext = Body($"\"columns\":[{{\"name\":\"id\",\"type\":\"int64\",\"primary\":true}},{{\"name\":\"v\",\"type\":\"int64\"{member}}}]"),
        }.CreateTable()).Value!;

        Assert.IsNull(reply.Code, reply.Message);
        Assert.AreEqual(hasDefault, database.Schema.Tables["t"].Columns!.Single(c => c.Name == "v").DefaultValue is not null);
    }
}
