/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using NUnit.Framework;

using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// The <c>orderBy</c> keys of the JSON <c>/query</c> endpoint. Each test sends the JSON text of a
/// request through the real controller, because the step under test is the read of the body: a key
/// that loses its column name or its direction there never reaches the sorter or the planner. The
/// sorter and planner tests construct <see cref="QueryOrderBy"/> in C#, so they do not cover it.
/// </summary>
[TestFixture]
internal sealed class TestHttpQueryOrderBy : BaseTest
{
    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;

    [SetUp]
    public void SetUpTransports()
    {
        CommandValidator validator = new(Options);
        CatalogsManager catalogs = new(logger);
        executor = new(validator, catalogs, logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    private static ControllerContext Context(string body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(body);
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    /// <summary>
    /// Sends a <c>/query</c> request on <c>robots</c>. <paramref name="members"/> is the JSON text of
    /// the other members of the body, for example <c>"orderBy":[…]</c>.
    /// </summary>
    private async Task<(int? Status, QueryResponse Response)> QueryAsync(string db, string members, KvTransaction? tx = null)
    {
        string transaction = tx is null ? "" : $"\"txnIdPT\":{tx.ClientId.L},\"txnIdCounter\":{tx.ClientId.C},";
        string body = $"{{{transaction}\"databaseName\":\"{db}\",\"tableName\":\"robots\",{members}}}";

        JsonResult result = await new QueryController(executor, coordinator, logger, Options) { ControllerContext = Context(body) }.Query();
        return (result.StatusCode, (QueryResponse)result.Value!);
    }

    private static long[] Ids(QueryResponse response) => Int64Column(response, "id");

    private static long[] Years(QueryResponse response) => Int64Column(response, "year");

    private static long[] Int64Column(QueryResponse response, string column)
    {
        Assert.AreEqual("ok", response.Status, $"{response.Code}: {response.Message}");
        return response.Rows!.Select(row => row[column].LongValue).ToArray();
    }

    /// <summary>
    /// A database whose <c>robots</c> table holds five rows. No order under test is the order of the
    /// primary key, so a request that loses its <c>orderBy</c> fails. <c>year</c> has an index when
    /// <paramref name="indexed"/> is true.
    /// </summary>
    private async Task<string> SeedAsync(bool indexed = false)
    {
        string db = "qob" + Guid.NewGuid().ToString("n")[..8];
        await executor.CreateDatabase(new CreateDatabaseTicket(name: db, ifNotExists: false));
        TrackDatabase(db, executor);

        DatabaseDescriptor database = await executor.OpenDatabase(db);
        await DdlAsync(database, db, "CREATE TABLE robots (id INT64 PRIMARY KEY, name STRING, year INT64)");
        if (indexed)
            await DdlAsync(database, db, "CREATE INDEX robots_year ON robots (year)");

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db,
            "INSERT INTO robots (id, name, year) VALUES (1, 'a', 1980), (2, 'b', 1975), (3, 'c', 1990), (4, 'd', 1975), (5, 'e', 1980)", null));
        await database.Transactions.CommitAsync(tx);
        return db;
    }

    private async Task DdlAsync(DatabaseDescriptor database, string db, string sql)
    {
        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, sql, null));
        await database.Transactions.RollbackIfNotCompletedAsync(ddl);
    }

    // The second key has the opposite direction of the first one, and it decides the ties of year.
    private const string YearDescendingIdAscending = "\"orderBy\":[{\"columnName\":\"year\",\"type\":1},{\"columnName\":\"id\",\"type\":0}]";
    private const string YearAscendingIdDescending = "\"orderBy\":[{\"columnName\":\"year\",\"type\":0},{\"columnName\":\"id\",\"type\":1}]";

    [Test]
    public async Task OneKey_OrdersInItsDirection([Values] bool indexed, [Values] bool explicitTransaction)
    {
        string db = await SeedAsync(indexed);
        KvTransaction? tx = explicitTransaction ? await coordinator.StartAsync(db) : null;

        (_, QueryResponse descending) = await QueryAsync(db, "\"orderBy\":[{\"columnName\":\"year\",\"type\":1}]", tx);
        (_, QueryResponse ascending) = await QueryAsync(db, "\"orderBy\":[{\"columnName\":\"year\",\"type\":0}]", tx);
        (_, QueryResponse byDefault) = await QueryAsync(db, "\"orderBy\":[{\"columnName\":\"year\"}]", tx);

        // Rows with the same year can come in any order, so the years are compared and not the ids.
        CollectionAssert.AreEqual(new long[] { 1990, 1980, 1980, 1975, 1975 }, Years(descending));
        CollectionAssert.AreEqual(new long[] { 1975, 1975, 1980, 1980, 1990 }, Years(ascending));
        CollectionAssert.AreEqual(new long[] { 1975, 1975, 1980, 1980, 1990 }, Years(byDefault));

        if (tx is not null)
            await coordinator.RollbackIfNotCompletedAsync(tx);
    }

    [Test]
    public async Task TwoKeys_EachKeepsItsOwnDirection([Values] bool indexed, [Values] bool explicitTransaction)
    {
        string db = await SeedAsync(indexed);
        KvTransaction? tx = explicitTransaction ? await coordinator.StartAsync(db) : null;

        (_, QueryResponse first) = await QueryAsync(db, YearDescendingIdAscending, tx);
        (_, QueryResponse second) = await QueryAsync(db, YearAscendingIdDescending, tx);

        CollectionAssert.AreEqual(new long[] { 3, 1, 5, 2, 4 }, Ids(first));
        CollectionAssert.AreEqual(new long[] { 4, 2, 5, 1, 3 }, Ids(second));

        if (tx is not null)
            await coordinator.RollbackIfNotCompletedAsync(tx);
    }

    /// <summary>A filter and an order together: the rows that match, in the order of the key.</summary>
    [TestCase("year", "<", 1990, new long[] { 5, 4, 2, 1 })]
    [TestCase("year", "=", 1975, new long[] { 4, 2 })]
    [TestCase("id", ">", 2, new long[] { 5, 4, 3 })]
    [TestCase("id", "=", 2, new long[] { 2 })]
    public async Task WithAFilter_TheMatchingRowsAreOrdered(string column, string op, long value, long[] expected)
    {
        foreach (bool indexed in new[] { false, true })
        {
            string db = await SeedAsync(indexed);

            (_, QueryResponse response) = await QueryAsync(db,
                $"\"filters\":[{{\"columnName\":\"{column}\",\"op\":\"{op}\",\"value\":{{\"type\":{(int)ColumnType.Integer64},\"longValue\":{value}}}}}],"
                + "\"orderBy\":[{\"columnName\":\"id\",\"type\":1}]");

            CollectionAssert.AreEqual(expected, Ids(response), $"indexed: {indexed}");
        }
    }

    /// <summary>No key means no order, and the request returns every row.</summary>
    [TestCase("\"orderBy\":[]")]
    [TestCase("\"orderBy\":null")]
    public async Task WithNoKey_EveryRowIsReturned(string orderBy)
    {
        string db = await SeedAsync();

        (_, QueryResponse response) = await QueryAsync(db, orderBy);

        CollectionAssert.AreEquivalent(new long[] { 1, 2, 3, 4, 5 }, Ids(response));
    }

    /// <summary>
    /// A key that the engine cannot order by is a client error with a code. Each key is sent twice: for
    /// every row of the table, and with a filter that matches one row. A sort of one row compares
    /// nothing, so a check at compare time would accept the key in the second request.
    /// </summary>
    [TestCase("{\"type\":1}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":null}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":\"\"}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":\" \"}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("null", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":\"year\",\"type\":7}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":\"year\",\"type\":\"down\"}", CamusDBErrorCodes.InvalidInput)]
    [TestCase("{\"columnName\":\"missing\"}", CamusDBErrorCodes.UnknownColumn)]
    public async Task AKeyThatIsNotValid_IsAClientError(string key, string code)
    {
        string db = await SeedAsync();
        string oneRow = $"\"filters\":[{{\"columnName\":\"id\",\"op\":\"=\",\"value\":{{\"type\":{(int)ColumnType.Integer64},\"longValue\":2}}}}],";

        foreach (string filters in new[] { "", oneRow })
        {
            // The key that is not valid comes second, so the check must read every key.
            (int? status, QueryResponse response) = await QueryAsync(db, $"{filters}\"orderBy\":[{{\"columnName\":\"year\"}},{key}]");

            Assert.AreEqual("failed", response.Status);
            Assert.AreEqual(code, response.Code, response.Message);
            Assert.AreEqual(400, status);
        }
    }

    /// <summary>A refused key ends the explicit transaction, as any failed statement does.</summary>
    [TestCase("{\"type\":1}")]
    [TestCase("{\"columnName\":\"missing\"}")]
    public async Task InAnExplicitTransaction_ARefusedKeyEndsTheTransaction(string key)
    {
        string db = await SeedAsync();
        KvTransaction tx = await coordinator.StartAsync(db);

        (int? status, _) = await QueryAsync(db, $"\"orderBy\":[{key}]", tx);

        Assert.AreEqual(400, status);
        Assert.Throws<CamusDBException>(() => coordinator.GetState(tx.ClientId.L, tx.ClientId.C));
    }

    /// <summary>
    /// The engine key can carry an expression. A request body cannot set it: the member is unknown to
    /// the request type, and the key orders by its column.
    /// </summary>
    [Test]
    public async Task ABodyCannotSetTheExpressionOfAKey()
    {
        string db = await SeedAsync();

        (_, QueryResponse response) = await QueryAsync(db,
            "\"orderBy\":[{\"columnName\":\"id\",\"type\":1,\"expression\":{\"nodeType\":0,\"yytext\":\"year\"}}]");

        CollectionAssert.AreEqual(new long[] { 5, 4, 3, 2, 1 }, Ids(response));
    }
}
