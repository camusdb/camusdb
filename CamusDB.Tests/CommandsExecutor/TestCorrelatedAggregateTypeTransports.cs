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
/// A REST client reads the type of each column from <c>columns[].type</c>, and a DATETIME cell is its ticks on
/// the wire, so the client needs the right type to show a date. A correlated scalar subquery with an aggregate
/// gave type 3 (String) in that list, and a client showed <c>639082152000000000</c> in place of a date. Both the
/// buffered endpoint and the streaming endpoint now give the aggregate's type. The controllers run in-process,
/// with no HTTP pipeline.
/// </summary>
[TestFixture]
public sealed class TestCorrelatedAggregateTypeTransports : BaseTest
{
    private static readonly JsonSerializerOptions CamelCase = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private const string Select =
        "SELECT p.id, " +
        "(SELECT MAX(o.created_at) FROM o WHERE o.player_id = p.id) AS last_at, " +
        "(SELECT SUM(o.amount) FROM o WHERE o.player_id = p.id) AS total, " +
        "(SELECT SUM(o.qty) FROM o WHERE o.player_id = p.id) AS qty, " +
        "(SELECT COUNT(*) FROM o WHERE o.player_id = p.id) AS n " +
        "FROM p ORDER BY p.id";

    /// <summary>The type that each column of <see cref="Select"/> must have in the result schema.</summary>
    private static readonly (string Name, ColumnType Type)[] Expected =
    [
        ("id", ColumnType.Integer64),
        ("last_at", ColumnType.DateTime),
        ("total", ColumnType.Numeric),
        ("qty", ColumnType.Integer64),
        ("n", ColumnType.Integer64),
    ];

    private async Task<(string db, CommandExecutor executor)> SetupAsync()
    {
        (string db, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db, "CREATE TABLE p (id INT64 PRIMARY KEY, name STRING)", null));
        await database.Transactions.CommitAsync(tx);

        tx = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, db,
            "CREATE TABLE o (id INT64 PRIMARY KEY, player_id INT64, created_at DATETIME, amount NUMERIC, qty INT64, ok BOOL)", null));
        await database.Transactions.CommitAsync(tx);

        tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "INSERT INTO p (id, name) VALUES (1, 'ada'), (2, 'bob')", null));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db,
            "INSERT INTO o (id, player_id, created_at, amount, qty, ok) VALUES " +
            "(1, 1, '2026-01-02T10:00:00Z', 1.5, 3, true), (2, 1, '2026-03-04T10:00:00Z', 2.25, 4, false), " +
            "(3, 2, '2026-05-06T00:00:00Z', 7, 1, true)", null));
        await database.Transactions.CommitAsync(tx);

        return (db, executor);
    }

    private ExecuteSQLController Sql(CommandExecutor executor, string json) =>
        new(executor, new HttpTransactionCoordinator(executor), new PreparedStatementRegistry(Options), logger, Options)
        {
            ControllerContext = Context(json),
        };

    private static ControllerContext Context(string json)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(json);
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    private static string Body(string db, string sql) => JsonSerializer.Serialize(new { databaseName = db, sql }, CamelCase);

    private static void AssertColumns(JsonElement columns, string what)
    {
        List<(string Name, ColumnType Type)> actual = columns.EnumerateArray()
            .Select(c => (c.GetProperty("name").GetString()!, (ColumnType)c.GetProperty("type").GetInt32()))
            .ToList();

        CollectionAssert.AreEqual(Expected, actual, what);
    }

    [Test]
    public async Task OverHttp_BufferedColumns_CarryTheAggregateTypes()
    {
        (string db, CommandExecutor executor) = await SetupAsync();

        JsonResult result = await Sql(executor, Body(db, Select)).ExecuteSQLQuery();
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, response.Message);

        string json = JsonSerializer.Serialize(response, new JsonSerializerOptions(JsonSerializerDefaults.Web));
        using JsonDocument document = JsonDocument.Parse(json);
        AssertColumns(document.RootElement.GetProperty("columns"), "buffered");
    }

    [Test]
    public async Task OverHttp_StreamedColumns_CarryTheAggregateTypes()
    {
        (string db, CommandExecutor executor) = await SetupAsync();

        ExecuteSQLController controller = Sql(executor, Body(db, Select));
        await controller.ExecuteSQLQueryStream();

        Stream stream = controller.Response.Body;
        stream.Seek(0, SeekOrigin.Begin);
        using StreamReader reader = new(stream, Encoding.UTF8, leaveOpen: true);
        string body = reader.ReadToEnd();
        Assert.AreEqual(200, controller.Response.StatusCode, body);

        string header = body.Split('\n', StringSplitOptions.RemoveEmptyEntries)[0];
        using JsonDocument document = JsonDocument.Parse(header);
        AssertColumns(document.RootElement.GetProperty("columns"), "stream");
    }
}
