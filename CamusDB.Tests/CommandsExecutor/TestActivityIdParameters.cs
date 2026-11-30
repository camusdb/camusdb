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

using NUnit.Framework;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;
using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;
using CamusDB.Tests.Utils;

using ColumnType = CamusDB.Core.Catalogs.Models.ColumnType;
using SqlRequest = CamusDB.Grpc.SqlRequest;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// <c>CANCEL QUERY</c> and <c>KILL TRANSACTION</c> with the id bound as a parameter, on every
/// transport: the engine's own ticket, REST named parameters, gRPC named parameters, and a REST
/// prepared statement executed with different ids.
///
/// <para>The point of binding is that a caller holding an id never builds SQL text around it. So
/// besides the happy path, these tests bind ids that would be SQL if they were spliced, and check
/// that each is only an id that matches nothing.</para>
/// </summary>
[TestFixture]
// Serial: boots an embedded Kahuna node and holds transactions and statements open across calls.
[NonParallelizable]
internal sealed class TestActivityIdParameters : SharedNodeBaseTest
{
    private const string RowId = "000000000000000000000001";

    private string db = null!;
    private DatabaseDescriptor database = null!;
    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private CamusDBOptions options = null!;

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with
    {
        // The kill waits half of this for its rollback.
        ClusterActivityPeerTimeoutMs = 600,
    };

    [SetUp]
    public async Task SetUpEngineAsync()
    {
        options = Options;
        (db, database, executor) = await CreateDatabase(options);
        coordinator = new HttpTransactionCoordinator(executor);

        KvTransaction ddl = await database.Transactions.BeginAsync();
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(ddl, db, "CREATE TABLE items (id oid PRIMARY KEY, v INT64)", null));
        await database.Transactions.RollbackIfNotCompletedAsync(ddl);

        await WriteAsync($"INSERT INTO items (id, v) VALUES ('{RowId}', 10), (gen_id(), 20), (gen_id(), 30)");
    }

    // ─── Harness ──────────────────────────────────────────────────────────────

    private async Task WriteAsync(string statement)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, statement, null));
        await database.Transactions.CommitAsync(tx);
    }

    private async Task<int> CountAsync()
    {
        (_, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, "SELECT v FROM items", null));
        return (await rows.ToListAsync()).Count;
    }

    private async Task<List<IReadOnlyDictionary<string, ColumnValue>>> ShowAsync(string statement)
    {
        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(null!, "", statement, null));
        return (await cursor.ToListAsync()).Select(r => r.Row).ToList();
    }

    /// <summary>Begins an explicit transaction as a host transport does, and writes one row in it.</summary>
    private async Task<(KvTransaction Tx, string Id)> BeginWithWriteAsync()
    {
        KvTransaction tx = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);
        using (coordinator.EnterStatement(tx.ClientId.L, (uint)tx.ClientId.C))
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, db, "UPDATE items SET v = 11 WHERE v = 10", null));

        string suffix = $"-t{tx.ClientId.L}.{tx.ClientId.C}";
        string id = (await ShowAsync("SHOW TRANSACTIONS"))
            .Single(r => r["transaction_id"].StrValue!.EndsWith(suffix, StringComparison.Ordinal))["transaction_id"].StrValue!;
        return (tx, id);
    }

    private static Dictionary<string, ColumnValue> Bind(ColumnValue value) => new() { ["@id"] = value };

    private static ColumnValue Str(string value) => new(ColumnType.String, value);

    private Task RunAsync(string sql, Dictionary<string, ColumnValue>? parameters) =>
        executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(null!, "", sql, parameters));

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    /// <summary>A parameter value in the JSON shape a REST client sends.</summary>
    private static object JsonStr(string value) => new { type = ColumnType.String, strValue = value };

    // ─── Grammar ──────────────────────────────────────────────────────────────

    [TestCase("CANCEL QUERY @id", NodeType.CancelQuery)]
    [TestCase("cancel query @id", NodeType.CancelQuery)]
    [TestCase("KILL TRANSACTION @id", NodeType.KillTransaction)]
    [TestCase("kill transaction @id", NodeType.KillTransaction)]
    public void TheIdCanBeAPlaceholder(string sql, NodeType expected)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        Assert.AreEqual(expected, ast.nodeType);
        Assert.AreEqual(NodeType.Placeholder, ast.leftAst!.nodeType);
        Assert.AreEqual("@id", ast.leftAst.yytext);
    }

    [TestCase("CANCEL QUERY 'b71a90e314-45'", NodeType.CancelQuery)]
    [TestCase("KILL TRANSACTION 'b71a90e314-t1764000000000.3'", NodeType.KillTransaction)]
    public void TheIdCanStillBeAStringLiteral(string sql, NodeType expected)
    {
        NodeAst ast = SQLParserProcessor.Parse(sql);

        Assert.AreEqual(expected, ast.nodeType);
        Assert.AreEqual(NodeType.String, ast.leftAst!.nodeType);
    }

    // ─── Engine ───────────────────────────────────────────────────────────────

    [Test]
    public async Task KillWithABoundId_RollsTheTransactionBack()
    {
        (KvTransaction tx, string id) = await BeginWithWriteAsync();

        await RunAsync("KILL TRANSACTION @id", Bind(Str(id)));

        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
        Assert.AreEqual(0, coordinator.ActiveCount);

        // The row it held is free.
        await WriteAsync($"UPDATE items SET v = 99 WHERE id = '{RowId}'");
    }

    /// <summary>
    /// A bound value is an id and nothing else. Values that would be SQL if spliced into the text,
    /// a real id with a quote after it included, only fail to match.
    /// </summary>
    [Test]
    public async Task BoundIdThatLooksLikeSql_IsOnlyAnUnknownId()
    {
        (KvTransaction tx, string id) = await BeginWithWriteAsync();

        foreach (string hostile in new[]
        {
            "x'; DROP TABLE items; --",
            id + "' OR '1'='1",
            id + "'",
            "'" + id,
            id + "\n",
        })
        {
            CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => RunAsync("KILL TRANSACTION @id", Bind(Str(hostile))), hostile);
            Assert.AreEqual(CamusDBErrorCodes.TransactionNotFound, refused!.Code, hostile);
        }

        Assert.AreEqual(KvTransactionStatus.Active, tx.Status, "no hostile id ended the transaction");
        Assert.AreEqual(3, await CountAsync(), "the table is untouched");

        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    /// <summary>A bound value that is not a string is refused, not turned into text that names nothing.</summary>
    [Test]
    public async Task BoundIdThatIsNotAString_IsRefused()
    {
        (KvTransaction tx, _) = await BeginWithWriteAsync();

        foreach (ColumnValue value in new[]
        {
            new ColumnValue(ColumnType.Integer64, 42),
            new ColumnValue(ColumnType.Float64, 1.5),
            ColumnValue.FromBool(true),
            ColumnValue.Null,
        })
        {
            foreach (string sql in new[] { "KILL TRANSACTION @id", "CANCEL QUERY @id" })
            {
                CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(() => RunAsync(sql, Bind(value)), $"{sql} {value.Type}");
                Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused!.Code, $"{sql} {value.Type}");
            }
        }

        Assert.AreEqual(KvTransactionStatus.Active, tx.Status);
        await coordinator.RollbackByIdAsync(tx.ClientId.L, (uint)tx.ClientId.C);
    }

    [Test]
    public void APlaceholderWithNoValue_IsRefused()
    {
        foreach (string sql in new[] { "KILL TRANSACTION @id", "CANCEL QUERY @id" })
        {
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput,
                Assert.ThrowsAsync<CamusDBException>(() => RunAsync(sql, null))!.Code, sql + " with no parameters");
            Assert.AreEqual(CamusDBErrorCodes.InvalidInput,
                Assert.ThrowsAsync<CamusDBException>(() => RunAsync(sql, new Dictionary<string, ColumnValue> { ["@other"] = Str("x") }))!.Code,
                sql + " with another name bound");
        }
    }

    [Test]
    public async Task CancelWithABoundId_StopsARunningRead()
    {
        (_, IAsyncEnumerable<QueryResultRow> rows) = await executor.ExecuteSQLQuery(
            new ExecuteSQLTicket(KvTransaction.CreateReadOnly(), db, "SELECT v FROM items", null));
        IAsyncEnumerator<QueryResultRow> cursor = rows.GetAsyncEnumerator();
        Assert.IsTrue(await cursor.MoveNextAsync());

        string queryId = (await ShowAsync("SHOW QUERIES"))
            .Single(r => r["sql"].StrValue == "SELECT v FROM items")["query_id"].StrValue!;

        await RunAsync("CANCEL QUERY @id", Bind(Str(queryId)));

        CamusDBException? stopped = Assert.ThrowsAsync<CamusDBException>(async () =>
        {
            while (await cursor.MoveNextAsync()) { }
        });
        Assert.AreEqual(CamusDBErrorCodes.QueryCancelled, stopped!.Code);
        await cursor.DisposeAsync();

        CamusDBException? unknown = Assert.ThrowsAsync<CamusDBException>(() => RunAsync("CANCEL QUERY @id", Bind(Str(queryId + "'"))));
        Assert.AreEqual(CamusDBErrorCodes.QueryNotFound, unknown!.Code);
    }

    // ─── Transports ───────────────────────────────────────────────────────────

    [Test]
    public async Task KillOverRest_WithANamedParameter()
    {
        (KvTransaction tx, string id) = await BeginWithWriteAsync();

        ExecuteSQLController sql = new(executor, coordinator, new PreparedStatementRegistry(options), logger, options)
        {
            ControllerContext = Context(new
            {
                databaseName = "",
                sql = "KILL TRANSACTION @id",
                parameters = new Dictionary<string, object> { ["@id"] = JsonStr(id) },
            }),
        };

        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)((JsonResult)await sql.ExecuteNonSQLQuery()).Value!;

        Assert.AreEqual("ok", response.Status, response.Message);
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
    }

    [Test]
    public async Task KillOverGrpc_WithANamedParameter()
    {
        (KvTransaction tx, string id) = await BeginWithWriteAsync();

        CamusSqlService service = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance,
            new ForegroundRequestGauge(), options);

        SqlRequest request = new() { Database = "", Sql = "KILL TRANSACTION @id" };
        request.Parameters.Add("@id", new Value { StringValue = id });

        await service.ExecuteNonQuery(request, new TestServerCallContext());

        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
    }

    /// <summary>
    /// A tool prepares the kill once and binds each id. The prepared statement needs no database,
    /// and each execution ends the transaction its id names and no other.
    /// </summary>
    [Test]
    public async Task PreparedKill_TakesEachIdAsAParameter()
    {
        PreparedStatementRegistry registry = new(options);

        PreparedStatementsController statements = new(executor, coordinator, registry, logger, options)
        {
            ControllerContext = Context(new { databaseName = "", sql = "KILL TRANSACTION @id" }),
        };
        PrepareStatementResponse prepared = (PrepareStatementResponse)((JsonResult)await statements.PrepareSQLStatement()).Value!;

        Assert.AreEqual("ok", prepared.Status, prepared.Message);
        CollectionAssert.AreEqual(new[] { "@id" }, prepared.ParameterNames);

        (KvTransaction first, string firstId) = await BeginWithWriteAsync();
        await coordinator.RollbackByIdAsync(first.ClientId.L, (uint)first.ClientId.C);
        (KvTransaction second, string secondId) = await BeginWithWriteAsync();
        KvTransaction third = await coordinator.StartAsync(db, isolationLevel: null, transactionMode: null, deferStart: true, sessionOwned: true);

        ExecuteSQLController sql = new(executor, coordinator, registry, logger, options)
        {
            ControllerContext = Context(new { statementId = prepared.StatementId, positionalParameters = new object[] { JsonStr(secondId) } }),
        };
        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)((JsonResult)await sql.ExecuteNonSQLQuery()).Value!;
        Assert.AreEqual("ok", response.Status, response.Message);

        Assert.AreEqual(KvTransactionStatus.RolledBack, second.Status);
        Assert.AreEqual(KvTransactionStatus.Active, third.Status, "only the bound id is ended");

        // The same handle, a different id: the one rolled back earlier answers as unknown.
        ExecuteSQLController again = new(executor, coordinator, registry, logger, options)
        {
            ControllerContext = Context(new { statementId = prepared.StatementId, positionalParameters = new object[] { JsonStr(firstId) } }),
        };
        ExecuteNonSQLQueryResponse unknown = (ExecuteNonSQLQueryResponse)((JsonResult)await again.ExecuteNonSQLQuery()).Value!;
        Assert.AreEqual(CamusDBErrorCodes.TransactionNotFound, unknown.Code);

        await coordinator.RollbackByIdAsync(third.ClientId.L, (uint)third.ClientId.C);
    }
}
