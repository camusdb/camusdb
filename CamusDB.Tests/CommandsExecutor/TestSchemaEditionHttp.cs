/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsValidator;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An explicit transaction of a client that sends the <c>database@edition</c> name with every request, seen from the
/// HTTP endpoints. The begin, each statement and the end resolve the name on their own paths. The tests call the
/// controllers directly, with a request body in a <see cref="DefaultHttpContext"/>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestSchemaEditionHttp : BaseTest
{
    private ILogger<ICamusDB> Logger => logger;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry statements = null!;

    [SetUp]
    public void SetUpHttp()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        statements = new(Options);
    }

    [TearDown]
    public async Task TearDownHttp()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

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

    private ExecuteSQLController Sql(object body) =>
        new(executor, coordinator, statements, Logger, Options) { ControllerContext = Context(body) };

    private TransactionsController Transactions(object body) =>
        new(executor, coordinator, Logger, Options) { ControllerContext = Context(body) };

    private async Task Ddl(string database, string sql, StartTransactionResponse? transaction = null)
    {
        ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)(await Sql(new
        {
            databaseName = database,
            txnIdPT = transaction?.TxnIdPT ?? 0,
            txnIdCounter = transaction?.TxnIdCounter ?? 0,
            sql,
        }).ExecuteSQLDDL()).Value!;

        Assert.AreEqual("ok", response.Status, $"{sql}: {response.Message}");
    }

    private async Task Write(string database, string sql, StartTransactionResponse? transaction = null)
    {
        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)(await Sql(new
        {
            databaseName = database,
            txnIdPT = transaction?.TxnIdPT ?? 0,
            txnIdCounter = transaction?.TxnIdCounter ?? 0,
            sql,
        }).ExecuteNonSQLQuery()).Value!;

        Assert.AreEqual("ok", response.Status, $"{sql}: {response.Message}");
    }

    private async Task<int> Count(string database, string sql)
    {
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)(await Sql(new { databaseName = database, sql }).ExecuteSQLQuery()).Value!;
        Assert.AreEqual("ok", response.Status, $"{sql}: {response.Message}");
        return response.Total;
    }

    private async Task<StartTransactionResponse> Begin(string database)
    {
        StartTransactionResponse started = (StartTransactionResponse)(await Transactions(new { databaseName = database }).StartTransaction()).Value!;
        Assert.AreEqual("ok", started.Status, started.Message);
        return started;
    }

    private async Task<CommitTransactionResponse> End(string database, StartTransactionResponse transaction, bool commit)
    {
        TransactionsController controller = Transactions(new
        {
            databaseName = database,
            txnIdPT = transaction.TxnIdPT,
            txnIdCounter = transaction.TxnIdCounter,
        });

        return (CommitTransactionResponse)(await (commit ? controller.CommitTransaction() : controller.RollbackTransaction())).Value!;
    }

    /// <summary>
    /// The fault this test covers: the commit looked up the whole name as a database and answered that it does not
    /// exist, so a client that writes in one edition could begin and write but never commit.
    /// </summary>
    [Test]
    public async Task ExplicitTransaction_WithTheEditionInEachRequest_EndsAsAsked([Values("", "@base", "@v1")] string edition, [Values] bool commit)
    {
        string db = "eh" + Guid.NewGuid().ToString("n")[..12];

        await Ddl("", $"CREATE DATABASE {db}");
        TrackDatabase(db, executor);
        await Ddl(db, "CREATE TABLE orders (id int64 PRIMARY KEY, total int64 NULL)");

        StartTransactionResponse block = await Begin(db);
        await Ddl(db, "BEGIN EDITION 'v1'", block);
        await Ddl(db, "ALTER TABLE orders RENAME TO purchases", block);
        CommitTransactionResponse blockEnd = await End(db, block, commit: true);
        Assert.AreEqual("ok", blockEnd.Status, blockEnd.Message);

        string table = edition == "@v1" ? "purchases" : "orders";

        StartTransactionResponse transaction = await Begin(db + edition);
        await Write(db + edition, $"INSERT INTO {table} (id, total) VALUES (1, 10)", transaction);

        CommitTransactionResponse ended = await End(db + edition, transaction, commit);
        Assert.AreEqual("ok", ended.Status, ended.Message);

        Assert.AreEqual(commit ? 1 : 0, await Count(db + "@v1", "SELECT id FROM purchases"));
        Assert.AreEqual(commit ? 1 : 0, await Count(db + "@base", "SELECT id FROM orders"));
    }

    /// <summary>The commit refuses a malformed name, as every other request does.</summary>
    [Test]
    public async Task Commit_WithAMalformedEditionName_IsRefused()
    {
        string db = "eh" + Guid.NewGuid().ToString("n")[..12];

        await Ddl("", $"CREATE DATABASE {db}");
        TrackDatabase(db, executor);

        StartTransactionResponse transaction = await Begin(db);

        CommitTransactionResponse refused = await End(db + "@", transaction, commit: true);
        Assert.AreEqual("failed", refused.Status);
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, refused.Code);

        Assert.AreEqual("ok", (await End(db, transaction, commit: false)).Status);
    }
}
