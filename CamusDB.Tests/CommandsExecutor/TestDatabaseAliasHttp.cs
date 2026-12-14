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
/// The old name of a database renamed <c>WITH (ALIAS = true)</c>, seen from the HTTP endpoints. Each endpoint
/// resolves the database name of the request on its own path: the DDL endpoint, the autocommit begin of the
/// query and non-query endpoints, and the begin and commit of an explicit transaction. The tests call the
/// controllers directly, with a request body in a <see cref="DefaultHttpContext"/>.
/// </summary>
[TestFixture]
[NonParallelizable]
internal sealed class TestDatabaseAliasHttp : BaseTest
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

    private async Task<ExecuteDDLSQLResponse> Ddl(string database, string sql) =>
        (ExecuteDDLSQLResponse)(await Sql(new { databaseName = database, sql }).ExecuteSQLDDL()).Value!;

    private async Task<ExecuteNonSQLQueryResponse> NonQuery(object body) =>
        (ExecuteNonSQLQueryResponse)(await Sql(body).ExecuteNonSQLQuery()).Value!;

    private async Task<ExecuteSQLQueryResponse> Query(string database, string sql) =>
        (ExecuteSQLQueryResponse)(await Sql(new { databaseName = database, sql }).ExecuteSQLQuery()).Value!;

    private static string NewName() => "ah" + Guid.NewGuid().ToString("n")[..12];

    /// <summary>
    /// Every endpoint takes the old name after the rename, and reaches the same data as the new name. After
    /// <c>DROP ALIAS</c>, the old name is unknown again, also after the endpoints above opened the database
    /// by that name.
    /// </summary>
    [Test]
    public async Task RenameWithAlias_TheOldNameWorksForEveryEndpoint()
    {
        string old = NewName();
        string renamed = NewName();

        Assert.AreEqual("ok", (await Ddl("", $"CREATE DATABASE {old}")).Status);
        TrackDatabase(old, executor);
        Assert.AreEqual("ok", (await Ddl(old, "CREATE TABLE items (id int64 PRIMARY KEY, name string NULL)")).Status);

        ExecuteDDLSQLResponse rename = await Ddl("", $"RENAME DATABASE {old} TO {renamed} WITH (ALIAS = true)");
        Assert.AreEqual("ok", rename.Status, rename.Message);
        TrackDatabase(renamed, executor);

        ExecuteNonSQLQueryResponse autocommit = await NonQuery(new { databaseName = old, sql = "INSERT INTO items (id, name) VALUES (1, 'autocommit')" });
        Assert.AreEqual("ok", autocommit.Status, autocommit.Message);
        Assert.AreEqual(1, autocommit.Rows);

        StartTransactionResponse started = (StartTransactionResponse)(await Transactions(new { databaseName = old }).StartTransaction()).Value!;
        Assert.AreEqual("ok", started.Status, started.Message);

        ExecuteNonSQLQueryResponse inTransaction = await NonQuery(new
        {
            databaseName = old,
            txnIdPT = started.TxnIdPT,
            txnIdCounter = started.TxnIdCounter,
            sql = "INSERT INTO items (id, name) VALUES (2, 'in-transaction')",
        });
        Assert.AreEqual("ok", inTransaction.Status, inTransaction.Message);

        CommitTransactionResponse committed = (CommitTransactionResponse)(await Transactions(new
        {
            databaseName = old,
            txnIdPT = started.TxnIdPT,
            txnIdCounter = started.TxnIdCounter,
        }).CommitTransaction()).Value!;
        Assert.AreEqual("ok", committed.Status, committed.Message);

        ExecuteDDLSQLResponse ddl = await Ddl(old, "CREATE TABLE more (id int64 PRIMARY KEY)");
        Assert.AreEqual("ok", ddl.Status, ddl.Message);

        ExecuteSQLQueryResponse byOld = await Query(old, "SELECT name FROM items");
        Assert.AreEqual("ok", byOld.Status, byOld.Message);
        Assert.AreEqual(2, byOld.Total);

        ExecuteSQLQueryResponse byNew = await Query(renamed, "SELECT name FROM items");
        Assert.AreEqual("ok", byNew.Status, byNew.Message);
        Assert.AreEqual(2, byNew.Total);

        ExecuteSQLQueryResponse moreByNew = await Query(renamed, "SELECT id FROM more");
        Assert.AreEqual("ok", moreByNew.Status, moreByNew.Message, "the DDL through the old name changed the database");

        ExecuteDDLSQLResponse dropAlias = await Ddl("", $"ALTER DATABASE {renamed} DROP ALIAS {old}");
        Assert.AreEqual("ok", dropAlias.Status, dropAlias.Message);

        ExecuteSQLQueryResponse gone = await Query(old, "SELECT name FROM items");
        Assert.AreEqual("failed", gone.Status);
        Assert.AreEqual(CamusDBErrorCodes.DatabaseDoesntExist, gone.Code, gone.Message);

        ExecuteSQLQueryResponse stillThere = await Query(renamed, "SELECT name FROM items");
        Assert.AreEqual("ok", stillThere.Status, stillThere.Message);
        Assert.AreEqual(2, stillThere.Total);
    }
}
