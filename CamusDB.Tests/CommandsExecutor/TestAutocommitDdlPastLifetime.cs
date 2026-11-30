/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.IO;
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
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// An autocommit schema statement runs inside the Serializable read-write transaction a transport wraps
/// around every statement, and commits its work in DDL transactions of its own. The transport then
/// commits the wrapper. When the statement ran longer than
/// <see cref="CamusDBOptions.MaxSerializableTransactionLifetimeMs"/>, that commit used to throw
/// <see cref="CamusDBErrorCodes.TransactionLifetimeExceeded"/>, so a DROP TABLE that had already removed
/// the table was reported as failed, and a transport that replays the retryable code then reported
/// <see cref="CamusDBErrorCodes.TableDoesntExist"/>. The wrapper holds none of the statement's work, so
/// its commit releases it.
/// </summary>
// Serial: boots an embedded Kahuna node per test and waits out a transaction lifetime.
[NonParallelizable]
internal sealed class TestAutocommitDdlPastLifetime : BaseTest
{
    private const int LifetimeMs = 300;

    private const int PastLifetimeMs = LifetimeMs + 200;

    private CamusDBOptions ShortLifetime => Options with { MaxSerializableTransactionLifetimeMs = LifetimeMs };

    private static async Task RunAutocommitAsync(CommandExecutor executor, string dbname, string sql)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        try
        {
            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, sql, null));
            await database.Transactions.CommitAsync(tx);
        }
        catch
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
            throw;
        }
    }

    private async Task<(string dbname, DatabaseDescriptor database, CommandExecutor executor)> CreateWithTableAsync()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(ShortLifetime);

        await RunAutocommitAsync(executor, dbname, "CREATE TABLE robots (id oid PRIMARY KEY, name string(100))");
        await RunAutocommitAsync(executor, dbname, "CREATE TABLE parts (id oid PRIMARY KEY, name string(100))");

        return (dbname, database, executor);
    }

    /// <summary>
    /// The transport's shape for one autocommit DDL statement: a Serializable read-write wrapper, the
    /// statement, then the wrapper's commit, after the statement outlived the lifetime.
    /// </summary>
    [Test]
    public async Task AutocommitDropTable_PastTheLifetime_CommitsAndReportsTheDrop()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, "DROP TABLE robots", null));

        // The statement took longer than the lifetime of the wrapper around it.
        await Task.Delay(PastLifetimeMs);
        Assert.IsTrue(tx.IsExpired(LifetimeMs), "the wrapper is past its lifetime");

        Assert.DoesNotThrowAsync(async () => await database.Transactions.CommitAsync(tx),
            "the drop committed in its own DDL transaction, so the wrapper's commit must report it");
        Assert.AreEqual(KvTransactionStatus.Committed, tx.Status);
        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the table is dropped");
    }

    /// <summary>
    /// The no-rows endpoint replays an autocommit statement that fails with a retryable code. The drop
    /// must run once and report success, not replay into a table that is already gone.
    /// </summary>
    [Test]
    public async Task AutocommitDropTable_PastTheLifetime_IsNotReplayed()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        int attempts = 0;

        async Task Body(System.Threading.CancellationToken _)
        {
            attempts++;
            KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
            try
            {
                await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "DROP TABLE robots", null));
                await Task.Delay(PastLifetimeMs);
                await database.Transactions.CommitAsync(tx);
            }
            catch
            {
                await database.Transactions.RollbackIfNotCompletedAsync(tx);
                throw;
            }
        }

        Assert.DoesNotThrowAsync(async () => await SerializableRetryHelper.ExecuteAutocommitAsync(Body));
        Assert.AreEqual(1, attempts, "a statement whose commit succeeded is not replayed");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the table is dropped");
    }

    /// <summary>
    /// A transaction that a schema statement ran in and that later did work of its own keeps the lifetime
    /// rule: its writes are what the deadline protects, so its commit is refused past the lifetime.
    /// </summary>
    [Test]
    public async Task TransactionThatWroteAfterTheSchemaStatement_PastTheLifetime_IsStillRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, "DROP TABLE robots", null));
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "INSERT INTO parts (id, name) VALUES (GEN_ID(), \"gear\")", null));

        await Task.Delay(PastLifetimeMs);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await database.Transactions.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionLifetimeExceeded, refused?.Code);
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
    }

    /// <summary>
    /// A wrapper whose statement is a write keeps the lifetime rule, as before.
    /// </summary>
    [Test]
    public async Task AutocommitInsert_PastTheLifetime_IsStillRefused()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(tx, dbname, "INSERT INTO parts (id, name) VALUES (GEN_ID(), \"gear\")", null));

        await Task.Delay(PastLifetimeMs);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await database.Transactions.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionLifetimeExceeded, refused?.Code);
    }

    /// <summary>
    /// The DDL endpoint, end to end: a DROP TABLE that outlives the lifetime inside the statement itself
    /// answers success.
    /// </summary>
    [Test]
    public async Task DropTableOverTheDdlEndpoint_PastTheLifetime_AnswersOk()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        executor.TestInterceptBeforeTableDropDelta = () => Task.Delay(PastLifetimeMs);
        JsonResult result;
        try
        {
            result = await ExecuteOverRest(executor, dbname, "DROP TABLE robots", ddlEndpoint: true);
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
        }

        ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, $"{response.Code}: {response.Message}");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the table is dropped");
    }

    /// <summary>
    /// The no-rows endpoint, end to end. It replays a retryable failure of an autocommit statement, so a
    /// refused wrapper commit used to come back as "table doesn't exist".
    /// </summary>
    [Test]
    public async Task DropTableOverTheNonQueryEndpoint_PastTheLifetime_AnswersOk()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        int drops = 0;
        executor.TestInterceptBeforeTableDropDelta = () =>
        {
            drops++;
            return Task.Delay(PastLifetimeMs);
        };
        JsonResult result;
        try
        {
            result = await ExecuteOverRest(executor, dbname, "DROP TABLE robots", ddlEndpoint: false);
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
        }

        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)result.Value!;
        Assert.AreEqual("ok", response.Status, $"{response.Code}: {response.Message}");
        Assert.AreEqual(1, drops, "the statement ran once");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("robots"), "the table is dropped");
    }

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
    };

    /// <summary>Runs one autocommit statement through the REST controller, which begins and commits its wrapper.</summary>
    private async Task<JsonResult> ExecuteOverRest(CommandExecutor executor, string dbname, string sql, bool ddlEndpoint)
    {
        HttpTransactionCoordinator coordinator = new(executor);
        ExecuteSQLController controller = new(
            executor, coordinator, new PreparedStatementRegistry(ShortLifetime),
            Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<ICamusDB>(SharedLoggerFactory), ShortLifetime);

        byte[] body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(new { databaseName = dbname, sql }, JsonOpts));

        DefaultHttpContext httpContext = new();
        httpContext.Request.Body = new MemoryStream(body);
        httpContext.Request.ContentLength = body.Length;
        controller.ControllerContext = new ControllerContext { HttpContext = httpContext };

        return ddlEndpoint
            ? await controller.ExecuteSQLDDL()
            : await controller.ExecuteNonSQLQuery();
    }
}
