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

    /// <summary>
    /// The shape of the reported failure: <c>DROP TABLE … FORCE</c> on a table with rows, through both
    /// endpoints. A drop without retention takes the background-purge path, which an empty table and a
    /// plain drop do not reach.
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task DropTableForceWithRows_PastTheLifetime_AnswersOk(bool ddlEndpoint)
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();
        await LoadRowsAsync(executor, dbname, "big", 3000);

        int drops = 0;
        executor.TestInterceptBeforeTableDropDelta = () =>
        {
            drops++;
            return Task.Delay(PastLifetimeMs);
        };
        JsonResult result;
        try
        {
            result = await ExecuteOverRest(executor, dbname, "DROP TABLE big FORCE", ddlEndpoint);
        }
        finally
        {
            executor.TestInterceptBeforeTableDropDelta = null;
        }

        (string status, string? code, string? message) = Outcome(result);
        Assert.AreEqual("ok", status, $"{code}: {message}");
        Assert.AreEqual(1, drops, "the statement ran once");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("big"), "the table is dropped");
    }

    /// <summary>
    /// <c>CREATE TABLE … AS SELECT</c> creates its table in a DDL transaction of its own and loads the rows
    /// through the wrapper, so the wrapper holds writes and keeps the lifetime rule. When the wrapper's
    /// commit is refused, the table the statement created must go too: otherwise the client gets a
    /// retryable code, and the retry answers "table already exists" over an empty table.
    /// </summary>
    [Test]
    public async Task AutocommitCreateTableAsSelect_CommitRefusedPastTheLifetime_DropsTheTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, CtasSql, null));
        Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"), "the statement created the table");

        await Task.Delay(PastLifetimeMs);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await database.Transactions.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionLifetimeExceeded, refused?.Code);
        Assert.AreEqual(KvTransactionStatus.RolledBack, tx.Status);
        Assert.IsFalse(database.Schema.Tables.ContainsKey("copied"), "the rows did not commit, so the table is dropped");
    }

    /// <summary>
    /// A wrapper that the transport rolls back after the statement (a later failure before the commit)
    /// is a definite non-commit too, and drops the table.
    /// </summary>
    [Test]
    public async Task AutocommitCreateTableAsSelect_RolledBackAfterTheStatement_DropsTheTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateWithTableAsync();

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, CtasSql, null));
        Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"), "the statement created the table");

        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.IsFalse(database.Schema.Tables.ContainsKey("copied"), "the rows were rolled back, so the table is dropped");
    }

    /// <summary>
    /// A wrapper that commits keeps the table and its rows, and a rollback call after the commit does
    /// not drop it.
    /// </summary>
    [Test]
    public async Task AutocommitCreateTableAsSelect_Committed_KeepsTheTableAndRows()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(Options);

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, CtasSql, null));
        await database.Transactions.CommitAsync(tx);
        await database.Transactions.RollbackIfNotCompletedAsync(tx);

        Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"), "the table stays");
        Assert.AreEqual(CtasRows, await CountRowsAsync(executor, dbname, "copied"));
    }

    /// <summary>
    /// Both endpoints, end to end, for <c>CREATE TABLE … AS SELECT</c> whose wrapper outlives the lifetime
    /// once. The DDL endpoint answers the retryable code and leaves no table. The no-rows endpoint replays
    /// the statement, and the replay creates the table again instead of answering "table already exists".
    /// </summary>
    [TestCase(true)]
    [TestCase(false)]
    public async Task CreateTableAsSelectOverRest_PastTheLifetimeOnce_LeavesNoHalfDoneTable(bool ddlEndpoint)
    {
        // A longer lifetime than the fixture's, so the replay finishes inside it on a loaded machine.
        const int lifetimeMs = 1500;
        CamusDBOptions options = Options with { MaxSerializableTransactionLifetimeMs = lifetimeMs };
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(options);

        // Only the first DDL commit is slow: the CREATE of the first attempt. The compensating drop and
        // the replay's CREATE pass through the same seam and run at full speed.
        int ddlCommits = 0;
        executor.TestInterceptBeforeDdlCommit = () => ++ddlCommits == 1 ? Task.Delay(lifetimeMs + 200) : Task.CompletedTask;
        JsonResult result;
        try
        {
            result = await ExecuteOverRest(executor, dbname, CtasSql, ddlEndpoint, options);
        }
        finally
        {
            executor.TestInterceptBeforeDdlCommit = null;
        }

        (string status, string? code, string? message) = Outcome(result);

        if (ddlEndpoint)
        {
            Assert.AreEqual("failed", status);
            Assert.AreEqual(CamusDBErrorCodes.TransactionLifetimeExceeded, code, message);
            Assert.IsFalse(database.Schema.Tables.ContainsKey("copied"), "a retryable answer leaves nothing behind");
        }
        else
        {
            Assert.AreEqual("ok", status, $"{code}: {message}");
            Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"), "the replay created the table");
            Assert.AreEqual(CtasRows, await CountRowsAsync(executor, dbname, "copied"));
        }
    }

    private const int CtasRows = 20;

    private static readonly string CtasSql = $"CREATE TABLE copied AS SELECT g AS id, g AS v FROM generate_series(1, {CtasRows}) g";

    /// <summary>
    /// Creates <paramref name="table"/> and loads <paramref name="rows"/> rows into it in Read Committed
    /// transactions, which the short lifetime of this fixture does not bound.
    /// </summary>
    private static async Task LoadRowsAsync(CommandExecutor executor, string dbname, string table, int rows)
    {
        await RunAutocommitAsync(executor, dbname, $"CREATE TABLE {table} (id int64 PRIMARY KEY, v int64)");

        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
            tx, dbname, $"INSERT INTO {table} (id, v) SELECT g, g FROM generate_series(1, {rows}) g", null));
        await database.Transactions.CommitAsync(tx);
    }

    private static async Task<long> CountRowsAsync(CommandExecutor executor, string dbname, string table)
    {
        DatabaseDescriptor database = await executor.OpenDatabase(dbname);
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        try
        {
            (_, System.Collections.Generic.IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(tx, dbname, $"SELECT COUNT(*) AS c FROM {table}", null));

            long count = -1;
            await foreach (QueryResultRow row in cursor)
                count = row.Row["c"].LongValue;

            return count;
        }
        finally
        {
            await database.Transactions.CommitAsync(tx);
        }
    }

    private static (string Status, string? Code, string? Message) Outcome(JsonResult result) => result.Value switch
    {
        ExecuteDDLSQLResponse ddl => (ddl.Status, ddl.Code, ddl.Message),
        ExecuteNonSQLQueryResponse nonQuery => (nonQuery.Status, nonQuery.Code, nonQuery.Message),
        _ => throw new System.InvalidOperationException($"unexpected response {result.Value?.GetType().Name}"),
    };

    private static readonly JsonSerializerOptions JsonOpts = new()
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        PropertyNameCaseInsensitive = true,
    };

    /// <summary>Runs one autocommit statement through the REST controller, which begins and commits its wrapper.</summary>
    private async Task<JsonResult> ExecuteOverRest(CommandExecutor executor, string dbname, string sql, bool ddlEndpoint, CamusDBOptions? options = null)
    {
        CamusDBOptions controllerOptions = options ?? ShortLifetime;
        HttpTransactionCoordinator coordinator = new(executor);
        ExecuteSQLController controller = new(
            executor, coordinator, new PreparedStatementRegistry(controllerOptions),
            Microsoft.Extensions.Logging.LoggerFactoryExtensions.CreateLogger<ICamusDB>(SharedLoggerFactory), controllerOptions);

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

/// <summary>
/// The wrapper rules of <see cref="TestAutocommitDdlPastLifetime"/> in cluster mode, where a schema
/// change replicates through the schema log: the released wrapper of a <c>DROP TABLE … FORCE</c>, and
/// the drop of the table that an autocommit <c>CREATE TABLE … AS SELECT</c> created when its wrapper's
/// commit is refused.
/// </summary>
// Serial: shares one embedded Kahuna node across the class and waits out a transaction lifetime.
[NonParallelizable]
internal sealed class TestAutocommitDdlPastLifetimeCluster : SharedNodeBaseTest
{
    private const int LifetimeMs = 300;

    private const int PastLifetimeMs = LifetimeMs + 200;

    private CamusDBOptions ShortLifetime => Options with { MaxSerializableTransactionLifetimeMs = LifetimeMs };

    [Test]
    public async Task AutocommitDropTableForce_PastTheLifetime_CommitsAndReportsTheDrop()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(ShortLifetime);

        KvTransaction setup = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(setup, dbname, "CREATE TABLE big (id int64 PRIMARY KEY, v int64)", null));
        await database.Transactions.CommitAsync(setup);

        setup = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite);
        await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(setup, dbname, "INSERT INTO big (id, v) SELECT g, g FROM generate_series(1, 3000) g", null));
        await database.Transactions.CommitAsync(setup);

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(tx, dbname, "DROP TABLE big FORCE", null));

        await Task.Delay(PastLifetimeMs);

        Assert.DoesNotThrowAsync(async () => await database.Transactions.CommitAsync(tx),
            "the drop committed in its own DDL transaction, so the wrapper's commit must report it");
        Assert.IsFalse(database.Schema.Tables.ContainsKey("big"), "the table is dropped");
    }

    [Test]
    public async Task AutocommitCreateTableAsSelect_CommitRefusedPastTheLifetime_DropsTheTable()
    {
        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase(ShortLifetime);

        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.Serializable, CamusTransactionMode.ReadWrite);
        await executor.ExecuteDDLSQL(new ExecuteSQLTicket(
            tx, dbname, "CREATE TABLE copied AS SELECT g AS id, g AS v FROM generate_series(1, 20) g", null));
        Assert.IsTrue(database.Schema.Tables.ContainsKey("copied"), "the statement created the table");

        await Task.Delay(PastLifetimeMs);

        CamusDBException? refused = Assert.ThrowsAsync<CamusDBException>(async () => await database.Transactions.CommitAsync(tx));
        Assert.AreEqual(CamusDBErrorCodes.TransactionLifetimeExceeded, refused?.Code);
        Assert.IsFalse(database.Schema.Tables.ContainsKey("copied"), "the rows did not commit, so the table is dropped");
    }
}
