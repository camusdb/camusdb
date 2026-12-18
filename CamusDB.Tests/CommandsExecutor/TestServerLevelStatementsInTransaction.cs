/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A server-level statement (a database, a user, a grant, a cluster setting, an edition step) sent with an open
/// transaction, over each entry point of the server.
///
/// <para>Such a statement commits at once in transactions of its own, so a <c>ROLLBACK</c> of the client's
/// transaction cannot undo it. The transports used to run it with no transaction and answer ok:
/// <c>BEGIN; DROP DATABASE x; ROLLBACK</c> dropped <c>x</c> and reported success three times. Now the statement is
/// refused with <c>CADB0538</c>, the refusal aborts the transaction as any failed statement does, and the client's
/// <c>ROLLBACK</c> succeeds. A <c>GRANT</c> on a function joins the transaction
/// (<see cref="InlineFunctions.TestExecuteGrantTransports"/>), and a flush runs beside it.</para>
/// </summary>
[TestFixture]
internal sealed class TestServerLevelStatementsInTransaction : BaseTest
{
    public enum Transport { RestNonQuery, RestDdl, GrpcNonQuery, GrpcDdl, GrpcBatch }

    /// <summary>One statement that an open transaction refuses, and the command its refusal names.</summary>
    public sealed record RefusedStatement(string Command, string Sql)
    {
        public override string ToString() => Sql;
    }

    /// <summary>
    /// Every form of every server-level statement that commits apart from the transaction. <c>{db}</c> is the
    /// database of the transaction, <c>{other}</c> a second database, and <c>{fresh}</c> a name no database has.
    /// The statements are refused before they run, so the users, aliases and editions they name need not exist.
    /// </summary>
    public static IEnumerable<RefusedStatement> RefusedStatements() =>
    [
        new("CREATE DATABASE", "CREATE DATABASE {fresh}"),
        new("CREATE DATABASE", "CREATE DATABASE IF NOT EXISTS {fresh}"),
        new("CREATE DATABASE", "CREATE DATABASE {fresh} BRANCH FROM {db}"),
        new("CREATE DATABASE", "CREATE DATABASE {fresh} RELINK TO 'abc'"),
        new("DROP DATABASE", "DROP DATABASE {other}"),
        new("DROP DATABASE", "DROP DATABASE IF EXISTS {other}"),
        new("RENAME DATABASE", "RENAME DATABASE {other} TO {fresh}"),
        new("RENAME DATABASE", "ALTER DATABASE {other} RENAME TO {fresh}"),
        new("ALTER DATABASE ... DROP ALIAS", "ALTER DATABASE {other} DROP ALIAS old_name"),
        new("COMMENT ON DATABASE", "COMMENT ON DATABASE {other} IS 'note'"),
        new("ALTER DATABASE ... COMPLETE EDITION", "ALTER DATABASE {db} COMPLETE EDITION 'v1'"),
        new("ALTER DATABASE ... ROLLBACK EDITION", "ALTER DATABASE {db} ROLLBACK EDITION 'v1'"),
        new("ALTER DATABASE ... ALTER EDITION", "ALTER DATABASE {db} ALTER EDITION 'v1' SET (DEADLINE = '1 day')"),
        new("CREATE USER", "CREATE USER sl_user IDENTIFIED BY 'sl-password-1'"),
        new("CREATE USER", "CREATE USER IF NOT EXISTS sl_user IDENTIFIED BY 'sl-password-1'"),
        new("ALTER USER", "ALTER USER sl_user IDENTIFIED BY 'sl-password-2'"),
        new("DROP USER", "DROP USER sl_user"),
        new("DROP USER", "DROP USER IF EXISTS sl_user"),
        new("GRANT", "GRANT SELECT ON {db}.* TO sl_user"),
        new("REVOKE", "REVOKE SELECT ON {db}.* FROM sl_user"),
        new("SET CLUSTER SETTING", "SET CLUSTER SETTING query_result_cache_max_entries = 1"),
        new("RESET CLUSTER SETTING", "RESET CLUSTER SETTING query_result_cache_max_entries"),
    ];

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private ILogger<ICamusDB> Logger => logger;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;

    /// <summary>The database of the transactions, with the table <c>t</c>.</summary>
    private string database = "";

    /// <summary>A second database, which the statements of the tests try to drop, rename or comment.</summary>
    private string other = "";

    [SetUp]
    public async Task SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);

        database = "sltx" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: database, ifNotExists: false));
        TrackDatabase(database, executor);

        other = "slot" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: other, ifNotExists: false));
        TrackDatabase(other, executor);

        await grpc.ExecuteDdl(new SqlRequest { Database = database, Sql = "CREATE TABLE t (id int64 PRIMARY KEY)" }, new TestServerCallContext());
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    /// <summary>The answer of one statement: a null code when it ran.</summary>
    private readonly record struct Answer(string? Code, string? Message);

    /// <summary>Sends <paramref name="sql"/> over <paramref name="transport"/>, in the transaction of <paramref name="handle"/> when given.</summary>
    private async Task<Answer> Send(Transport transport, string sql, TxnHandle? handle = null)
    {
        SqlRequest request = new() { Database = database, Sql = sql };
        if (handle is not null)
            request.TxnHandle = handle;

        try
        {
            switch (transport)
            {
                case Transport.RestNonQuery:
                    {
                        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)(await Rest(new
                        {
                            databaseName = database, sql, txnIdPT = handle?.TxnIdPt ?? 0, txnIdCounter = handle?.TxnIdCounter ?? 0,
                        }).ExecuteNonSQLQuery()).Value!;
                        return response.Status == "ok" ? default : new Answer(response.Code, response.Message);
                    }

                case Transport.RestDdl:
                    {
                        ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)(await Rest(new
                        {
                            databaseName = database, sql, txnIdPT = handle?.TxnIdPt ?? 0, txnIdCounter = handle?.TxnIdCounter ?? 0,
                        }).ExecuteSQLDDL()).Value!;
                        return response.Status == "ok" ? default : new Answer(response.Code, response.Message);
                    }

                case Transport.GrpcNonQuery:
                    await grpc.ExecuteNonQuery(request, new TestServerCallContext());
                    return default;

                case Transport.GrpcDdl:
                    await grpc.ExecuteDdl(request, new TestServerCallContext());
                    return default;

                default:
                    return await SendInBatch(request);
            }
        }
        catch (global::Grpc.Core.RpcException error)
        {
            return new Answer(error.Trailers.GetValue("camus-error-code"), error.Status.Detail);
        }
    }

    private async Task<Answer> SendInBatch(SqlRequest request)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = grpc.BatchExecute(reader, writer, new TestServerCallContext());

        reader.Push(new BatchExecuteRequest { RequestId = 1, Kind = BatchStatementKind.NonQuery, Request = request });

        BatchExecuteResponse response = await writer.WaitFor(m => m.RequestId == 1 && m.PayloadCase is
            BatchExecuteResponse.PayloadOneofCase.NonQuery or BatchExecuteResponse.PayloadOneofCase.Error);

        reader.Complete();
        await server;

        return response.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Error
            ? new Answer(response.Error.Code, response.Error.Message)
            : default;
    }

    private ExecuteSQLController Rest(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));

        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();

        return new ExecuteSQLController(executor, coordinator, registry, Logger, Options)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private async Task<TxnHandle> Begin() =>
        await grpc.StartTransaction(new StartTxnRequest { Database = database }, new TestServerCallContext());

    private async Task Commit(TxnHandle handle) => await grpc.CommitTransaction(handle, new TestServerCallContext());

    private async Task Rollback(TxnHandle handle) => await grpc.RollbackTransaction(handle, new TestServerCallContext());

    /// <summary>Writes a row of <c>t</c> in the transaction, over gRPC: the coordinator is shared, so every transport sees it.</summary>
    private async Task WriteRow(TxnHandle handle, long id) =>
        await grpc.ExecuteNonQuery(
            new SqlRequest { Database = database, Sql = $"INSERT INTO t (id) VALUES ({id})", TxnHandle = handle },
            new TestServerCallContext());

    private async Task<int> CountRows()
    {
        ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)(await Rest(new { databaseName = database, sql = "SELECT id FROM t" }).ExecuteSQLQuery()).Value!;
        Assert.AreEqual("ok", response.Status, response.Message);
        return response.Total;
    }

    private async Task<bool> DatabaseExists(string name)
    {
        try
        {
            await executor.OpenDatabase(name);
            return true;
        }
        catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.DatabaseDoesntExist)
        {
            return false;
        }
    }

    [Test]
    public async Task DropDatabase_InATransaction_IsRefused_AndTheRollbackSucceeds([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        await WriteRow(handle, 1);

        Answer answer = await Send(transport, $"DROP DATABASE {other}", handle);

        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, answer.Code, answer.Message);
        StringAssert.StartsWith("DROP DATABASE cannot run inside an explicit transaction", answer.Message);

        Assert.DoesNotThrowAsync(() => Rollback(handle), "the client's ROLLBACK succeeds");

        Assert.IsTrue(await DatabaseExists(other), "the refused DROP DATABASE dropped nothing");
        Assert.AreEqual(0, await CountRows(), "the ROLLBACK undid the row of the transaction");
    }

    /// <summary>
    /// The refusal is a failed statement, so it aborts the transaction: a client that ignores the error and
    /// commits stores none of the transaction's rows.
    /// </summary>
    [Test]
    public async Task TheRefusal_AbortsTheTransaction_SoACommitStoresNothing([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        await WriteRow(handle, 1);

        Answer answer = await Send(transport, $"DROP DATABASE {other}", handle);
        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, answer.Code, answer.Message);

        Assert.ThrowsAsync<global::Grpc.Core.RpcException>(() => Commit(handle));

        Assert.AreEqual(0, await CountRows());
        Assert.IsTrue(await DatabaseExists(other));
    }

    [Test]
    public async Task EachServerLevelStatement_InATransaction_IsRefused(
        [Values] Transport transport, [ValueSource(nameof(RefusedStatements))] RefusedStatement statement)
    {
        string fresh = "slfr" + Guid.NewGuid().ToString("n");
        string sql = statement.Sql.Replace("{db}", database).Replace("{other}", other).Replace("{fresh}", fresh);

        TxnHandle handle = await Begin();
        Answer answer = await Send(transport, sql, handle);
        Assert.DoesNotThrowAsync(() => Rollback(handle));

        Assert.AreEqual(CamusDBErrorCodes.StatementNotAllowedInTransaction, answer.Code, $"{sql}: {answer.Message}");
        StringAssert.StartsWith($"{statement.Command} cannot run inside an explicit transaction", answer.Message);

        Assert.IsFalse(await DatabaseExists(fresh), "a refused statement creates no database");
        Assert.IsTrue(await DatabaseExists(other), "a refused statement drops and renames no database");
    }

    [Test]
    public async Task DropDatabase_WithoutATransaction_RunsAsBefore([Values] Transport transport)
    {
        Answer answer = await Send(transport, $"DROP DATABASE {other}");

        Assert.IsNull(answer.Code, answer.Message);
        Assert.IsFalse(await DatabaseExists(other));
    }

    /// <summary>
    /// A flush changes no data that a ROLLBACK could restore, so it runs beside the transaction, and the
    /// transaction stays open: its row commits.
    /// </summary>
    [Test]
    public async Task FlushPrivileges_InATransaction_RunsBesideIt([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        await WriteRow(handle, 1);

        Answer answer = await Send(transport, "FLUSH PRIVILEGES", handle);
        Assert.IsNull(answer.Code, answer.Message);

        await WriteRow(handle, 2);
        await Commit(handle);

        Assert.AreEqual(2, await CountRows());
    }
}
