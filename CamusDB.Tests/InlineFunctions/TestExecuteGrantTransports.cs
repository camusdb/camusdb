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
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Grpc;
using CamusDB.Tests.CommandsExecutor;
using CamusDB.Tests.Grpc;

namespace CamusDB.Tests.InlineFunctions;

/// <summary>
/// <c>GRANT</c> and <c>REVOKE EXECUTE</c> over each entry point of the server, in a transaction of the client and
/// out of one.
///
/// <para>A transport runs a <c>GRANT</c> with no transaction, because the other grants write the authentication
/// catalog only. A change for <c>PUBLIC</c> writes the schema. With the transaction left out, the statement
/// waits for the DDL lock that the client's own transaction holds, and does not see the function that the
/// transaction created.</para>
/// </summary>
[TestFixture]
internal sealed class TestExecuteGrantTransports : BaseTest
{
    private const string CreateFunction = "CREATE FUNCTION f() RETURNS INT64 LANGUAGE csharp AS $$ return 7; $$";

    private const string Revoke = "REVOKE EXECUTE ON FUNCTION f FROM PUBLIC";

    public enum Transport { RestNonQuery, RestDdl, GrpcNonQuery, GrpcDdl, GrpcBatch }

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    private ILogger<ICamusDB> Logger => logger;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService grpc = null!;
    private string database = "";

    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) => defaults with { InlineFunctionsEnabled = true };

    [SetUp]
    public async Task SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        grpc = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);

        database = "exgt" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: database, ifNotExists: false));
        TrackDatabase(database, executor);
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    /// <summary>Sends the statement and returns its error, or null when it ran.</summary>
    private async Task<string?> Send(Transport transport, string sql, TxnHandle? handle = null)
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
                        ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)(await Rest(sql, handle).ExecuteNonSQLQuery()).Value!;
                        return response.Status == "ok" ? null : response.Message;
                    }

                case Transport.RestDdl:
                    {
                        ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)(await Rest(sql, handle).ExecuteSQLDDL()).Value!;
                        return response.Status == "ok" ? null : response.Message;
                    }

                case Transport.GrpcNonQuery:
                    await grpc.ExecuteNonQuery(request, new TestServerCallContext());
                    return null;

                case Transport.GrpcDdl:
                    await grpc.ExecuteDdl(request, new TestServerCallContext());
                    return null;

                default:
                    return await SendInBatch(request);
            }
        }
        catch (global::Grpc.Core.RpcException error)
        {
            return error.Status.Detail;
        }
    }

    private async Task<string?> SendInBatch(SqlRequest request)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = grpc.BatchExecute(reader, writer, new TestServerCallContext());

        reader.Push(new BatchExecuteRequest { RequestId = 1, Kind = BatchStatementKind.NonQuery, Request = request });

        BatchExecuteResponse response = await writer.WaitFor(m => m.RequestId == 1 && m.PayloadCase is
            BatchExecuteResponse.PayloadOneofCase.NonQuery or BatchExecuteResponse.PayloadOneofCase.Error);

        reader.Complete();
        await server;
        return response.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Error ? response.Error.Message : null;
    }

    private ExecuteSQLController Rest(string sql, TxnHandle? handle)
    {
        byte[] body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(
            new { databaseName = database, sql, txnIdPT = handle?.TxnIdPt ?? 0, txnIdCounter = handle?.TxnIdCounter ?? 0 }, WireJson));

        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(body);
        http.Request.ContentLength = body.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();

        return new ExecuteSQLController(executor, coordinator, registry, Logger, Options)
        {
            ControllerContext = new ControllerContext { HttpContext = http },
        };
    }

    private async Task<TxnHandle> Begin(TransactionMode mode = TransactionMode.ReadWrite) =>
        await grpc.StartTransaction(new StartTxnRequest { Database = database, TransactionMode = mode }, new TestServerCallContext());

    private async Task Commit(TxnHandle handle) => await grpc.CommitTransaction(handle, new TestServerCallContext());

    private async Task Rollback(TxnHandle handle) => await grpc.RollbackTransaction(handle, new TestServerCallContext());

    private async Task<InlineFunctionDefinition?> Function() =>
        (await executor.OpenDatabase(database)).Schema.Functions.GetValueOrDefault("f");

    [Test]
    public async Task AFunctionAndItsRevoke_InOneTransaction_CommitTogether([Values] Transport transport)
    {
        TxnHandle handle = await Begin();
        Assert.IsNull(await Send(transport, CreateFunction, handle));
        Assert.IsNull(await Send(transport, Revoke, handle));
        Assert.IsNull(await Function(), "nothing is there before the commit");

        await Commit(handle);
        Assert.AreEqual(false, (await Function())!.PublicExecute);
    }

    [Test]
    public async Task ARevokeAlone_EndsWithItsTransaction([Values] Transport transport)
    {
        Assert.IsNull(await Send(transport, CreateFunction));

        TxnHandle handle = await Begin();
        Assert.IsNull(await Send(transport, Revoke, handle));
        Assert.IsNull((await Function())!.PublicExecute);
        await Rollback(handle);
        Assert.IsNull((await Function())!.PublicExecute, "a ROLLBACK takes it back");

        handle = await Begin();
        Assert.IsNull(await Send(transport, Revoke, handle));
        await Commit(handle);
        Assert.AreEqual(false, (await Function())!.PublicExecute);
    }

    [Test]
    public async Task OutsideATransaction_ItCommitsAtOnce([Values] Transport transport)
    {
        Assert.IsNull(await Send(transport, CreateFunction));
        Assert.IsNull(await Send(transport, Revoke));
        Assert.AreEqual(false, (await Function())!.PublicExecute);
    }

    [Test]
    public async Task AReadOnlyTransaction_RefusesIt([Values] Transport transport)
    {
        Assert.IsNull(await Send(transport, CreateFunction));

        TxnHandle handle = await Begin(TransactionMode.ReadOnly);
        StringAssert.Contains("cannot execute REVOKE in a read-only transaction", await Send(transport, Revoke, handle));
        Assert.IsNull((await Function())!.PublicExecute);
    }
}
