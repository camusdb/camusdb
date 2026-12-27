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
using System.Threading;
using System.Threading.Tasks;

using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Logging;

using Kahuna;
using Kahuna.Shared.KeyValue;

using NUnit.Framework;

using CamusDB.App.Controllers;
using CamusDB.App.Grpc;
using CamusDB.App.Models;
using CamusDB.App.Services;
using CamusDB.Core;
using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsValidator;
using CamusDB.Core.Transactions;
using CamusDB.Grpc;
using CamusDB.Tests.Grpc;
using CamusDB.Tests.Storage;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// A request that names an explicit transaction and fails before its statement reaches the engine: SQL
/// that does not parse, a prepared-statement field that is not allowed, a server-level query that fails.
/// The engine never sees such a statement, so the transport must end the transaction itself. Otherwise a
/// client that ignores the error commits the writes before and after the failed statement.
///
/// <para>Each test drives the real REST controller or gRPC service and reads the committed rows back.
/// The rule for a statement that fails inside the engine is in
/// <see cref="TestFailedStatementAbortsTransaction"/>.</para>
/// </summary>
[TestFixture]
internal sealed class TestFailedRequestEndsTransaction : BaseTest
{
    /// <summary>Each entry point that parses SQL for an explicit transaction.</summary>
    public enum Transport { RestQuery, RestQueryStream, RestNonQuery, RestDdl, GrpcQuery, GrpcNonQuery, GrpcDdl, GrpcBatchQuery, GrpcBatchNonQuery }

    private static readonly JsonSerializerOptions WireJson = new() { PropertyNamingPolicy = JsonNamingPolicy.CamelCase };

    /// <summary>The seeded row.</summary>
    private static readonly (long, long)[] Seed = [(1, 150)];

    private ILogger<ICamusDB> Logger => logger;

    /// <summary>The options of the REST controllers. A test that turns authentication on replaces them.</summary>
    private CamusDBOptions hostOptions = null!;

    private CommandExecutor executor = null!;
    private HttpTransactionCoordinator coordinator = null!;
    private PreparedStatementRegistry registry = null!;
    private CamusSqlService sqlService = null!;
    private CamusRowsService rowsService = null!;

    /// <summary>A database whose <c>accounts</c> table holds one row, id 1 with balance 150.</summary>
    private string database = "";

    [SetUp]
    public async Task SetUpTransports()
    {
        executor = new(new CommandValidator(Options), new CatalogsManager(logger), logger, Options,
            sharedNode: TestNode!, registry: sharedRegistry!, isClusterMode: false);
        coordinator = new(executor);
        registry = new(Options);
        hostOptions = Options;
        sqlService = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), Options);
        rowsService = new(executor, coordinator, logger, Options);

        database = "frtx" + Guid.NewGuid().ToString("n");
        await executor.CreateDatabase(new CreateDatabaseTicket(name: database, ifNotExists: false));
        TrackDatabase(database, executor);

        await sqlService.ExecuteDdl(
            new SqlRequest { Database = database, Sql = "CREATE TABLE accounts (id INT64 PRIMARY KEY, balance INT64 NOT NULL)" }, new TestServerCallContext());
        await sqlService.ExecuteNonQuery(
            new SqlRequest { Database = database, Sql = "INSERT INTO accounts (id, balance) VALUES (1, 150)" }, new TestServerCallContext());
    }

    [TearDown]
    public async Task TearDownTransports()
    {
        try { await executor.DisposeAsync(); } catch { }
    }

    // ─── Transport helpers ────────────────────────────────────────────────────

    /// <summary>The answer of one statement: a null code when it ran.</summary>
    private readonly record struct Answer(string? Code, string? Message);

    private static Answer Of(string? status, string? code, string? message) => status == "ok" ? default : new Answer(code, message);

    private ExecuteSQLController Rest(object body) =>
        new(executor, coordinator, registry, Logger, hostOptions) { ControllerContext = Context(body) };

    private static ControllerContext Context(object body)
    {
        byte[] bytes = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(body, WireJson));
        DefaultHttpContext http = new();
        http.Request.Body = new MemoryStream(bytes);
        http.Request.ContentLength = bytes.Length;
        http.Request.IsHttps = true;
        http.Response.Body = new MemoryStream();
        return new ControllerContext { HttpContext = http };
    }

    /// <summary>Sends <paramref name="body"/> to the REST SQL endpoint that <paramref name="transport"/> names.</summary>
    private async Task<Answer> SendRest(Transport transport, object body)
    {
        ExecuteSQLController controller = Rest(body);

        switch (transport)
        {
            case Transport.RestQuery:
                {
                    ExecuteSQLQueryResponse response = (ExecuteSQLQueryResponse)(await controller.ExecuteSQLQuery()).Value!;
                    return Of(response.Status, response.Code, response.Message);
                }

            case Transport.RestQueryStream:
                {
                    await controller.ExecuteSQLQueryStream();
                    controller.Response.Body.Position = 0;
                    using StreamReader reader = new(controller.Response.Body);

                    // The last line is the trailer of a stream, or the whole error body.
                    string last = (await reader.ReadToEndAsync()).Split('\n', StringSplitOptions.RemoveEmptyEntries)[^1];
                    using JsonDocument json = JsonDocument.Parse(last);
                    JsonElement root = json.RootElement;
                    return Of(
                        root.GetProperty("status").GetString(),
                        root.TryGetProperty("code", out JsonElement code) ? code.GetString() : null,
                        root.TryGetProperty("message", out JsonElement message) ? message.GetString() : null);
                }

            case Transport.RestNonQuery:
                {
                    ExecuteNonSQLQueryResponse response = (ExecuteNonSQLQueryResponse)(await controller.ExecuteNonSQLQuery()).Value!;
                    return Of(response.Status, response.Code, response.Message);
                }

            case Transport.RestDdl:
                {
                    ExecuteDDLSQLResponse response = (ExecuteDDLSQLResponse)(await controller.ExecuteSQLDDL()).Value!;
                    return Of(response.Status, response.Code, response.Message);
                }

            default:
                throw new ArgumentOutOfRangeException(nameof(transport), transport, "not a REST transport");
        }
    }

    /// <summary>Sends <paramref name="request"/> to the gRPC entry point that <paramref name="transport"/> names.</summary>
    private async Task<Answer> SendGrpc(Transport transport, SqlRequest request)
    {
        try
        {
            switch (transport)
            {
                case Transport.GrpcQuery:
                    await sqlService.ExecuteQuery(request, new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext());
                    return default;

                case Transport.GrpcNonQuery:
                    await sqlService.ExecuteNonQuery(request, new TestServerCallContext());
                    return default;

                case Transport.GrpcDdl:
                    await sqlService.ExecuteDdl(request, new TestServerCallContext());
                    return default;

                case Transport.GrpcBatchQuery:
                    return (await SendBatch((BatchStatementKind.Query, request)))[0];

                case Transport.GrpcBatchNonQuery:
                    return (await SendBatch((BatchStatementKind.NonQuery, request)))[0];

                default:
                    throw new ArgumentOutOfRangeException(nameof(transport), transport, "not a gRPC transport");
            }
        }
        catch (global::Grpc.Core.RpcException error)
        {
            return new Answer(error.Trailers.GetValue("camus-error-code"), error.Status.Detail);
        }
    }

    /// <summary>
    /// Sends the ops on one batch stream without awaiting an answer in between, then returns the answers
    /// in op order.
    /// </summary>
    private async Task<Answer[]> SendBatch(params (BatchStatementKind Kind, SqlRequest Request)[] ops)
    {
        ChannelAsyncStreamReader<BatchExecuteRequest> reader = new();
        ObservingStreamWriter<BatchExecuteResponse> writer = new();
        Task server = sqlService.BatchExecute(reader, writer, new TestServerCallContext());

        for (int i = 0; i < ops.Length; i++)
            reader.Push(new BatchExecuteRequest { RequestId = i + 1, Kind = ops[i].Kind, Request = ops[i].Request });

        Answer[] answers = new Answer[ops.Length];
        for (int i = 0; i < ops.Length; i++)
        {
            int id = i + 1;
            BatchExecuteResponse response = await writer.WaitFor(m => m.RequestId == id && m.PayloadCase is
                BatchExecuteResponse.PayloadOneofCase.NonQuery or BatchExecuteResponse.PayloadOneofCase.QueryComplete or
                BatchExecuteResponse.PayloadOneofCase.CommitReply or BatchExecuteResponse.PayloadOneofCase.RollbackReply or
                BatchExecuteResponse.PayloadOneofCase.Error);

            if (response.PayloadCase == BatchExecuteResponse.PayloadOneofCase.Error)
                answers[i] = new Answer(response.Error.Code, response.Error.Message);
        }

        reader.Complete();
        await server;
        return answers;
    }

    private static bool IsRest(Transport transport) => transport <= Transport.RestDdl;

    /// <summary>Sends <paramref name="sql"/> over <paramref name="transport"/> in the transaction of <paramref name="handle"/>.</summary>
    private Task<Answer> Send(Transport transport, string sql, TxnHandle handle) =>
        IsRest(transport)
            ? SendRest(transport, new { databaseName = database, sql, txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter })
            : SendGrpc(transport, InTransaction(sql, handle));

    private SqlRequest InTransaction(string sql, TxnHandle handle) => new() { Database = database, Sql = sql, TxnHandle = handle };

    /// <summary>Adds to the balance in the transaction, over the statement endpoint of the transport's family.</summary>
    private Task<Answer> AddToBalance(Transport transport, long amount, TxnHandle handle) =>
        Send(
            IsRest(transport) ? Transport.RestNonQuery : transport >= Transport.GrpcBatchQuery ? Transport.GrpcBatchNonQuery : Transport.GrpcNonQuery,
            $"UPDATE accounts SET balance = balance + {amount} WHERE id = 1", handle);

    private async Task<TxnHandle> Begin() =>
        await sqlService.StartTransaction(new StartTxnRequest { Database = database }, new TestServerCallContext());

    /// <summary>Commits over the transaction endpoint of the transport's family.</summary>
    private async Task<Answer> Commit(Transport transport, TxnHandle handle)
    {
        if (IsRest(transport))
        {
            TransactionsController controller = new(executor, coordinator, Logger, Options)
            {
                ControllerContext = Context(new { databaseName = database, txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter }),
            };
            CommitTransactionResponse response = (CommitTransactionResponse)(await controller.CommitTransaction()).Value!;
            return Of(response.Status, response.Code, response.Message);
        }

        if (transport >= Transport.GrpcBatchQuery)
            return (await SendBatch((BatchStatementKind.Commit, new SqlRequest { TxnHandle = handle })))[0];

        try
        {
            await sqlService.CommitTransaction(handle, new TestServerCallContext());
            return default;
        }
        catch (global::Grpc.Core.RpcException error)
        {
            return new Answer(error.Trailers.GetValue("camus-error-code"), error.Status.Detail);
        }
    }

    /// <summary>The committed (id, balance) pairs of <c>accounts</c>, by id.</summary>
    private async Task<(long, long)[]> Accounts()
    {
        CapturingStreamWriter<QueryStreamMessage> writer = new();
        await sqlService.ExecuteQuery(
            new SqlRequest { Database = database, Sql = "SELECT id, balance FROM accounts ORDER BY id" }, writer, new TestServerCallContext());
        return writer.Written
            .Where(m => m.PayloadCase == QueryStreamMessage.PayloadOneofCase.Row)
            .Select(m => (m.Row.Values[0].Int64Value, m.Row.Values[1].Int64Value))
            .ToArray();
    }

    private static void AssertRan(Answer answer) => Assert.IsNull(answer.Code, answer.Message);

    private static void AssertUnknownTransaction(Answer answer)
    {
        Assert.AreEqual(CamusDBErrorCodes.InvalidInput, answer.Code, answer.Message);
        StringAssert.Contains("Unknown transaction", answer.Message);
    }

    /// <summary>
    /// A write, the failed request, a second write and a commit, as a client that ignores errors sends
    /// them. The failed request must report its own error, and nothing of the transaction may be stored.
    /// </summary>
    private async Task AssertFailureEndsTheTransaction(Transport transport, Func<TxnHandle, Task<Answer>> failingRequest, string expectedCode)
    {
        TxnHandle handle = await Begin();
        AssertRan(await AddToBalance(transport, 10, handle));

        Answer failure = await failingRequest(handle);
        Assert.AreEqual(expectedCode, failure.Code, failure.Message);

        AssertUnknownTransaction(await AddToBalance(transport, 5, handle));
        AssertUnknownTransaction(await Commit(transport, handle));

        Assert.DoesNotThrowAsync(
            () => sqlService.RollbackTransaction(handle, new TestServerCallContext()), "the client's ROLLBACK succeeds");
        CollectionAssert.AreEqual(Seed, await Accounts(), "no write of the transaction is stored");
        Assert.AreEqual(0, coordinator.OpenExplicitCount, "the transaction gave its slot back");
    }

    // ─── SQL that does not parse ──────────────────────────────────────────────

    /// <summary>
    /// A syntax error, an unterminated literal, and a SET TRANSACTION that the parser itself refuses.
    /// </summary>
    private static IEnumerable<TestCaseData> UnparsableStatements()
    {
        foreach (Transport transport in Enum.GetValues<Transport>())
        {
            yield return new TestCaseData(transport, "UPDATE accounts SET balanc = 1 WHERE", CamusDBErrorCodes.SqlSyntaxError);
            yield return new TestCaseData(transport, "SELECT 'abc", CamusDBErrorCodes.SqlSyntaxError);
            yield return new TestCaseData(transport, "SET TRANSACTION ISOLATION LEVEL READ COMMITTED READ ONLY", CamusDBErrorCodes.InvalidInput);
        }
    }

    [TestCaseSource(nameof(UnparsableStatements))]
    public Task AStatementThatDoesNotParse_BetweenTwoWrites_StoresNeither(Transport transport, string sql, string expectedCode) =>
        AssertFailureEndsTheTransaction(transport, handle => Send(transport, sql, handle), expectedCode);

    /// <summary>
    /// The three ops and the commit leave the client before any answer arrives, so the order of the
    /// server alone decides that the failed op ends the transaction.
    /// </summary>
    [Test]
    public async Task APipelinedBatch_WithASyntaxError_StoresNothing()
    {
        TxnHandle handle = await Begin();

        Answer[] answers = await SendBatch(
            (BatchStatementKind.NonQuery, InTransaction("UPDATE accounts SET balance = balance + 10 WHERE id = 1", handle)),
            (BatchStatementKind.NonQuery, InTransaction("UPDATE accounts SET balanc = 1 WHERE", handle)),
            (BatchStatementKind.NonQuery, InTransaction("UPDATE accounts SET balance = balance + 5 WHERE id = 1", handle)),
            (BatchStatementKind.Commit, new SqlRequest { TxnHandle = handle }));

        AssertRan(answers[0]);
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, answers[1].Code, answers[1].Message);
        AssertUnknownTransaction(answers[2]);
        AssertUnknownTransaction(answers[3]);
        CollectionAssert.AreEqual(Seed, await Accounts());
    }

    [Test]
    public async Task ASyntaxError_WithoutATransaction_LeavesOtherTransactionsAlone([Values] Transport transport)
    {
        TxnHandle bystander = await Begin();
        AssertRan(await AddToBalance(transport, 10, bystander));

        Answer failure = await Send(transport, "UPDATE accounts SET balanc = 1 WHERE", new TxnHandle());
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, failure.Code, failure.Message);

        AssertRan(await Commit(transport, bystander));
        CollectionAssert.AreEqual(new[] { (1L, 160L) }, await Accounts());
    }

    // ─── Requests refused before their SQL is read ────────────────────────────

    /// <summary>Positional values belong to a prepared statement; an inline request that carries them is refused.</summary>
    [Test]
    public Task PositionalParameters_WithoutAPreparedStatement_EndTheTransaction([Values] Transport transport) =>
        AssertFailureEndsTheTransaction(transport, handle =>
        {
            const string sql = "UPDATE accounts SET balance = 0 WHERE id = 1";
            if (IsRest(transport))
                return SendRest(transport, new
                {
                    databaseName = database, sql, txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter,
                    positionalParameters = new object[] { new { type = (int)ColumnType.Integer64, longValue = 1L } },
                });

            SqlRequest request = InTransaction(sql, handle);
            request.PositionalParameters.Add(new Value { Int64Value = 1 });
            return SendGrpc(transport, request);
        }, CamusDBErrorCodes.InvalidInput);

    [Test]
    public Task AnUnknownIsolationLevel_EndsTheTransaction(
        [Values(Transport.RestQuery, Transport.RestNonQuery, Transport.RestDdl)] Transport transport) =>
        AssertFailureEndsTheTransaction(transport, handle => SendRest(transport, new
        {
            databaseName = database,
            sql = transport == Transport.RestDdl ? "CREATE TABLE never_made (id INT64 PRIMARY KEY)" : "SELECT id FROM accounts",
            isolationLevel = "NoSuchLevel",
            txnIdPT = handle.TxnIdPt,
            txnIdCounter = handle.TxnIdCounter,
        }), CamusDBErrorCodes.InvalidInput);

    /// <summary>
    /// An unknown handle is routine: the client prepares the statement again and replays it on the same
    /// transaction, so the transaction must survive the refusal.
    /// </summary>
    [Test]
    public async Task AnUnknownPreparedStatement_LeavesTheTransactionOpen_ForTheReplay(
        [Values(Transport.RestQuery, Transport.RestQueryStream, Transport.RestNonQuery, Transport.GrpcBatchQuery, Transport.GrpcBatchNonQuery)] Transport transport)
    {
        TxnHandle handle = await Begin();
        AssertRan(await AddToBalance(transport, 10, handle));

        Answer miss = IsRest(transport)
            ? await SendRest(transport, new { statementId = "nosuch.handle", txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter })
            : await SendGrpc(transport, new SqlRequest { StatementId = 99, TxnHandle = handle });
        Assert.AreEqual(CamusDBErrorCodes.UnknownPreparedStatement, miss.Code, miss.Message);

        AssertRan(await AddToBalance(transport, 5, handle));
        AssertRan(await Commit(transport, handle));
        CollectionAssert.AreEqual(new[] { (1L, 165L) }, await Accounts());
    }

    // ─── Statements that run without the transaction ──────────────────────────

    /// <summary>A server-level query runs without the transaction, and its failure ends it like any other.</summary>
    [Test]
    public Task AServerLevelQueryThatFails_EndsTheTransaction(
        [Values(Transport.RestQuery, Transport.RestQueryStream, Transport.GrpcQuery, Transport.GrpcBatchQuery)] Transport transport) =>
        AssertFailureEndsTheTransaction(
            transport, handle => Send(transport, "SHOW TABLES FROM no_such_database", handle), CamusDBErrorCodes.DatabaseDoesntExist);

    /// <summary>
    /// A cancel is documented to run beside the transaction. Its target can end first, and that must not
    /// cost the client its own work.
    /// </summary>
    [Test]
    public async Task ACancelThatFindsNoQuery_LeavesTheTransactionOpen(
        [Values(Transport.RestNonQuery, Transport.RestDdl, Transport.GrpcNonQuery, Transport.GrpcDdl, Transport.GrpcBatchNonQuery)] Transport transport)
    {
        TxnHandle handle = await Begin();
        AssertRan(await AddToBalance(transport, 10, handle));

        Answer miss = await Send(transport, "CANCEL QUERY '1-999999'", handle);
        Assert.IsNotNull(miss.Code, "the query does not exist");

        AssertRan(await Commit(transport, handle));
        CollectionAssert.AreEqual(new[] { (1L, 160L) }, await Accounts());
    }

    // ─── Row endpoints ────────────────────────────────────────────────────────

    /// <summary>
    /// The table of a row request is opened before the engine runs a statement on the transaction, so the
    /// engine cannot abort it for a table that does not exist.
    /// </summary>
    [Test]
    public Task AGrpcRowRequest_ThatNamesAnUnknownTable_EndsTheTransaction(
        [Values("Query", "QueryById", "UpdateById", "DeleteById")] string rpc) =>
        AssertFailureEndsTheTransaction(Transport.GrpcNonQuery, async handle =>
        {
            const string table = "no_such_table";
            try
            {
                switch (rpc)
                {
                    case "Query":
                        await rowsService.Query(
                            new RowQueryRequest { Database = database, Table = table, TxnHandle = handle },
                            new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext());
                        break;
                    case "QueryById":
                        await rowsService.QueryById(
                            new RowByIdRequest { Database = database, Table = table, Id = "1", TxnHandle = handle },
                            new CapturingStreamWriter<QueryStreamMessage>(), new TestServerCallContext());
                        break;
                    case "UpdateById":
                        await rowsService.UpdateById(new CamusDB.Grpc.UpdateByIdRequest
                        {
                            Database = database, Table = table, Id = "1", TxnHandle = handle, Values = { ["balance"] = new Value { Int64Value = 1 } },
                        }, new TestServerCallContext());
                        break;
                    default:
                        await rowsService.DeleteById(
                            new RowByIdRequest { Database = database, Table = table, Id = "1", TxnHandle = handle }, new TestServerCallContext());
                        break;
                }
                return default;
            }
            catch (global::Grpc.Core.RpcException error)
            {
                return new Answer(error.Trailers.GetValue("camus-error-code"), error.Status.Detail);
            }
        }, CamusDBErrorCodes.TableDoesntExist);

    [Test]
    public Task ARestInsert_WithoutValues_EndsTheTransaction() =>
        AssertFailureEndsTheTransaction(Transport.RestNonQuery, async handle =>
        {
            InsertController controller = new(executor, coordinator, Logger, Options)
            {
                ControllerContext = Context(new
                {
                    databaseName = database, tableName = "accounts", txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter,
                }),
            };
            InsertResponse response = (InsertResponse)(await controller.Insert()).Value!;
            return Of(response.Status, response.Code, response.Message);
        }, CamusDBErrorCodes.InvalidInput);

    [Test]
    public Task ARestQueryById_ThatFails_EndsTheTransaction() =>
        AssertFailureEndsTheTransaction(Transport.RestNonQuery, async handle =>
        {
            QueryController controller = new(executor, coordinator, Logger, Options)
            {
                ControllerContext = Context(new
                {
                    databaseName = database, tableName = "no_such_table", id = "1", txnIdPT = handle.TxnIdPt, txnIdCounter = handle.TxnIdCounter,
                }),
            };
            QueryResponse response = (QueryResponse)(await controller.QueryById()).Value!;
            return Of(response.Status, response.Code, response.Message);
        }, CamusDBErrorCodes.TableDoesntExist);

    // ─── Authentication ───────────────────────────────────────────────────────

    /// <summary>
    /// A handle is no proof of identity: a caller without credentials gets the authentication error, and the
    /// transaction it names stays open for its owner.
    /// </summary>
    [Test]
    public async Task ACallerThatIsNotAuthenticated_CannotEndTheTransaction(
        [Values(Transport.RestQuery, Transport.RestQueryStream, Transport.RestNonQuery, Transport.RestDdl,
            Transport.GrpcQuery, Transport.GrpcNonQuery, Transport.GrpcDdl)] Transport transport)
    {
        TxnHandle handle = await Begin();
        AssertRan(await AddToBalance(Transport.GrpcNonQuery, 10, handle));

        CamusSqlService open = sqlService;
        hostOptions = Options with { AuthenticationEnabled = true };
        sqlService = new(executor, coordinator, logger, TestHostApplicationLifetime.Instance, new ForegroundRequestGauge(), hostOptions);

        Answer refused = await Send(transport, "UPDATE accounts SET balanc = 1 WHERE", handle);
        Assert.AreEqual(CamusDBErrorCodes.AuthenticationFailed, refused.Code, refused.Message);

        hostOptions = Options;
        sqlService = open;
        AssertRan(await Commit(Transport.GrpcNonQuery, handle));
        CollectionAssert.AreEqual(new[] { (1L, 160L) }, await Accounts());
    }

    // ─── A rollback that fails ────────────────────────────────────────────────

    /// <summary>Test-only: answers every rollback request with no outcome until <see cref="Healthy"/> is set.</summary>
    private sealed class UnresolvedRollbackKahuna(IKahuna inner) : DelegatingKahuna(inner)
    {
        private volatile bool healthy;

        public bool Healthy
        {
            get => healthy;
            set => healthy = value;
        }

        public override Task<KeyValueResponseType> LocateAndRollbackTransaction(TransactionHandle handle, CancellationToken cancellationToken) =>
            healthy ? base.LocateAndRollbackTransaction(handle, cancellationToken) : Task.FromResult(KeyValueResponseType.MustRetry);
    }

    /// <summary>
    /// When the storage layer gives no answer to the rollback, the client still reads the error of its own
    /// statement, and the transaction still refuses the later write and the commit.
    /// </summary>
    [Test]
    public async Task WhenTheRollbackGetsNoAnswer_TheTransactionStillCannotCommit()
    {
        DatabaseDescriptor descriptor = await executor.OpenDatabase(database);
        UnresolvedRollbackKahuna kahuna = new(descriptor.Kahuna.Kahuna);
        using KvTransactionsManager transactions = new(kahuna, Options with { TransactionFinalizeRetryBudgetMs = 0 });

        KvTransaction tx = await transactions.BeginAsync();
        tx.MarkSessionOwned();
        await coordinator.RegisterForTestAsync(transactions, tx, isExplicit: true);
        TxnHandle handle = new() { TxnIdPt = tx.ClientId.L, TxnIdCounter = tx.ClientId.C };
        AssertRan(await AddToBalance(Transport.RestNonQuery, 10, handle));

        Answer failure = await Send(Transport.RestNonQuery, "UPDATE accounts SET balanc = 1 WHERE", handle);
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, failure.Code, "the client reads its own error: " + failure.Message);

        Assert.IsNotNull((await AddToBalance(Transport.RestNonQuery, 5, handle)).Code, "a later write is refused");
        Assert.IsNotNull((await Commit(Transport.RestNonQuery, handle)).Code, "a later commit is refused");

        kahuna.Healthy = true;
        await coordinator.RollbackByIdAsync(handle.TxnIdPt, handle.TxnIdCounter);
        CollectionAssert.AreEqual(Seed, await Accounts());
    }

    // ─── A finalize that owns the transaction ─────────────────────────────────

    /// <summary>
    /// A request that fails while a commit owns the transaction must not touch it: the outcome belongs to
    /// the commit, and a client whose commit got no answer must be able to send it again.
    /// </summary>
    [Test]
    public async Task AFailureBesideACommit_LeavesTheTransactionToTheCommit()
    {
        TxnHandle handle = await Begin();
        AssertRan(await AddToBalance(Transport.RestNonQuery, 10, handle));
        KvTransaction tx = coordinator.GetState(handle.TxnIdPt, handle.TxnIdCounter);

        Assert.IsTrue(coordinator.TryClaimFinalizeForTest(tx));
        Answer failure = await Send(Transport.RestNonQuery, "UPDATE accounts SET balanc = 1 WHERE", handle);
        Assert.AreEqual(CamusDBErrorCodes.SqlSyntaxError, failure.Code, failure.Message);
        Assert.IsNull(tx.RollbackOnlyReason, "the failed request did not abort the transaction under the commit");
        coordinator.ReleaseFinalizeForTest(tx);

        AssertRan(await Commit(Transport.RestNonQuery, handle));
        CollectionAssert.AreEqual(new[] { (1L, 160L) }, await Accounts());
    }
}
