
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core;
using CamusDB.Core.Auth;
using System.Text.Json;
using System.Diagnostics;
using CamusDB.App.Models;
using Microsoft.AspNetCore.Mvc;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Transactions;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.Routing;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.SQLParser;
using CamusDB.App.Services;
using Kahuna.Shared.KeyValue;

namespace CamusDB.App.Controllers;

[ApiController]
public sealed class ExecuteSQLController : CommandsController
{
    private readonly PreparedStatementRegistry preparedStatements;

    private readonly StatementRoutingResolver? routing;

    /// <param name="routing">
    /// Optional and last so the many positional construction sites (tests included) stay valid;
    /// null means this controller never emits routing metadata, which is also the correct behavior
    /// for a harness that did not register the resolver.
    /// </param>
    public ExecuteSQLController(
        CommandExecutor executor,
        HttpTransactionCoordinator transactions,
        PreparedStatementRegistry preparedStatements,
        ILogger<ICamusDB> logger, CamusDBOptions options,
        StatementRoutingResolver? routing = null) : base(executor, transactions, logger, options)
    {
        this.preparedStatements = preparedStatements;
        this.routing = routing;
    }

    /// <summary>
    /// A collector for the statement's routing metadata when the request negotiated it and this
    /// node emits advice, else null so the engine pays one null check and nothing more. Autocommit
    /// paths only: an explicit transaction is pinned to its endpoint, so advice for its statements
    /// would only be usable for later transactions and is deferred until measured demand exists.
    /// </summary>
    private StatementRoutingCollector? BeginRoutingCollection(ExecuteSQLRequest request)
        => routing is not null
           && request.RoutingAcceptVersion == StatementRoutingAdvice.WireVersion
           && routing.EmissionEnabled
            ? new StatementRoutingCollector()
            : null;

    /// <summary>
    /// Resolves the response's routing metadata. Best-effort by contract: the statement already
    /// committed, so a metadata failure returns null rather than surfacing — converting a
    /// committed success into an error here would invite a double-applying client retry.
    /// </summary>
    private SqlRoutingMetadataDto? ResolveRoutingDto(DatabaseDescriptor? database, StatementRoutingCollector? collector)
    {
        if (routing is null || collector is null)
            return null;

        try
        {
            return SqlRoutingMetadataDto.From(routing.Resolve(database, collector));
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// What a request executes, after either reading it off the body (inline) or recovering it from
    /// a prepared statement. <see cref="RootType"/> is what makes the indirection worth having: the
    /// handlers below need the statement's root node to route it, and an inline request can only
    /// answer that by parsing the SQL again — uncached — on every single request.
    /// <see cref="RefusedCommand"/> is the answer of <see cref="SqlEndpointRule.RefusedCommand"/>, which only
    /// the query endpoints read.
    /// </summary>
    private readonly record struct ResolvedSql(
        string Database,
        string Sql,
        Dictionary<string, ColumnValue>? Parameters,
        NodeType RootType,
        bool ServerLevel,
        string? RefusedCommand);

    /// <summary>
    /// Resolves one request to the (database, sql, parameters, root node) it executes.
    ///
    /// <para>Call this <b>once</b>, outside any serializable retry body. Re-resolving inside a retry
    /// would let a concurrent close or an idle expiry turn a retryable conflict into an
    /// unknown-statement failure part-way through a replay.</para>
    /// </summary>
    private ResolvedSql Resolve(ExecuteSQLRequest request, Principal? principal)
    {
        if (string.IsNullOrEmpty(request.StatementId))
        {
            if (request.PositionalParameters is { Count: > 0 })
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "'positionalParameters' requires a 'statementId'; an inline request binds by name");

            string sql = request.Sql ?? "";
            NodeAst ast = executor.ParseSql(sql);
            return new ResolvedSql(
                request.DatabaseName ?? "", sql, request.Parameters, ast.nodeType, StatementScope.IsServerLevelQuery(ast),
                SqlEndpointRule.RefusedCommand(ast));
        }

        PreparedStatementBinder.ValidateNoInlineFields(
            hasSql: !string.IsNullOrEmpty(request.Sql),
            hasDatabase: !string.IsNullOrEmpty(request.DatabaseName),
            hasParameters: request.Parameters is { Count: > 0 });

        PreparedStatement statement = preparedStatements.Resolve(principal, request.StatementId);

        return new ResolvedSql(
            statement.Database,
            statement.Sql,
            PreparedStatementBinder.Bind(statement, request.PositionalParameters, static value => value),
            statement.RootNodeType,
            statement.ServerLevel,
            statement.RefusedCommand);
    }

    /// <summary>
    /// Copies the RETURNING columns and rows of <paramref name="result"/> onto a no-rows response.
    /// Leaves both fields null — and so out of the JSON — when the statement had no RETURNING list or
    /// the request asked for the count only.
    /// </summary>
    private static ExecuteNonSQLQueryResponse WithReturning(ExecuteNonSQLQueryResponse response, ExecuteNonSQLResult result, bool jsonbAsText)
    {
        if (result.ReturningColumns is { } columns && result.ReturningRows is { } rows)
        {
            response.Columns = ColumnSchemaDto.FromSchema(columns, rows, jsonbAsText);
            response.ReturningRows = new PositionalRowSet(rows, columns, jsonbAsText);
        }

        return response;
    }

    /// <summary>
    /// True for a statement the row-returning endpoints must run in a writable autocommit transaction,
    /// not the read-only snapshot a SELECT runs in: an INSERT, UPDATE or DELETE, which reaches those
    /// endpoints only with a RETURNING list, and a <c>SELECT … FOR UPDATE</c>, whose row locks need a
    /// transaction to own them. Its rows are sent only after the commit.
    /// </summary>
    private static bool WritesRows(NodeType rootType) => StatementScope.BeginsWritableTransaction(rootType);

    // The credential redaction runs only when the log level is enabled, so it is not "expensive and
    // unnecessary". CA1873's guard recognition does not extend to the source-generated Log.* form, so
    // it is suppressed here rather than on every call site.
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Performance", "CA1873",
        Justification = "Redaction is guarded by IsEnabled; analyzer does not recognize the source-generated Log method.")]
    private void LogExecutingSqlRedacted(string sql)
    {
        if (logger.IsEnabled(LogLevel.Debug))
            Log.LogExecutingSql(logger, SqlCredentialRedactor.Redact(sql));
    }

    /// <summary>
    /// Logs a deserialized request, never the raw body.
    ///
    /// <para>The raw JSON must not be logged even through <see cref="SqlCredentialRedactor"/>: that
    /// helper reads SQL, and a JSON document is not SQL. JSON doubles a backslash, so an
    /// <c>E'a\'tail'</c> password arrives as <c>E'a\\'tail'</c> and the escape rules terminate the
    /// literal one quote early, leaving real password text in the log. Worse, the body also carries
    /// <c>parameters</c>, and <c>IDENTIFIED BY @p</c> is a supported form — so a bound password is
    /// present in the body with no literal for any SQL-aware redactor to find.</para>
    ///
    /// <para>Only the SQL is logged, redacted; parameter values are never logged — a value is only
    /// identifiable as a credential by the statement it binds to, so no value is safe to log here.
    /// Their count is logged instead, which is what diagnostics actually need.</para>
    /// </summary>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Performance", "CA1873",
        Justification = "Redaction is guarded by IsEnabled; analyzer does not recognize the source-generated Log method.")]
    private void LogRequestRedacted(ExecuteSQLRequest? request)
    {
        if (!logger.IsEnabled(LogLevel.Information))
            return;

        int parameterCount = (request?.Parameters?.Count ?? 0) + (request?.PositionalParameters?.Count ?? 0);

        Log.LogRequestBody(
            logger,
            $"db={request?.DatabaseName ?? ""} params={parameterCount} sql={SqlCredentialRedactor.Redact(request?.Sql)}");
    }

    [HttpPost]
    [Route("/execute-sql-query")]
    public async Task<JsonResult> ExecuteSQLQuery()
    {
        // Server-side wall clock for the whole handler, reported back as ServerTimeMs so a caller
        // can subtract it from its own observed latency to isolate network/connection overhead.
        Stopwatch stopwatch = Stopwatch.StartNew();

        // The client's disconnect signal. It reaches the query through the ticket, and the begin and
        // the retries of an autocommit statement. The commit and the rollback never observe it: a
        // finalize that a disconnect cuts leaves its locks to expire.
        CancellationToken requestAborted = HttpContext.RequestAborted;

        // Set once the statement is resolved. A write answered here (a RETURNING list) must not
        // have a Kahuna failure translated into a retryable code: unlike a read, it is not known to
        // be idempotent.
        bool writesRows = false;

        try
        {
            ExecuteSQLRequest? request = await ReadBodyAsync<ExecuteSQLRequest>(requestAborted).ConfigureAwait(false);
            if (request == null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ExecuteSQLQuery request is not valid");

            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            CamusIsolationLevel? reqLevel;
            CamusTransactionMode? reqMode;
            KeyValueTransactionLocking? reqLocking;
            TransactionPriority? reqPriority;
            ResolvedSql resolved;
            string sql;

            try
            {
                (reqLevel, reqMode, reqLocking, reqPriority) = ParseRequestLevelMode(request);

                // Resolved once, before any retry body: a prepared handle must not be re-looked-up
                // mid-replay, where a concurrent close would turn a conflict into a 404.
                resolved = Resolve(request, principal);
                sql = resolved.Sql;
                writesRows = WritesRows(resolved.RootType);

                LogExecutingSqlRedacted(sql);

                // A server-level query reads the registry, the auth catalog or this process's own
                // state, so it needs neither a database context nor a transaction.
                if (resolved.ServerLevel)
                {
                    QuerySchemaHolder schemaHolder = new();
                    ExecuteSQLTicket ticket = new(
                        txnState: null!,
                        database: resolved.Database,
                        sql: sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        cancellationToken: requestAborted,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);
                    List<QueryResultRow> rows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);
                    PositionalRowSet rowSet = new(rows, schemaHolder.Schema, request.JsonbAsText);
                    return new JsonResult(new ExecuteSQLQueryResponse("ok", rowSet.Count, ColumnSchemaDto.FromSchema(schemaHolder.Schema, rows, request.JsonbAsText), rowSet) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds });
                }
            }
            catch (Exception e)
            {
                // A statement that fails before it runs on its transaction ends that transaction too.
                await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, e).ConfigureAwait(false);
                throw;
            }

            await SqlEndpointRule.EnforceAsync(
                SqlEndpointRule.QueryRefusal(resolved.RefusedCommand, resolved.RootType, SqlTransport.Rest), resolved.RootType,
                transactions, request.TxnIdPT, request.TxnIdCounter).ConfigureAwait(false);

            // Explicit (caller-supplied) transaction — client handles retry and lifecycle. Advice is
            // still emitted when negotiated: it names the statement's table leader so the client can
            // place its next transaction there; it never relocates this one.
            if (request.TxnIdPT > 0)
            {
                using RunningStatement statement = transactions.EnterStatement(request.TxnIdPT, request.TxnIdCounter);
                KvTransaction txnState = statement.Transaction;
                try
                {
                    QuerySchemaHolder schemaHolder = new();
                    StatementRoutingCollector? txnCollector = BeginRoutingCollection(request);
                    ExecuteSQLTicket ticket = new(
                        txnState: txnState,
                        database: resolved.Database,
                        sql: sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        cancellationToken: requestAborted,
                        routing: txnCollector,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);
                    List<QueryResultRow> rows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);
                    PositionalRowSet rowSet = new(rows, schemaHolder.Schema, request.JsonbAsText);
                    ExecuteSQLQueryResponse txnResponse = new("ok", rowSet.Count, ColumnSchemaDto.FromSchema(schemaHolder.Schema, rows, request.JsonbAsText), rowSet) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds };
                    txnResponse.Routing = ResolveRoutingDto(database, txnCollector);
                    return new JsonResult(txnResponse);
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    throw;
                }
            }

            // Autocommit: retry transparently on transient serialization failures when the
            // resolved level is Serializable; run once for Read Committed.
            List<QueryResultRow> resultRows = [];
            List<ColumnSchemaDto> resultColumns = [];
            IReadOnlyList<DerivedColumnSchema> resultSchema = [];
            Kommander.Time.HLCTimestamp causalToken = default;
            CacheMetadataHolder cacheMeta = new();
            StatementRoutingCollector? routingCollector = BeginRoutingCollection(request);
            DatabaseDescriptor? routingDb = null;

            async Task AutocommitBody(CancellationToken ct)
            {
                // A write with RETURNING begins the same writable transaction the no-rows
                // endpoint begins for it; every other statement here reads from a snapshot.
                KvTransaction tx = writesRows
                    ? await transactions.StartAsync(
                        resolved.Database, reqLevel, reqMode, reqLocking, priority: reqPriority,
                        cancellationToken: ct).ConfigureAwait(false)
                    : await transactions.BeginReadOnlyAsync(
                        resolved.Database, request.CausalToken,
                        declaredReadOnly: reqMode == CamusTransactionMode.ReadOnly).ConfigureAwait(false);
                try
                {
                    QuerySchemaHolder schemaHolder = new();
                    ExecuteSQLTicket ticket = new(
                        txnState: tx,
                        database: resolved.Database,
                        sql: sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        cancellationToken: requestAborted,
                        routing: routingCollector,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    // Fully buffer the decoded, transaction-independent rows, THEN commit — so a
                    // serializable retry can restart cleanly (no bytes are written until the
                    // response is serialized after this handler returns, well after commit). The
                    // collector refuses a result too large to hold, before the commit.
                    (DatabaseDescriptor? db, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket, cacheMeta, schemaHolder).ConfigureAwait(false);
                    List<QueryResultRow> rows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);
                    causalToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                    resultRows = rows;
                    resultColumns = ColumnSchemaDto.FromSchema(schemaHolder.Schema, rows, request.JsonbAsText);
                    resultSchema = schemaHolder.Schema;
                    routingDb = db;
                }
                catch
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }

            CamusIsolationLevel resolvedLevel = reqLevel ?? options.DefaultIsolationLevel;
            if (resolvedLevel == CamusIsolationLevel.Serializable)
                await SerializableRetryHelper.ExecuteAutocommitAsync(AutocommitBody, cancellationToken: requestAborted).ConfigureAwait(false);
            else
                await AutocommitBody(requestAborted).ConfigureAwait(false);

            PositionalRowSet resultSet = new(resultRows, resultSchema, request.JsonbAsText);
            ExecuteSQLQueryResponse queryResponse = new("ok", resultSet.Count, resultColumns, resultSet)
            {
                CausalToken = causalToken.IsNull() ? null : causalToken
            };

            // Surface cache metadata only when the query went through the cache path.
            if (cacheMeta.CacheName is not null)
            {
                queryResponse.CacheStatus = CacheMetadataHolder.ToStatusString(cacheMeta.Status);
                queryResponse.CacheBypassReason = CacheMetadataHolder.ToBypassReasonString(cacheMeta.BypassReason);
                queryResponse.CachedAtHlc = cacheMeta.CachedAtHlc;
                queryResponse.AgeMs = cacheMeta.AgeMs;
                queryResponse.CacheEvictedBy = CacheMetadataHolder.ToEvictedByString(cacheMeta.SeesEveryWrite);
                queryResponse.CacheName = cacheMeta.CacheName;
            }

            queryResponse.Routing = ResolveRoutingDto(routingDb, routingCollector);

            queryResponse.ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds;
            return new JsonResult(queryResponse);
        }
        catch (CamusDBException e)
        {
            LogCommandFailure(e);

            return new JsonResult(new ExecuteSQLQueryResponse("failed", e.Code, e.Message) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = CamusDBErrorCodes.GetHttpStatus(e.Code) };
        }
        catch (Kahuna.KahunaServerException e) when (e.ResponseType == Kahuna.Shared.KeyValue.KeyValueResponseType.StorageCorrupt)
        {
            // A damaged store is not a read that can soon succeed, so it takes no retryable translation,
            // and this holds for a write as much as for a read.
            CamusDBException corrupted = KvScanFailure.Describe(e, "scan");
            LogCommandFailure(corrupted);

            return new JsonResult(new ExecuteSQLQueryResponse("failed", corrupted.Code, corrupted.Message) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = CamusDBErrorCodes.GetHttpStatus(corrupted.Code) };
        }
        catch (Kahuna.KahunaServerException e) when (!writesRows)
        {
            // Same translation as the gRPC query path (StreamQueryAsync): a read Kahuna cannot
            // currently serve — a scan page whose retry budget expired on an unresolved intent — is
            // safe to retry because a read is idempotent, and its message names the failed range.
            // The generic catch below would bury both under an internal error the caller cannot
            // distinguish from corruption. The filter limits it to reads: a write with RETURNING answered
            // here keeps the conservative mapping, as the write and finalize surfaces do.
            LogCommandFailure(new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, e.Message));

            return new JsonResult(new ExecuteSQLQueryResponse("failed", CamusDBErrorCodes.TransactionMustRetry, e.Message) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = CamusDBErrorCodes.GetHttpStatus(CamusDBErrorCodes.TransactionMustRetry) };
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            return new JsonResult(new ExecuteSQLQueryResponse("failed", UnclassifiedErrorCode, LogClientClosedRequest()) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = StatusCodes.Status499ClientClosedRequest };
        }
        catch (Exception e)
        {
            return new JsonResult(new ExecuteSQLQueryResponse("failed", UnclassifiedErrorCode, LogUnclassifiedFailure(e)) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = 500 };
        }
    }

    /// <summary>
    /// Streaming counterpart of <see cref="ExecuteSQLQuery"/>: executes a SELECT / SHOW statement and
    /// writes the result set as newline-delimited JSON (<see cref="QueryStreamNdjsonWriter.ContentType"/>)
    /// instead of one buffered <see cref="ExecuteSQLQueryResponse"/>. Rows are pushed to the transport as
    /// they are pulled from the cursor, so a multi-thousand-row / multi-MB result never materializes in
    /// server memory. This is an additive endpoint — <c>/execute-sql-query</c> keeps its exact buffered
    /// shape, so existing clients are unaffected; only clients that opt into this route see the stream.
    ///
    /// <para>Because bytes can reach the wire before the autocommit transaction commits, a serializable
    /// conflict that surfaces after streaming has started cannot be transparently retried — it is
    /// reported through the failure trailer (see <see cref="QueryStreamNdjsonWriter"/>). Errors that
    /// occur before the first line (parse errors, unknown database) still produce a normal JSON error
    /// body with the correct HTTP status, since nothing has been sent yet.</para>
    /// </summary>
    [HttpPost]
    [Route("/execute-sql-query-stream")]
    public async Task ExecuteSQLQueryStream()
    {
        Stopwatch stopwatch = Stopwatch.StartNew();
        CancellationToken ct = HttpContext.RequestAborted;

        ExecuteSQLRequest? request;
        string sql;
        ResolvedSql resolved;
        Principal? principal = null;

        // Setup phase: anything that throws here happens before a single byte is on the wire, so it
        // can still be reported as a normal JSON error response with the correct HTTP status code.
        try
        {
            request = await ReadBodyAsync<ExecuteSQLRequest>(ct).ConfigureAwait(false);
            if (request == null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ExecuteSQLQuery request is not valid");

            // Resolve the principal in the setup phase so an auth failure is a clean 401 before any
            // stream bytes are written.
            principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            // Resolving a prepared handle belongs in the setup phase: an unknown or expired handle
            // must fail before the 200 header goes out, so it stays a clean JSON 404 instead of an
            // in-band trailer error the client can only discover at the end of the stream.
            try
            {
                resolved = Resolve(request, principal);
            }
            catch (Exception e)
            {
                // A statement that fails before it runs on its transaction ends that transaction too.
                await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, e).ConfigureAwait(false);
                throw;
            }

            await SqlEndpointRule.EnforceAsync(
                SqlEndpointRule.QueryRefusal(resolved.RefusedCommand, resolved.RootType, SqlTransport.Rest), resolved.RootType,
                transactions, request.TxnIdPT, request.TxnIdCounter).ConfigureAwait(false);

            sql = resolved.Sql;
            LogExecutingSqlRedacted(sql);
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            EndClosedStream();
            return;
        }
        catch (Exception e)
        {
            await WriteSetupErrorAsync(e, stopwatch).ConfigureAwait(false);
            return;
        }

        await using Utf8JsonWriter jsonWriter = new(Response.BodyWriter, new JsonWriterOptions { SkipValidation = true });
        QueryStreamNdjsonWriter ndjson = new(jsonWriter, Response.BodyWriter, request.JsonbAsText);

        int total = 0;
        Kommander.Time.HLCTimestamp causalToken = default;

        // Ends after the trailer is flushed: the last rows of a slow client leave with that flush.
        RunningStatement statement = default;

        try
        {
            // A server-level query reads the registry, the auth catalog or this process's own
            // state, so it needs neither a database context nor a transaction.
            if (resolved.ServerLevel)
            {
                ExecuteSQLTicket ticket = new(
                    txnState: null!,
                    database: resolved.Database,
                    sql: sql,
                    parameters: resolved.Parameters,
                    principal: principal,
                    cancellationToken: ct,
                    discardReturningRows: request.DiscardReturningRows
                );

                try
                {
                    (_, total) = await StreamQueryRowsAsync(ticket, ndjson, ct).ConfigureAwait(false);
                }
                catch (Exception e)
                {
                    // The query runs without the transaction the request names, and its failure still ends it.
                    await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, e).ConfigureAwait(false);
                    throw;
                }
            }
            // Explicit (caller-supplied) transaction — client owns commit/rollback and retry.
            else if (request.TxnIdPT > 0)
            {
                statement = transactions.EnterStatement(request.TxnIdPT, request.TxnIdCounter);
                KvTransaction txnState = statement.Transaction;
                try
                {
                    ExecuteSQLTicket ticket = new(
                        txnState: txnState,
                        database: resolved.Database,
                        sql: sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        cancellationToken: ct,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    (_, total) = await StreamQueryRowsAsync(ticket, ndjson, ct).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    throw;
                }
            }
            // Autocommit write with RETURNING: no byte may reach the wire before its
            // commit. It runs fully buffered — the same begin, retry and commit as the buffered
            // endpoint — and its rows are streamed only after the commit.
            else if (WritesRows(resolved.RootType))
            {
                (IReadOnlyList<DerivedColumnSchema> schema, List<QueryResultRow> rows, causalToken) =
                    await ExecuteAutocommitWriteReturningAsync(request, resolved, principal, ct).ConfigureAwait(false);

                Response.StatusCode  = 200;
                Response.ContentType = QueryStreamNdjsonWriter.ContentType;
                ndjson.WriteHeader(schema, rows);

                foreach (QueryResultRow row in rows)
                {
                    ndjson.WriteRow(row, schema);
                    total++;

                    if ((total & 0x7F) == 0)
                        await Response.BodyWriter.FlushAsync(ct).ConfigureAwait(false);
                }
            }
            // Autocommit: single attempt — streaming forfeits the buffered path's transparent
            // serializable retry, because rows may already be on the wire before commit.
            else
            {
                // The read-only snapshot holds no Kahuna session and no lock, so only the read
                // below observes the client's disconnect. A request that asked for ReadOnly makes it
                // a declared read-only transaction, which refuses nextval() and setval().
                bool declaredReadOnly = ParseRequestLevelMode(request).mode == CamusTransactionMode.ReadOnly;
                KvTransaction tx = await transactions.BeginReadOnlyAsync(
                    resolved.Database, request.CausalToken, declaredReadOnly).ConfigureAwait(false);
                try
                {
                    ExecuteSQLTicket ticket = new(
                        txnState: tx,
                        database: resolved.Database,
                        sql: sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        cancellationToken: ct,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    (DatabaseDescriptor? db, int count) = await StreamQueryRowsAsync(ticket, ndjson, ct).ConfigureAwait(false);
                    total = count;
                    causalToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }

            ndjson.WriteTrailer(new QueryStreamTrailer
            {
                Status       = "ok",
                Total        = total,
                CausalToken  = causalToken.IsNull() ? null : causalToken,
                ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds,
            });
            await Response.BodyWriter.FlushAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            EndClosedStream();
        }
        catch (Exception e)
        {
            logger.LogError("{Name}: {Message}\n{StackTrace}", e.GetType().Name, e.Message, e.StackTrace);

            if (ndjson.HeaderWritten)
            {
                // The 200 header (and possibly rows) is already on the wire — the status can no longer
                // change, so report the failure in-band as the terminal trailer line.
                (string code, string message) = ToErrorCodeMessage(e);
                try
                {
                    ndjson.WriteTrailer(new QueryStreamTrailer
                    {
                        Status       = "failed",
                        Total        = total,
                        Code         = code,
                        Message      = message,
                        ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds,
                    });
                    await Response.BodyWriter.FlushAsync(ct).ConfigureAwait(false);
                }
                catch
                {
                    // Client already gone — nothing more we can do.
                }
            }
            else
            {
                // Failure before the first line (e.g. unknown database/table): nothing is on the wire,
                // so emit a normal JSON error body with the correct HTTP status.
                await WriteSetupErrorAsync(e, stopwatch).ConfigureAwait(false);
            }
        }
        finally
        {
            statement.Dispose();
        }
    }

    /// <summary>
    /// Runs an autocommit write with a RETURNING list for the stream endpoint and returns its schema, its
    /// rows and the commit's causal token. Every row is buffered and the transaction is committed
    /// before this returns, so a Serializable conflict can be retried from a fresh transaction with
    /// nothing on the wire. The rows come from the attempt that committed. The client's disconnect
    /// reaches the begin, the statement and the retries, and never the commit or the rollback.
    /// </summary>
    private async Task<(IReadOnlyList<DerivedColumnSchema> Schema, List<QueryResultRow> Rows, Kommander.Time.HLCTimestamp CausalToken)>
        ExecuteAutocommitWriteReturningAsync(ExecuteSQLRequest request, ResolvedSql resolved, Principal? principal, CancellationToken requestAborted)
    {
        (CamusIsolationLevel? level, CamusTransactionMode? mode, KeyValueTransactionLocking? locking, TransactionPriority? priority) =
            ParseRequestLevelMode(request);

        IReadOnlyList<DerivedColumnSchema> schema = [];
        List<QueryResultRow> rows = [];
        Kommander.Time.HLCTimestamp causalToken = default;

        async Task Body(CancellationToken ct)
        {
            KvTransaction tx = await transactions.StartAsync(
                resolved.Database, level, mode, locking, priority: priority, cancellationToken: ct).ConfigureAwait(false);
            try
            {
                QuerySchemaHolder schemaHolder = new();
                ExecuteSQLTicket ticket = new(
                    txnState: tx,
                    database: resolved.Database,
                    sql: resolved.Sql,
                    parameters: resolved.Parameters,
                    principal: principal,
                    cancellationToken: requestAborted,
                    discardReturningRows: request.DiscardReturningRows
                );

                (DatabaseDescriptor? db, IAsyncEnumerable<QueryResultRow> cursor) =
                    await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);
                List<QueryResultRow> attemptRows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);

                causalToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                schema = schemaHolder.Schema;
                rows = attemptRows;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }

        if ((level ?? options.DefaultIsolationLevel) == CamusIsolationLevel.Serializable)
            await SerializableRetryHelper.ExecuteAutocommitAsync(Body, cancellationToken: requestAborted).ConfigureAwait(false);
        else
            await Body(requestAborted).ConfigureAwait(false);

        return (schema, rows, causalToken);
    }

    /// <summary>
    /// Runs the query ticket, writes the schema header, then streams each row through
    /// <paramref name="ndjson"/>, flushing to the network periodically so memory stays bounded and the
    /// client receives rows incrementally. Returns the resolved <see cref="DatabaseDescriptor"/> (so an
    /// autocommit caller can commit) and the streamed row count. The descriptor is <c>null</c> for a
    /// server-level statement, which opens no database; an autocommit caller must therefore commit
    /// through <c>CommitOrReleaseAsync</c>, never by dereferencing it. The header is written only after
    /// <see cref="CommandExecutor.ExecuteSQLQuery"/> succeeds, so a setup failure leaves the response
    /// unstarted and reportable as a clean HTTP error.
    ///
    /// <para>When the schema has an array column whose element type the planner does not know, the
    /// first row is pulled before the header, so the header can declare the element type from it
    /// (<see cref="ColumnSchemaDto.FromSchema"/>). A failure producing that row is then also a clean
    /// HTTP error rather than a failure trailer.</para>
    /// </summary>
    private async Task<(DatabaseDescriptor? Database, int Count)> StreamQueryRowsAsync(
        ExecuteSQLTicket ticket,
        QueryStreamNdjsonWriter ndjson,
        CancellationToken ct)
    {
        QuerySchemaHolder schemaHolder = new();
        (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
            await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);

        IReadOnlyList<DerivedColumnSchema> schema = schemaHolder.Schema;
        int count = 0;

        await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator(ct);

        // An array column the planner could not type takes its element type from the first row, so
        // that row is pulled before the header is written. Only then: every other result keeps
        // writing its header before the cursor is first advanced.
        bool pending = false;
        QueryResultRow[]? peeked = null;

        if (ColumnSchemaDto.NeedsRowsForElementTypes(schema))
        {
            pending = await rows.MoveNextAsync().ConfigureAwait(false);
            peeked = pending ? [rows.Current] : [];
        }

        Response.StatusCode  = 200;
        Response.ContentType = QueryStreamNdjsonWriter.ContentType;
        ndjson.WriteHeader(schema, peeked);

        while (pending || await rows.MoveNextAsync().ConfigureAwait(false))
        {
            pending = false;
            ndjson.WriteRow(rows.Current, schema);
            count++;

            // Push buffered rows to the client every 128 rows: bounds server-held memory and delivers
            // the stream incrementally instead of at completion.
            if ((count & 0x7F) == 0)
                await Response.BodyWriter.FlushAsync(ct).ConfigureAwait(false);
        }

        return (database, count);
    }

    /// <summary>
    /// Ends a streaming request whose client closed it. There is nobody to send a trailer or an error
    /// body to; the status is set for the access log when the response did not start.
    /// </summary>
    private void EndClosedStream()
    {
        LogClientClosedRequest();

        if (!Response.HasStarted)
            Response.StatusCode = StatusCodes.Status499ClientClosedRequest;
    }

    /// <summary>
    /// Writes a normal single-object JSON error response for a streaming request that failed before any
    /// stream bytes were sent, using the same <see cref="ExecuteSQLQueryResponse"/> failure shape and
    /// HTTP status mapping as the buffered endpoint.
    ///
    /// <para>The log level follows the buffered endpoint too. A <see cref="CamusDBException"/> goes
    /// through <see cref="CommandsController.LogCommandFailure"/>, so a client error such as a malformed
    /// body is one warning. <see cref="ToErrorCodeMessage"/> logs any other exception in full at error
    /// level.</para>
    /// </summary>
    private async Task WriteSetupErrorAsync(Exception e, Stopwatch stopwatch)
    {
        if (e is CamusDBException domain)
            LogCommandFailure(domain);

        (string code, string message) = ToErrorCodeMessage(e);
        int status = e is CamusDBException cdb ? CamusDBErrorCodes.GetHttpStatus(cdb.Code) : 500;

        Response.StatusCode  = status;
        Response.ContentType = "application/json";

        ExecuteSQLQueryResponse body = new("failed", code, message) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds };
        await JsonSerializer.SerializeAsync(Response.Body, body, jsonOptions).ConfigureAwait(false);
    }

    /// <summary>
    /// Maps an exception to the code and message a streaming response reports.
    ///
    /// <para>A <see cref="CamusDBException"/> keeps its own code and text: those are the domain error
    /// surface, and clients branch on them. Anything else was not shaped for a caller and could carry
    /// internal detail, so it becomes the house code and a message naming only the request id — the
    /// full exception goes to the log through <see cref="CommandsController.LogUnclassifiedFailure"/>.</para>
    /// </summary>
    private (string Code, string Message) ToErrorCodeMessage(Exception e)
        => e is CamusDBException cdb ? (cdb.Code, cdb.Message) : (UnclassifiedErrorCode, LogUnclassifiedFailure(e));

    [HttpPost]
    [Route("/execute-sql-non-query")]
    public async Task<JsonResult> ExecuteNonSQLQuery()
    {
        // Server-side wall clock for the whole handler (parse + execute + commit), returned as
        // ServerTimeMs so a caller can separate processing time from network round-trip cost.
        Stopwatch stopwatch = Stopwatch.StartNew();

        try
        {
            ExecuteSQLRequest? request = await ReadBodyAsync<ExecuteSQLRequest>(HttpContext.RequestAborted).ConfigureAwait(false);
            if (request == null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ExecuteNonSQLQuery request is not valid");

            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            ResolvedSql resolved;
            CamusIsolationLevel? reqLevel2;
            CamusTransactionMode? reqMode2;
            KeyValueTransactionLocking? reqLocking2;
            TransactionPriority? reqPriority2;

            try
            {
                // Resolved once, before the retry body below — see Resolve.
                resolved = Resolve(request, principal);

                LogExecutingSqlRedacted(resolved.Sql);

                (reqLevel2, reqMode2, reqLocking2, reqPriority2) = ParseRequestLevelMode(request);
            }
            catch (Exception e)
            {
                // A statement that fails before it runs on its transaction ends that transaction too.
                await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, e).ConfigureAwait(false);
                throw;
            }

            await SqlEndpointRule.EnforceAsync(
                SqlEndpointRule.NonQueryRefusal(resolved.RootType, SqlTransport.Rest), resolved.RootType,
                transactions, request.TxnIdPT, request.TxnIdCounter).ConfigureAwait(false);

            // Clients route no-rows statements to whichever endpoint they use for non-SELECT SQL,
            // so a database-scoped statement can arrive here as easily as at /execute-sql-ddl. It
            // returns no descriptor, so it must bypass both the transaction and the commit below. Sent in an
            // open transaction, it takes the path of that transaction: the engine runs a GRANT on a function
            // there and refuses the others, which commit at once and which a ROLLBACK could not undo. A cancel,
            // a kill or a flush runs here beside an open transaction, which stays open even when it fails.
            if (StatementScope.IsDatabaseScopedMutation(resolved.RootType)
                && !(request.TxnIdPT > 0 && StatementScope.TakesOpenTransaction(resolved.RootType)))
            {
                ExecuteSQLTicket dbScopedTicket = new(
                    txnState: null!,
                    database: resolved.Database,
                    sql: resolved.Sql,
                    parameters: resolved.Parameters,
                        principal: principal
                );

                // A REVOKE that removed less than it named carries a warning, as the DDL path does.
                ExecuteNonSQLResult dbScopedResult = await executor.ExecuteNonSQLQuery(dbScopedTicket).ConfigureAwait(false);
                return new JsonResult(new ExecuteNonSQLQueryResponse("ok", 0)
                {
                    Warning = dbScopedResult.Warning,
                    ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds,
                });
            }

            // Explicit (caller-supplied) transaction — client handles retry and lifecycle. Advice is
            // still emitted when negotiated (see the query path for why).
            if (request.TxnIdPT > 0)
            {
                using RunningStatement statement = transactions.EnterStatement(request.TxnIdPT, request.TxnIdCounter);
                KvTransaction txnState = statement.Transaction;
                try
                {
                    StatementRoutingCollector? txnCollector = BeginRoutingCollection(request);
                    ExecuteSQLTicket ticket = new(
                        txnState: txnState,
                        database: resolved.Database,
                        sql: resolved.Sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        routing: txnCollector,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);
                    return new JsonResult(WithReturning(new ExecuteNonSQLQueryResponse("ok", result.ModifiedRows)
                    {
                        Warning = result.Warning,
                        ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds,
                        Routing = ResolveRoutingDto(result.Database, txnCollector),
                    }, result, request.JsonbAsText));
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    throw;
                }
            }

            // Autocommit: retry transparently on transient serialization failures when the
            // resolved level is Serializable; run once for Read Committed.
            int modifiedRows = 0;
            // Reset on every attempt below, not accumulated: a retried autocommit statement reports the
            // warning of the attempt that actually committed, not one left over from an aborted try.
            string? warning = null;
            // The result of the attempt that committed, for its RETURNING rows. Assigned only after the
            // commit, so an aborted attempt's rows are never sent.
            ExecuteNonSQLResult committed = default;
            Kommander.Time.HLCTimestamp causalToken2 = default;
            StatementRoutingCollector? routingCollector2 = BeginRoutingCollection(request);
            DatabaseDescriptor? routingDb2 = null;

            async Task AutocommitDmlBody(CancellationToken ct)
            {
                KvTransaction tx = await transactions.StartAsync(
                    resolved.Database, reqLevel2, reqMode2, reqLocking2, priority: reqPriority2,
                    cancellationToken: ct).ConfigureAwait(false);
                try
                {
                    ExecuteSQLTicket ticket = new(
                        txnState: tx,
                        database: resolved.Database,
                        sql: resolved.Sql,
                        parameters: resolved.Parameters,
                        principal: principal,
                        routing: routingCollector2,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    ExecuteNonSQLResult r = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);
                    causalToken2 = await transactions.CommitOrReleaseAsync(r.Database, tx, CancellationToken.None).ConfigureAwait(false);
                    modifiedRows = r.ModifiedRows;
                    warning = r.Warning;
                    committed = r;
                    routingDb2 = r.Database;
                }
                catch
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }

            // The client's disconnect reaches the begin and the retries, and never the commit or the
            // rollback: a finalize that a disconnect cuts leaves its locks to expire.
            CancellationToken requestAborted = HttpContext.RequestAborted;
            CamusIsolationLevel resolvedLevel2 = reqLevel2 ?? options.DefaultIsolationLevel;
            if (resolvedLevel2 == CamusIsolationLevel.Serializable)
                await SerializableRetryHelper.ExecuteAutocommitAsync(AutocommitDmlBody, cancellationToken: requestAborted).ConfigureAwait(false);
            else
                await AutocommitDmlBody(requestAborted).ConfigureAwait(false);

            return new JsonResult(WithReturning(new ExecuteNonSQLQueryResponse("ok", modifiedRows)
            {
                Warning = warning,
                CausalToken = causalToken2.IsNull() ? null : causalToken2,
                Routing = ResolveRoutingDto(routingDb2, routingCollector2),
                ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds
            }, committed, request.JsonbAsText));
        }
        catch (CamusDBException e)
        {
            LogCommandFailure(e);

            return new JsonResult(new ExecuteNonSQLQueryResponse("failed", e.Code, e.Message) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = CamusDBErrorCodes.GetHttpStatus(e.Code) };
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            return new JsonResult(new ExecuteNonSQLQueryResponse("failed", UnclassifiedErrorCode, LogClientClosedRequest()) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = StatusCodes.Status499ClientClosedRequest };
        }
        catch (Exception e)
        {
            return new JsonResult(new ExecuteNonSQLQueryResponse("failed", UnclassifiedErrorCode, LogUnclassifiedFailure(e)) { ServerTimeMs = stopwatch.Elapsed.TotalMilliseconds }) { StatusCode = 500 };
        }
    }

    [HttpPost]
    [Route("/execute-sql-ddl")]
    public async Task<JsonResult> ExecuteSQLDDL()
    {
        try
        {
            using StreamReader reader = new(Request.Body);
            string body = await reader.ReadToEndAsync(HttpContext.RequestAborted).ConfigureAwait(false);

            ExecuteSQLRequest? request = ParseBody<ExecuteSQLRequest>(body);

            LogRequestRedacted(request);

            if (request == null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ExecuteSQL-DDL request is not valid");

            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            KvTransaction? txnState = null;
            bool newTransaction = false;
            RunningStatement statement = default;

            // True for a cancel, a kill or a flush sent with an open transaction. It runs beside that
            // transaction, which stays open even when the statement fails.
            bool runsBesideTransaction = false;

            try
            {
                // DDL cannot be prepared: schema statements are one-shot, so a handle would buy nothing
                // and would need a lifetime nothing here can give it.
                if (!string.IsNullOrEmpty(request.StatementId) || request.PositionalParameters is { Count: > 0 })
                    throw PreparedStatementBinder.NotSupportedHere("/execute-sql-ddl");

                string sql = request.Sql ?? "";
                NodeAst ast = executor.ParseSql(sql);
                runsBesideTransaction = StatementScope.RunsBesideOpenTransaction(ast.nodeType);

                await SqlEndpointRule.EnforceAsync(
                    SqlEndpointRule.DdlRefusal(ast, SqlTransport.Rest), ast.nodeType,
                    transactions, request.TxnIdPT, request.TxnIdCounter).ConfigureAwait(false);

                // Database-scoped statements need neither a context database nor a transaction:
                // CommandExecutor handles them before databaseOpener.Open and returns no descriptor,
                // so starting a transaction here would hand a null descriptor to the commit below. Sent in an
                // open transaction, one resumes it and starts none: the engine runs a GRANT on a function there
                // and refuses the others, which commit at once and which a ROLLBACK could not undo.
                if (!StatementScope.IsDatabaseScopedMutation(ast.nodeType)
                    || (request.TxnIdPT > 0 && StatementScope.TakesOpenTransaction(ast.nodeType)))
                {
                    (CamusIsolationLevel? reqLevel3, CamusTransactionMode? reqMode3, KeyValueTransactionLocking? reqLocking3, TransactionPriority? reqPriority3) = ParseRequestLevelMode(request);
                    (newTransaction, txnState, statement) = await BeginOrResumeAsync(
                        request.DatabaseName,
                        request.TxnIdPT,
                        request.TxnIdCounter,
                        isolationLevel: reqLevel3,
                        transactionMode: reqMode3,
                        locking: reqLocking3,
                        priority: reqPriority3,
                        cancellationToken: HttpContext.RequestAborted
                    ).ConfigureAwait(false);
                }

                ExecuteSQLTicket ticket = new(
                    txnState: txnState!,
                    database: request.DatabaseName ?? "",
                    sql: sql,
                    parameters: request.Parameters,
                        principal: principal
                );

                ExecuteDDLSQLResult result = await executor.ExecuteDDLSQL(ticket).ConfigureAwait(false);

                if (newTransaction)
                    await transactions.CommitOrReleaseAsync(result.Database, txnState!).ConfigureAwait(false);

                return new JsonResult(new ExecuteDDLSQLResponse("ok", result.ModifiedRows, result.Warning));
            }
            catch (Exception e)
            {
                if (txnState is not null)
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                else if (!runsBesideTransaction)
                    await transactions.RollbackAfterFailedRequestAsync(request.TxnIdPT, request.TxnIdCounter, e).ConfigureAwait(false);

                throw;
            }
            finally
            {
                statement.Dispose();
            }
        }
        catch (CamusDBException e)
        {
            LogCommandFailure(e);

            return new JsonResult(new ExecuteDDLSQLResponse("failed", e.Code, e.Message))
            {
                StatusCode = CamusDBErrorCodes.GetHttpStatus(e.Code)
            };
        }
        catch (OperationCanceledException) when (ClientClosedRequest)
        {
            return new JsonResult(new ExecuteDDLSQLResponse("failed", UnclassifiedErrorCode, LogClientClosedRequest())) { StatusCode = StatusCodes.Status499ClientClosedRequest };
        }
        catch (Exception e)
        {
            return new JsonResult(new ExecuteDDLSQLResponse("failed", UnclassifiedErrorCode, LogUnclassifiedFailure(e))) { StatusCode = 500 };
        }
    }
}
