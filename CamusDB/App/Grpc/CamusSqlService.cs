
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Diagnostics;
using Grpc.Core;
using Microsoft.Extensions.Hosting;
using CamusDB.Core;
using CamusDB.Core.Auth;
using CamusDB.Core.Cache;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.Transactions;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Storage.Kv;
using CamusDB.App.Services;
using CamusDB.Grpc;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

using CoreColumnType = CamusDB.Core.Catalogs.Models.ColumnType;
using ProtoColType = CamusDB.Grpc.ColumnType;
using ProtoPriority = CamusDB.Grpc.TransactionPriority;
using EnginePriority = Kahuna.Shared.KeyValue.TransactionPriority;

namespace CamusDB.App.Grpc;

/// <summary>
/// gRPC service that exposes the SQL-centric surface (ExecuteQuery, ExecuteNonQuery, ExecuteDdl,
/// and the transaction lifecycle) as a thin adapter over <see cref="CommandExecutor"/> and
/// <see cref="HttpTransactionCoordinator"/>, exactly mirroring the REST controllers.
///
/// <para>The per-statement execution is deliberately decoupled from the concrete wire-message
/// shape: query rows flow through an <see cref="IQueryRowSink"/> and the domain error mapping lives
/// in <see cref="GrpcErrorMapper"/> applied at the RPC boundary (<see cref="InvokeAsync{T}"/>), not
/// inside the execution core. This lets the upcoming duplex <c>BatchExecute</c> reuse the same core
/// with a different sink (multiplexed by request id) and its own in-band error reporting, rather than
/// duplicating the txn/commit/retry logic.</para>
///
/// <para>Streaming invariant for <see cref="ExecuteQuery"/>: the output-column schema is written
/// first (one <c>ResultSchema</c> message) even when the result set is empty, then rows are
/// streamed positionally one at a time — never buffered. The autocommit transaction commits after
/// the last row; a mid-stream client cancel rolls it back so no partial read locks leak. A retryable
/// serialization conflict is replayed only while nothing has been written yet — once a message is on
/// the wire it is reported as the terminal error instead, since a replay would re-emit the stream.</para>
/// </summary>
public sealed class CamusSqlService : CamusSql.CamusSqlBase
{
    private readonly CommandExecutor executor;
    private readonly HttpTransactionCoordinator transactions;
    private readonly ILogger<ICamusDB> logger;

    /// <summary>Configuration for the engine this service serves; injected, never ambient.</summary>
    private readonly CamusDBOptions options;
    private readonly IHostApplicationLifetime appLifetime;
    private readonly ForegroundRequestGauge loadGauge;
    private readonly Core.Routing.StatementRoutingResolver? routing;
    private readonly NodeStatsCollector? nodeStats;

    /// <param name="routing">
    /// Optional and last so the many positional construction sites (tests included) stay valid;
    /// null means this service never emits routing metadata, which is also the correct behavior
    /// for a harness that did not register the resolver.
    /// </param>
    /// <param name="nodeStats">
    /// Builds the <see cref="GetNodeStats"/> answer. Optional for the same reason as
    /// <paramref name="routing"/>; without it the call reports that node stats are unavailable.
    /// </param>
    public CamusSqlService(
        CommandExecutor executor,
        HttpTransactionCoordinator transactions,
        ILogger<ICamusDB> logger,
        IHostApplicationLifetime appLifetime,
        ForegroundRequestGauge loadGauge,
        CamusDBOptions options,
        Core.Routing.StatementRoutingResolver? routing = null,
        NodeStatsCollector? nodeStats = null)
    {
        this.executor     = executor;
        this.transactions = transactions;
        this.logger       = logger;
        this.appLifetime  = appLifetime;
        this.loadGauge    = loadGauge;
        this.options      = options;
        this.routing      = routing;
        this.nodeStats    = nodeStats;
    }

    /// <summary>
    /// A collector for the statement's routing metadata when the request negotiated it and this
    /// node emits advice, else null so the engine pays one null check and nothing more. Autocommit
    /// paths only — an explicit transaction is pinned to its stream and endpoint, so advice for its
    /// statements is deferred until measured demand exists.
    /// </summary>
    private Core.Routing.StatementRoutingCollector? BeginRoutingCollection(SqlRequest request)
        => routing is not null
           && request.RoutingAcceptVersion == Core.Routing.StatementRoutingAdvice.WireVersion
           && routing.EmissionEnabled
            ? new Core.Routing.StatementRoutingCollector()
            : null;

    /// <summary>
    /// Resolves and converts the response's routing metadata. Best-effort by contract — the
    /// statement already committed, so a metadata failure returns null rather than surfacing,
    /// following the same terminal discipline as <see cref="BatchResponseWriter.TryWriteAsync"/>.
    /// </summary>
    private RoutingAdvice? BuildRoutingAdvice(DatabaseDescriptor? database, Core.Routing.StatementRoutingCollector? collector)
    {
        if (routing is null || collector is null)
            return null;

        try
        {
            Core.Routing.StatementRoutingAdvice? advice = routing.Resolve(database, collector);
            if (advice is null)
                return null;

            return new RoutingAdvice
            {
                Version = Core.Routing.StatementRoutingAdvice.WireVersion,
                Disposition = advice.Disposition == Core.Routing.StatementRoutingDisposition.Prefer
                    ? RoutingDisposition.Prefer
                    : RoutingDisposition.Clear,
                PreferredNodeId = advice.PreferredNodeId ?? "",
                ReuseScope = advice.ParametersIndependent
                    ? RoutingReuseScope.StatementParametersIndependent
                    : RoutingReuseScope.Unspecified,
                DependencyToken = advice.DependencyToken ?? "",
                MaxAgeMs = advice.MaxAgeMs,
                Provenance = Core.Routing.StatementRoutingAdvice.ProvenancePlacementHint,
                Reason = advice.Reason,
                AnsweringNodeId = advice.AnsweringNodeId ?? "",
            };
        }
        catch (Exception)
        {
            return null;
        }
    }

    /// <summary>
    /// Resolves the authenticated principal from the request's <c>authorization</c> metadata (a
    /// <c>Bearer</c> token), mirroring the REST bearer resolution. Returns <c>null</c> when
    /// <see cref="CamusDBOptions.AuthenticationEnabled"/> is off. When on, a missing/invalid/expired
    /// token throws <see cref="CamusDBErrorCodes.AuthenticationFailed"/> (mapped to the gRPC error
    /// status at the RPC boundary), so the engine gate never sees a null principal while auth is on.
    /// </summary>
    private async Task<Principal?> ResolvePrincipalAsync(ServerCallContext context)
    {
        if (!options.AuthenticationEnabled)
            return null;

        GrpcTransportSecurity.EnsureSecureTransport(context, options);

        return await executor.ResolvePrincipalAsync(BearerOf(context)).ConfigureAwait(false);
    }

    /// <summary>The token in the call's <c>authorization</c> metadata, or null when it carries none.</summary>
    private static string? BearerOf(ServerCallContext context)
    {
        string? authorization = context.RequestHeaders.GetValue("authorization");

        return authorization is not null
               && authorization.StartsWith("Bearer ", StringComparison.OrdinalIgnoreCase)
            ? authorization["Bearer ".Length..].Trim()
            : null;
    }

    // ─── ExecuteQuery (server-streaming) ─────────────────────────────────────

    /// <summary>
    /// Executes a SQL SELECT or SHOW statement and streams the results schema-first.
    ///
    /// Ordering guarantee: exactly one <c>ResultSchema</c> message is written before any rows, even
    /// for an empty result set. The autocommit transaction is committed after the last row (its
    /// causal token is appended to the response trailers); a client cancel triggers rollback so no
    /// partial read locks are leaked.
    ///
    /// <para>A cache-hinted autocommit statement appends one trailing <c>CacheMetadata</c> message after
    /// the last row — the verdict exists only once the cursor has drained. It is omitted entirely for an
    /// unhinted statement, and for the explicit-transaction and database-scoped SHOW paths, which never
    /// enter the cache; this mirrors the REST envelope, which likewise emits cache fields only on the
    /// autocommit path.</para>
    /// </summary>
    public override Task ExecuteQuery(
        SqlRequest request,
        IServerStreamWriter<QueryStreamMessage> responseStream,
        ServerCallContext context)
        => InvokeStreamingAsync(async () =>
        {
            CancellationToken ct = context.CancellationToken;
            Principal? principal = await ResolvePrincipalAsync(context).ConfigureAwait(false);
            string sql = request.Sql ?? "";
            NodeAst ast = await ParseUnaryAsync(request, "ExecuteQuery").ConfigureAwait(false);
            await EnforceEndpointAsync(
                request, SqlEndpointRule.QueryRefusal(SqlEndpointRule.RefusedCommand(ast), ast.nodeType, SqlTransport.GrpcCall), ast.nodeType).ConfigureAwait(false);
            QueryStreamSink sink = new(responseStream);

            // A write with a RETURNING list (INSERT, UPDATE or DELETE), and a SELECT … FOR UPDATE, whose
            // row locks need a transaction to own them, need a writable transaction; no row may reach the
            // wire before its commit, and a Kahuna failure must not be reported as a retryable read
            // failure.
            bool writesRows = StatementScope.BeginsWritableTransaction(ast);

            // A server-level query needs no database context and no transaction.
            if (StatementScope.IsServerLevelQuery(ast))
            {
                ExecuteSQLTicket ticket = new(
                    txnState: null!,
                    database: request.Database,
                    sql: sql,
                    parameters: ToColumnValueMap(request.Parameters),
                    principal: principal,
                    cancellationToken: ct,
                    discardReturningRows: request.DiscardReturningRows
                );
                await StreamServerLevelQueryAsync(request, ticket, sink, ct).ConfigureAwait(false);
                return;
            }

            // Explicit (caller-supplied) transaction — client owns the lifecycle. Advice is still
            // emitted when negotiated: it names the statement's table leader so the client can
            // place its next transaction there; it never relocates this one.
            if (request.TxnHandle is { TxnIdPt: > 0 } handle)
            {
                Core.Routing.StatementRoutingCollector? txnCollector = BeginRoutingCollection(request);
                DatabaseDescriptor? txnDb =
                    await RunExplicitTxnQuery(request, sql, handle, sink, principal, txnCollector, writesRows, ct).ConfigureAwait(false);
                RoutingAdvice? txnAdvice = BuildRoutingAdvice(txnDb, txnCollector);
                if (txnAdvice is not null)
                    await responseStream.WriteAsync(new QueryStreamMessage { RoutingAdvice = txnAdvice }, ct).ConfigureAwait(false);
                return;
            }

            // Autocommit: retry transparently on transient serialization failures, but only while
            // nothing has been streamed yet (see RunAutocommitQuery).
            (CamusIsolationLevel? reqLevel, _, _, _) = ParseLevelMode(request);
            bool retry = (reqLevel ?? options.DefaultIsolationLevel) == CamusIsolationLevel.Serializable;

            CacheMetadataHolder cacheMeta = new();
            Core.Routing.StatementRoutingCollector? routingCollector = BeginRoutingCollection(request);
            (HLCTimestamp commitToken, DatabaseDescriptor? routingDb) = writesRows
                ? await RunAutocommitWriteReturning(request, sql, sink, retry, principal, routingCollector, ct).ConfigureAwait(false)
                : await RunAutocommitQuery(request, sql, sink, retry, principal, cacheMeta, routingCollector, ct).ConfigureAwait(false);

            // Trailing cache verdict, mirroring the REST envelope: written only when the statement went
            // through the cache path, and necessarily after the last row since the holder is populated
            // when the cursor drains.
            if (cacheMeta.CacheName is not null)
                await responseStream.WriteAsync(new QueryStreamMessage { CacheMetadata = BuildCacheMetadata(cacheMeta) }, ct).ConfigureAwait(false);

            // Trailing routing advice, present only for a request that negotiated it. The commit
            // already happened; the advice lookup itself is best-effort (BuildRoutingAdvice), and
            // the write shares the stream's fate like the cache verdict above.
            RoutingAdvice? unaryAdvice = BuildRoutingAdvice(routingDb, routingCollector);
            if (unaryAdvice is not null)
                await responseStream.WriteAsync(new QueryStreamMessage { RoutingAdvice = unaryAdvice }, ct).ConfigureAwait(false);

            if (!commitToken.IsNull())
            {
                context.ResponseTrailers.Add("camus-causal-token-n", commitToken.N.ToString());
                context.ResponseTrailers.Add("camus-causal-token-l", commitToken.L.ToString());
                context.ResponseTrailers.Add("camus-causal-token-c", ((uint)commitToken.C).ToString());
            }
        });

    /// <summary>
    /// Core query execution, agnostic to the output transport: runs the ticket, writes the schema
    /// through <paramref name="sink"/> (always, even for an empty result), then streams each row.
    /// Returns the resolved <see cref="DatabaseDescriptor"/> so an autocommit caller can commit, or
    /// <c>null</c> for a server-level statement, which opens no database — an autocommit caller must
    /// therefore commit through <c>CommitOrReleaseAsync</c>, never by dereferencing this.
    /// Throws domain exceptions unchanged — the RPC boundary maps them.
    ///
    /// <para>When <paramref name="cacheMeta"/> is supplied the query executor populates it with the cache
    /// verdict as the cursor drains, so it is readable only after this method returns — a caller must
    /// therefore emit it after the last row, never before.</para>
    /// </summary>
    /// <param name="writesRows">
    /// True for an INSERT, UPDATE or DELETE with a RETURNING list. Its Kahuna failures keep the conservative mapping,
    /// because a write is not known to be idempotent.
    /// </param>
    private async Task<DatabaseDescriptor?> StreamQueryAsync(
        ExecuteSQLTicket ticket,
        IQueryRowSink sink,
        CancellationToken ct,
        CacheMetadataHolder? cacheMeta = null,
        bool writesRows = false)
    {
        try
        {
            QuerySchemaHolder schemaHolder = new();
            DatabaseDescriptor? db;
            IAsyncEnumerable<QueryResultRow> cursor;
            using (QueryStageProfile.Measure(QueryStage.Prepare))
                (db, cursor) = await executor.ExecuteSQLQuery(ticket, cacheMeta, schemaHolder).ConfigureAwait(false);

            if (QueryStageProfile.Current is null)
            {
                await sink.WriteSchemaAsync(schemaHolder.Schema, ct).ConfigureAwait(false);
                await foreach (QueryResultRow row in cursor.WithCancellation(ct).ConfigureAwait(false))
                    await sink.WriteRowAsync(row.Row, schemaHolder.Schema, ct).ConfigureAwait(false);

                return db;
            }

            // The profiled shape of the same loop: the cursor's moves and the response writes are
            // timed apart, because the rows are read lazily inside MoveNextAsync.
            using (QueryStageProfile.Measure(QueryStage.Write))
                await sink.WriteSchemaAsync(schemaHolder.Schema, ct).ConfigureAwait(false);
            await using IAsyncEnumerator<QueryResultRow> rows = cursor.GetAsyncEnumerator(ct);
            while (true)
            {
                bool more;
                using (QueryStageProfile.Measure(QueryStage.Fetch))
                    more = await rows.MoveNextAsync().ConfigureAwait(false);
                if (!more)
                    break;

                using (QueryStageProfile.Measure(QueryStage.Write))
                    await sink.WriteRowAsync(rows.Current.Row, schemaHolder.Schema, ct).ConfigureAwait(false);
            }

            return db;
        }
        catch (Kahuna.KahunaServerException ex) when (ex.ResponseType == Kahuna.Shared.KeyValue.KeyValueResponseType.StorageCorrupt)
        {
            // A damaged store is not a read that can soon succeed, so it takes no retryable translation,
            // and this holds for a write as much as for a read.
            throw KvScanFailure.Describe(ex, "scan");
        }
        catch (Kahuna.KahunaServerException ex) when (!writesRows)
        {
            // A Kahuna read that cannot currently be served — a scan page whose retry budget expired
            // on an unresolved write intent, an unroutable range — is safe to retry, because a read
            // is idempotent, and its message names the range and cursor that failed. The generic
            // internal-error catch at the RPC boundary would discard both: the caller could not
            // tell this recoverable condition from corruption, and a reconciliation-style caller
            // then abandons its retry budget instead of retrying a read that would soon succeed.
            // Only this read path gets the retryable translation: a write or finalize op may have
            // applied before its failure, so a blanket retryable mapping could invite a
            // double-applying replay.
            throw new CamusDBException(CamusDBErrorCodes.TransactionMustRetry, ex.Message);
        }
    }

    /// <summary>
    /// Runs a server-level query, which reads no database and takes no transaction. When the request names
    /// an explicit transaction all the same, a failure ends it, as the failure of any other query does.
    /// </summary>
    private async Task StreamServerLevelQueryAsync(SqlRequest request, ExecuteSQLTicket ticket, IQueryRowSink sink, CancellationToken ct)
    {
        try
        {
            await StreamQueryAsync(ticket, sink, ct).ConfigureAwait(false);
        }
        catch (Exception e)
        {
            await EndTransactionOfAsync(request, e).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Ends the explicit transaction <paramref name="request"/> names, if any, after a failure that the
    /// engine did not see on it (<see cref="HttpTransactionCoordinator.RollbackAfterFailedRequestAsync"/>).
    /// Call it only for an authenticated request, and before the error is answered, so the client's next
    /// request finds the transaction ended.
    /// </summary>
    private Task EndTransactionOfAsync(SqlRequest request, Exception failure) =>
        request.TxnHandle is { TxnIdPt: > 0 } handle
            ? transactions.RollbackAfterFailedRequestAsync(handle.TxnIdPt, handle.TxnIdCounter, failure)
            : Task.CompletedTask;

    /// <summary>
    /// Runs a query inside a client-owned transaction and returns the resolved database so the
    /// caller can build routing advice for the statement (null for a server-level statement).
    /// </summary>
    private async Task<DatabaseDescriptor?> RunExplicitTxnQuery(
        SqlRequest request,
        string sql,
        TxnHandle handle,
        IQueryRowSink sink,
        Principal? principal,
        Core.Routing.StatementRoutingCollector? routingCollector,
        bool writesRows,
        CancellationToken ct)
    {
        using RunningStatement statement = transactions.EnterStatement(handle.TxnIdPt, (uint)handle.TxnIdCounter);
        KvTransaction txnState = statement.Transaction;
        try
        {
            ExecuteSQLTicket ticket = new(
                txnState: txnState,
                database: request.Database,
                sql: sql,
                parameters: ToColumnValueMap(request.Parameters),
                principal: principal,
                cancellationToken: ct,
                routing: routingCollector,
                discardReturningRows: request.DiscardReturningRows
            );
            return await StreamQueryAsync(ticket, sink, ct, writesRows: writesRows).ConfigureAwait(false);
        }
        catch (Exception)
        {
            await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Runs an autocommit query: begin a read-only snapshot, stream schema + rows, and
    /// commit after the last row. When <paramref name="retry"/> is set, a transient serialization
    /// failure replays from a fresh BEGIN — but <b>only while nothing has been streamed yet</b>
    /// (<c>!sink.HasWritten</c>); once output is on the wire the conflict is reported as the terminal
    /// error, because replaying would re-emit the schema/rows and corrupt the stream.
    /// </summary>
    private async Task<(HLCTimestamp CommitToken, DatabaseDescriptor? Database)> RunAutocommitQuery(
        SqlRequest request,
        string sql,
        IQueryRowSink sink,
        bool retry,
        Principal? principal,
        CacheMetadataHolder? cacheMeta,
        Core.Routing.StatementRoutingCollector? routingCollector,
        CancellationToken ct)
    {
        HLCTimestamp? causalToken = ToCausalToken(request.CausalTokenN, request.CausalTokenL, request.CausalTokenC);
        HLCTimestamp commitToken = default;
        DatabaseDescriptor? committedDb = null;
        async Task<HLCTimestamp> Attempt(CancellationToken innerCt)
        {
            // The read-only snapshot holds no Kahuna session and no lock, so only the read
            // observes the caller's token.
            KvTransaction tx = await transactions.BeginReadOnlyAsync(
                request.Database, causalToken,
                declaredReadOnly: ToTransactionMode(request.TransactionMode) == CamusTransactionMode.ReadOnly).ConfigureAwait(false);
            try
            {
                ExecuteSQLTicket ticket = new(
                    txnState: tx,
                    database: request.Database,
                    sql: sql,
                    parameters: ToColumnValueMap(request.Parameters),
                    principal: principal,
                    cancellationToken: innerCt,
                    routing: routingCollector,
                    discardReturningRows: request.DiscardReturningRows
                );
                DatabaseDescriptor? db = await StreamQueryAsync(ticket, sink, innerCt, cacheMeta).ConfigureAwait(false);
                commitToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                committedDb = db;
                return commitToken;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }

        if (retry)
            await SerializableRetryHelper.ExecuteAutocommitAsync(
                Attempt, canRetry: () => !sink.HasWritten, cancellationToken: ct).ConfigureAwait(false);
        else
            await Attempt(ct).ConfigureAwait(false);

        return (commitToken, committedDb);
    }

    /// <summary>
    /// Runs an autocommit write with a RETURNING list sent to <c>ExecuteQuery</c>: begins the same
    /// writable transaction <c>ExecuteNonQuery</c> begins, buffers every row, commits, and only then
    /// writes the schema and the rows. Nothing is on the wire before the commit, so a Serializable
    /// conflict replays from a fresh transaction, and a client never receives rows from an attempt
    /// that did not commit.
    /// </summary>
    private async Task<(HLCTimestamp CommitToken, DatabaseDescriptor? Database)> RunAutocommitWriteReturning(
        SqlRequest request,
        string sql,
        IQueryRowSink sink,
        bool retry,
        Principal? principal,
        Core.Routing.StatementRoutingCollector? routingCollector,
        CancellationToken ct)
    {
        (CamusIsolationLevel? reqLevel, CamusTransactionMode? reqMode, KeyValueTransactionLocking? reqLocking, EnginePriority? reqPriority) =
            ParseLevelMode(request);

        HLCTimestamp commitToken = default;
        DatabaseDescriptor? committedDb = null;
        IReadOnlyList<DerivedColumnSchema> schema = [];
        List<QueryResultRow> rows = [];

        async Task Attempt(CancellationToken innerCt)
        {
            KvTransaction tx = await transactions.StartAsync(
                request.Database, reqLevel, reqMode, reqLocking, priority: reqPriority, cancellationToken: innerCt).ConfigureAwait(false);
            try
            {
                QuerySchemaHolder schemaHolder = new();
                ExecuteSQLTicket ticket = new(
                    txnState: tx,
                    database: request.Database,
                    sql: sql,
                    parameters: ToColumnValueMap(request.Parameters),
                    principal: principal,
                    cancellationToken: ct,
                    routing: routingCollector,
                    discardReturningRows: request.DiscardReturningRows
                );

                (DatabaseDescriptor? db, IAsyncEnumerable<QueryResultRow> cursor) =
                    await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);
                List<QueryResultRow> attemptRows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);

                commitToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                committedDb = db;
                schema = schemaHolder.Schema;
                rows = attemptRows;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }

        // The call's token reaches the begin and the retries, and never the commit or the rollback: a
        // finalize that a disconnect cuts leaves its locks to expire.
        if (retry)
            await SerializableRetryHelper.ExecuteAutocommitAsync(Attempt, cancellationToken: ct).ConfigureAwait(false);
        else
            await Attempt(ct).ConfigureAwait(false);

        await sink.WriteSchemaAsync(schema, ct).ConfigureAwait(false);
        foreach (QueryResultRow row in rows)
            await sink.WriteRowAsync(row.Row, schema, ct).ConfigureAwait(false);

        return (commitToken, committedDb);
    }

    // ─── ExecuteNonQuery ──────────────────────────────────────────────────────

    /// <summary>
    /// Executes a DML statement (INSERT / UPDATE / DELETE) and returns the affected-row count.
    /// Mirrors the REST <c>/execute-sql-non-query</c> path exactly. Non-streaming, so the standard
    /// replay-from-BEGIN retry applies unchanged.
    /// </summary>
    public override Task<NonQueryReply> ExecuteNonQuery(SqlRequest request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            CancellationToken ct = context.CancellationToken;
            Principal? principal = await ResolvePrincipalAsync(context).ConfigureAwait(false);
            (CamusIsolationLevel? reqLevel, CamusTransactionMode? reqMode, KeyValueTransactionLocking? reqLocking, EnginePriority? reqPriority) =
                ParseLevelMode(request);

            // Mirrors the REST non-query path: a database-scoped statement returns no descriptor, so
            // it must bypass both the transaction and the commit rather than be handed a null. Sent in an open
            // transaction, it takes the path of that transaction: the engine runs a GRANT on a function there and
            // refuses the others, which commit at once and which a ROLLBACK could not undo. A cancel, a kill or a
            // flush runs beside an open transaction, which stays open even when the statement fails.
            NodeAst root = await ParseUnaryAsync(request, "ExecuteNonQuery").ConfigureAwait(false);
            await EnforceEndpointAsync(request, SqlEndpointRule.NonQueryRefusal(root.nodeType, SqlTransport.GrpcCall), root.nodeType).ConfigureAwait(false);

            if (StatementScope.IsDatabaseScopedMutation(root.nodeType)
                && !(request.TxnHandle is { TxnIdPt: > 0 } && StatementScope.TakesOpenTransaction(root.nodeType)))
            {
                ExecuteSQLTicket dbScopedTicket = new(
                    txnState: null!,
                    database: request.Database,
                    sql: request.Sql ?? "",
                    parameters: ToColumnValueMap(request.Parameters),
                    principal: principal
                );

                // A REVOKE that removed less than it named carries a warning, as the DDL path does.
                ExecuteNonSQLResult dbScopedResult = await executor.ExecuteNonSQLQuery(dbScopedTicket).ConfigureAwait(false);
                return new NonQueryReply { AffectedRows = 0, Warning = dbScopedResult.Warning ?? "" };
            }

            // Explicit transaction — client handles retry and lifecycle. Advice is still collected:
            // it describes the statement's table and informs where the client starts its next
            // transaction; it never relocates this one.
            if (request.TxnHandle is { TxnIdPt: > 0 } handle)
            {
                using RunningStatement statement = transactions.EnterStatement(handle.TxnIdPt, (uint)handle.TxnIdCounter);
                KvTransaction txnState = statement.Transaction;
                try
                {
                    Core.Routing.StatementRoutingCollector? txnCollector = BeginRoutingCollection(request);
                    ExecuteSQLTicket ticket = new(
                        txnState: txnState,
                        database: request.Database,
                        sql: request.Sql ?? "",
                        parameters: ToColumnValueMap(request.Parameters),
                        principal: principal,
                        routing: txnCollector,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);
                    // proto3 strings are never null; an absent warning is the empty string.
                    NonQueryReply txnReply = new() { AffectedRows = result.ModifiedRows, Warning = result.Warning ?? "" };
                    AttachReturning(txnReply, result);
                    RoutingAdvice? txnAdvice = BuildRoutingAdvice(result.Database, txnCollector);
                    if (txnAdvice is not null)
                        txnReply.Routing = txnAdvice;
                    return txnReply;
                }
                catch (Exception)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    throw;
                }
            }

            // Autocommit.
            int modifiedRows = 0;
            // Reset on every attempt below, not accumulated: a retried autocommit statement reports the
            // warning of the attempt that actually committed, not one left over from an aborted try.
            string? warning = null;
            HLCTimestamp causalToken = default;
            Core.Routing.StatementRoutingCollector? routingCollector = BeginRoutingCollection(request);
            DatabaseDescriptor? routingDb = null;
            // The RETURNING part of the reply, built inside each attempt before its commit so an
            // oversized result rolls the statement back rather than failing after it committed.
            NonQueryReply returningReply = new();

            async Task AutocommitDml(CancellationToken innerCt)
            {
                KvTransaction tx = await transactions.StartAsync(
                    request.Database, reqLevel, reqMode, reqLocking, priority: reqPriority, cancellationToken: innerCt).ConfigureAwait(false);
                try
                {
                    ExecuteSQLTicket ticket = new(
                        txnState: tx,
                        database: request.Database,
                        sql: request.Sql ?? "",
                        parameters: ToColumnValueMap(request.Parameters),
                        principal: principal,
                        routing: routingCollector,
                        discardReturningRows: request.DiscardReturningRows
                    );
                    ExecuteNonSQLResult r = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);
                    NonQueryReply attemptReply = new();
                    AttachReturning(attemptReply, r);
                    causalToken = await transactions.CommitOrReleaseAsync(r.Database, tx, CancellationToken.None).ConfigureAwait(false);
                    modifiedRows = r.ModifiedRows;
                    warning = r.Warning;
                    routingDb = r.Database;
                    returningReply = attemptReply;
                }
                catch
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    throw;
                }
            }

            // The call's token reaches the begin and the retries, and never the commit or the rollback: a
            // finalize that a disconnect cuts leaves its locks to expire.
            CamusIsolationLevel resolvedLevel = reqLevel ?? options.DefaultIsolationLevel;
            if (resolvedLevel == CamusIsolationLevel.Serializable)
                await SerializableRetryHelper.ExecuteAutocommitAsync(AutocommitDml, cancellationToken: ct).ConfigureAwait(false);
            else
                await AutocommitDml(ct).ConfigureAwait(false);

            NonQueryReply reply = returningReply;
            reply.AffectedRows = modifiedRows;
            reply.Warning = warning ?? "";
            if (!causalToken.IsNull())
                ApplyCausalToken(reply, causalToken);
            RoutingAdvice? advice = BuildRoutingAdvice(routingDb, routingCollector);
            if (advice is not null)
                reply.Routing = advice;
            return reply;
        });

    // ─── ExecuteDdl ───────────────────────────────────────────────────────────

    /// <summary>
    /// Executes a DDL statement (CREATE / ALTER / DROP / RENAME).
    /// Mirrors the REST <c>/execute-sql-ddl</c> path exactly.
    /// </summary>
    public override Task<DdlReply> ExecuteDdl(SqlRequest request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            CancellationToken ct = context.CancellationToken;
            Principal? principal = await ResolvePrincipalAsync(context).ConfigureAwait(false);
            string sql = request.Sql ?? "";
            NodeAst ast = await ParseUnaryAsync(request, "ExecuteDdl").ConfigureAwait(false);
            await EnforceEndpointAsync(request, SqlEndpointRule.DdlRefusal(ast, SqlTransport.GrpcCall), ast.nodeType).ConfigureAwait(false);

            // Sent in an open transaction, a database-scoped statement resumes it and starts none: the engine runs a
            // GRANT on a function there and refuses the others, which commit at once and which a ROLLBACK could not undo.
            bool isDbManagement = StatementScope.IsDatabaseScopedMutation(ast.nodeType)
                && !(request.TxnHandle is { TxnIdPt: > 0 } && StatementScope.TakesOpenTransaction(ast.nodeType));

            KvTransaction? txnState = null;
            bool newTransaction = false;
            RunningStatement statement = default;

            try
            {
                if (!isDbManagement)
                {
                    (CamusIsolationLevel? reqLevel, CamusTransactionMode? reqMode, KeyValueTransactionLocking? reqLocking, EnginePriority? reqPriority) =
                        ParseLevelMode(request);

                    if (request.TxnHandle is { TxnIdPt: > 0 } handle)
                    {
                        statement = transactions.EnterStatement(handle.TxnIdPt, (uint)handle.TxnIdCounter);
                        txnState = statement.Transaction;
                    }
                    else
                    {
                        txnState = await transactions.StartAsync(
                            request.Database, reqLevel, reqMode, reqLocking, priority: reqPriority, cancellationToken: ct).ConfigureAwait(false);
                        newTransaction = true;
                    }
                }

                ExecuteSQLTicket ticket = new(
                    txnState: txnState!,
                    database: request.Database,
                    sql: sql,
                    parameters: ToColumnValueMap(request.Parameters),
                    principal: principal
                );

                ExecuteDDLSQLResult result = await executor.ExecuteDDLSQL(ticket).ConfigureAwait(false);

                HLCTimestamp commitToken = default;
                if (newTransaction)
                    commitToken = await transactions.CommitOrReleaseAsync(result.Database, txnState!).ConfigureAwait(false);

                DdlReply reply = new() { AffectedRows = result.ModifiedRows, Warning = result.Warning ?? "" };
                if (!commitToken.IsNull())
                    ApplyCausalToken(reply, commitToken);
                return reply;
            }
            catch (Exception)
            {
                if (txnState is not null)
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                throw;
            }
            finally
            {
                statement.Dispose();
            }
        });

    // ─── BatchExecute (duplex) ────────────────────────────────────────────────

    /// <summary>
    /// Pipelines many statements over one bidirectional stream so a client avoids a unary round-trip
    /// per statement. Besides <c>QUERY</c> / <c>NON_QUERY</c>, the transaction lifecycle rides the same
    /// stream — <c>START</c> begins a transaction and returns its handle in-band, <c>COMMIT</c> /
    /// <c>ROLLBACK</c> finalize it — so a whole unit of work (begin, statements, commit) is one duplex
    /// call and many concurrent transactions keep the stream busy. Each inbound request carries a
    /// client-monotonic <c>request_id</c>; every response echoes it, and responses for different ids
    /// interleave on the shared stream (the client demultiplexes by id).
    ///
    /// <para>Ops that share a <see cref="TxnHandle"/> execute in <b>arrival order</b> (a per-handle
    /// serial chain preserves the <c>KvTransaction</c> ordering and read-your-writes the coordinator
    /// session assumes); a <c>START</c> carries no handle yet and runs concurrently, and autocommit ops
    /// (no handle) run concurrently up to <see cref="CamusDBOptions.GrpcBatchMaxInFlight"/>, which also
    /// backpressures the read loop. The chain is per stream, so a client must pin all of one
    /// transaction's ops to a single stream for the ordering to hold.</para>
    ///
    /// <para>Per-op outcome is reported <b>in-band</b> — <c>QueryComplete</c> / <c>NonQueryReply</c> /
    /// <c>start_reply</c> / <c>commit_reply</c> / <c>rollback_reply</c> on success (carrying the causal
    /// token where one exists), a <c>BatchError</c> on failure (carrying the <c>CADBxxxx</c> code so the
    /// client can apply the retry taxonomy) — because gRPC trailers are per-call and this call carries
    /// many ops. A failed op never tears down the others. Batched ops are not server-retried: a
    /// retryable conflict surfaces as its code and the client replays that op. A transaction that a
    /// <c>START</c> opened on this stream and never finalized is rolled back on teardown so a dropped or
    /// half-closed stream cannot orphan it; in-flight autocommit work rolls back via each op's own
    /// handler.</para>
    ///
    /// <para><b>Frames.</b> One stream message may carry several ops (<see cref="BatchStatementKind.Frame"/>),
    /// and one response message may carry several answers. A frame only packs messages: each item is
    /// admitted, authorized, flow-controlled and answered exactly as a lone message is, in item order
    /// (<see cref="AdmitBatchFrameAsync"/>), and responses leave through the stream's one
    /// <see cref="BatchResponseWriter"/>. Support is announced on the response headers, and a response
    /// frame goes only to a peer that proved it reads them (an accept request header, or a request
    /// frame) — see <see cref="BatchFrames"/> for why support can never be probed.</para>
    ///
    /// <para><b>A transaction in one frame.</b> Two additions (contract version 2) let a short
    /// transaction cost one or two exchanges instead of one per op. An item may name the START
    /// earlier in its frame instead of a handle that does not exist yet; the server chains it behind
    /// that START and runs it on the handle the START minted (<see cref="FrameStart"/>). And a
    /// <see cref="BatchStatementKind.CommitIfOk"/> item commits only when no earlier op of its
    /// transaction failed, answering the first failure otherwise
    /// (<see cref="RunBatchCommitIfOkAsync"/>). Neither changes what a frame is: items still get no
    /// atomicity from the frame, every op still answers by its own id, and a failed statement still
    /// ends its transaction as it always did.</para>
    /// </summary>
    public override Task BatchExecute(
        IAsyncStreamReader<BatchExecuteRequest> requestStream,
        IServerStreamWriter<BatchExecuteResponse> responseStream,
        ServerCallContext context)
        // Through the same boundary as every other method, so a stream that ends over its authority
        // ends as UNAUTHENTICATED with the domain code attached. A raw exception reaches the client
        // as UNKNOWN, which its token handling does not recognise — so it never logs in again, and
        // reopens the stream with the same rejected token.
        => InvokeStreamingAsync(() => BatchExecuteCoreAsync(requestStream, responseStream, context));

    private async Task BatchExecuteCoreAsync(
        IAsyncStreamReader<BatchExecuteRequest> requestStream,
        IServerStreamWriter<BatchExecuteResponse> responseStream,
        ServerCallContext context)
    {
        // Authenticate once here so a missing or invalid token fails the entire batch call before any
        // op runs — the fail-closed shape this path has always had. The answer is not kept for the
        // life of the stream, and the stream does not die with its token either: see StreamAuthority.
        using StreamAuthority? authority = await OpenStreamAuthorityAsync(context).ConfigureAwait(false);

        // BatchExecute is a long-lived duplex stream that a multiplexing client keeps open across many
        // operations, blocking below in ReadAllAsync between requests. context.CancellationToken only
        // fires on CLIENT disconnect, so on a graceful SERVER shutdown Kestrel would otherwise wait for
        // this "active" streaming call the full host ShutdownTimeout (~30s). Link the host's
        // ApplicationStopping token so shutdown ends the read loop promptly; the finally block still rolls
        // back any transaction left open on the stream.
        //
        // The third token ends an idle stream whose authority is found gone by the scheduled expiry
        // lookup; without it such a stream would sit open until an operation that may never come.
        using CancellationTokenSource shutdownLinked = CancellationTokenSource.CreateLinkedTokenSource(
            context.CancellationToken,
            appLifetime.ApplicationStopping,
            authority?.AuthorityEnded ?? CancellationToken.None);
        CancellationToken ct = shutdownLinked.Token;

        // Announce that this server reads request frames, before the first request is read. A client
        // sends a frame only on a stream where it saw this header: a server built before frames runs
        // an unknown op kind as a NON_QUERY, so support can be announced but never probed. Written
        // after authentication, so a refused stream still ends with its status and nothing else.
        await context.WriteResponseHeadersAsync(new Metadata
        {
            { BatchFrames.HeaderName, BatchFrames.Version.ToString(System.Globalization.CultureInfo.InvariantCulture) },
        }).ConfigureAwait(false);

        int maxInFlight = Math.Max(1, options.GrpcBatchMaxInFlight);

        // Bounds how many requests may be read-and-buffered (queued in a per-handle chain or executing)
        // before the read loop pauses — a memory guard only. Deliberately much wider than the execution
        // limit: a pipelining client fires a whole transaction's statements at once, and each queues
        // behind its chain predecessor. When those queued ops counted against the EXECUTION limit, ~3
        // pipelining transactions exhausted it, the read loop stalled, and every unread op behind them
        // (other transactions' statements and commits) waited seconds — measured as a 7x throughput
        // collapse with execute p99 at 2s. Queued chain ops cost only memory; only running ops cost CPU.
        int maxBuffered = maxInFlight * 8;

        BatchStreamState state = new(
            authority,
            // The one writer of the response stream: op handlers and row sinks queue their messages
            // here instead of taking turns on the transport — see BatchResponseWriter.
            new BatchResponseWriter(responseStream, ct),
            inFlight: new SemaphoreSlim(maxInFlight, maxInFlight),
            readBuffer: new SemaphoreSlim(maxBuffered, maxBuffered),
            // Per-txn-handle serial chains so same-handle ops run strictly in arrival order, plus the
            // outstanding-op count that teardown waits on. The chain is per stream (this call): it orders
            // only same-handle ops that arrive here, which is why the client must pin all of a
            // transaction's ops to one stream — see the client routing contract. Keyed by the raw
            // (pt, counter) pair rather than a formatted string so no per-op key string is allocated on
            // the multiplexed hot path. The tracker deliberately keeps no history of finished ops: a
            // stream lives for a whole client session, so a per-op Task kept here would retain one async
            // state machine per op for that session — see the BatchStreamTracker summary.
            new BatchStreamTracker(maxBuffered),
            // Statements prepared by ops on this stream. Owned by the call, so it is freed with the
            // call — a stream that ends for any reason takes its handles with it.
            new StreamPreparedStatements(options),
            ct);

        BatchStreamTracker tracker = state.Tracker;
        ConcurrentDictionary<(long Pt, uint Counter), bool> startedHandles = state.StartedHandles;

        // A client that reads response frames may say so when it opens the stream, so that a single
        // caller, who never sends a request frame, still gets its results as frames.
        if (int.TryParse(context.RequestHeaders.GetValue(BatchFrames.AcceptHeaderName), out int accepts) && accepts >= 1)
            state.Writer.MarkPeerReadsFrames();

        // The ops of this stream run in this call's async flow, so setting the origin here labels every
        // one of them as a stream op in SHOW QUERIES. The stream itself counts on its connection for
        // as long as the call lasts.
        CamusDB.Core.Diagnostics.ClientConnection? streamConnection = CamusDB.Core.Diagnostics.StatementOrigin.Current?.Connection;
        if (streamConnection is not null)
        {
            CamusDB.Core.Diagnostics.StatementOrigin.Current =
                streamConnection.OriginFor(CamusDB.App.Middleware.ClientActivityMiddleware.GrpcStreamTransport);
            streamConnection.StreamStarted();
        }

        try
        {
            await foreach (BatchExecuteRequest req in requestStream.ReadAllAsync(ct).ConfigureAwait(false))
            {
                // When the read loop received the message. A profiled query measures its span on
                // the stream from here, so the admission of the frame items before it is counted.
                long receivedAt = QueryStageProfile.Enabled ? Stopwatch.GetTimestamp() : 0;

                if (req.Kind == BatchStatementKind.Frame)
                    await AdmitBatchFrameAsync(state, req, receivedAt).ConfigureAwait(false);
                else if (req.TxnStartRef != 0)
                    await RefuseBatchOpAsync(state, req, CamusDBErrorCodes.InvalidInput,
                        "txn_start_ref is only valid on an item of a frame").ConfigureAwait(false);
                else
                    await AdmitBatchOpAsync(state, req, receivedAt: receivedAt).ConfigureAwait(false);
            }

            await tracker.DrainAsync().ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Client dropped the stream. In-flight ops observe ct and roll back their own autocommit
            // work; drain best-effort so nothing is left running.
            try { await tracker.DrainAsync().ConfigureAwait(false); } catch { /* handled per-op */ }

            // Cancelled by the authority ending, not by the client leaving: the client is still there
            // and must learn why, so that it logs in again instead of waiting on a closed stream.
            if (authority is { HasEnded: true })
                throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication failed");
        }
        catch (IOException) when (context.CancellationToken.IsCancellationRequested)
        {
            // The same event as above, seen from the transport: a client that went away without closing
            // its stream aborts the read instead of cancelling it. It is not a server fault, so it is
            // kept out of the error boundary, which would log it as one on every client exit.
            try { await tracker.DrainAsync().ConfigureAwait(false); } catch { /* handled per-op */ }
        }
        finally
        {
            // A read-loop failure that is neither a normal end nor a cancel skips both drains above.
            // Draining here too keeps the rule that no op is still running when the survivors roll
            // back. Draining twice is safe; the second call waits for the same signal.
            try { await tracker.DrainAsync().ConfigureAwait(false); } catch { /* handled per-op */ }

            // Every op has completed, so nothing more can be queued. On a normal end this writes what
            // the ops queued; on a dead call the writer already stopped and what is left is dropped.
            // Either way no write to the response stream can run after this line, so none can race
            // the end of the call.
            await state.Writer.CompleteAsync().ConfigureAwait(false);

            await RollbackStartedSurvivorsAsync(startedHandles).ConfigureAwait(false);

            streamConnection?.StreamEnded();
        }
    }

    /// <summary>
    /// What one <see cref="BatchExecute"/> stream shares between its read loop and its ops. It exists
    /// so that admission is one method (<see cref="AdmitBatchOpAsync"/>) that the read loop calls for
    /// a lone request and for every item of a request frame: a second admission path would be a
    /// second place to keep the ordering, flow-control and authority rules.
    /// </summary>
    private sealed class BatchStreamState
    {
        public BatchStreamState(
            StreamAuthority? authority,
            BatchResponseWriter writer,
            SemaphoreSlim inFlight,
            SemaphoreSlim readBuffer,
            BatchStreamTracker tracker,
            StreamPreparedStatements prepared,
            CancellationToken ct)
        {
            Authority = authority;
            Writer = writer;
            InFlight = inFlight;
            ReadBuffer = readBuffer;
            Tracker = tracker;
            Prepared = prepared;
            Ct = ct;

            // One delegate for the whole stream instead of a closure per op: releasing the read-buffer
            // slot and reporting completion are the same two steps for every op.
            OnOpCompleted = completed =>
            {
                ReadBuffer.Release();
                Tracker.Complete(completed);
            };
        }

        /// <summary>Null when authentication is off.</summary>
        public StreamAuthority? Authority { get; }

        public BatchResponseWriter Writer { get; }

        /// <summary>Bounds the ops that execute at the same time.</summary>
        public SemaphoreSlim InFlight { get; }

        /// <summary>Bounds the ops that were read and did not complete yet — a memory guard.</summary>
        public SemaphoreSlim ReadBuffer { get; }

        public BatchStreamTracker Tracker { get; }

        public StreamPreparedStatements Prepared { get; }

        public CancellationToken Ct { get; }

        public Action<Task> OnOpCompleted { get; }

        /// <summary>
        /// Transactions begun by a batched START on this stream but not yet finalized. A stream that
        /// ends (normally or by cancellation) without a matching COMMIT/ROLLBACK must not leak an open
        /// transaction, so any survivor here is rolled back on teardown. Written from concurrent op
        /// handlers, hence concurrent. The key IS the handle pair; the bool value carries nothing.
        /// </summary>
        public ConcurrentDictionary<(long Pt, uint Counter), bool> StartedHandles { get; } = new();

        /// <summary>Set by the read loop only. Keeps the nested-frame warning to one per stream.</summary>
        public bool NestedFrameLogged { get; set; }

        /// <summary>
        /// The chain key of every open transaction whose START was named by items of its own frame,
        /// by the handle that START minted. Those items were chained under a stream-local alias key
        /// before the handle existed, and every later op that arrives with the real handle must join
        /// that same chain, so admission looks a handle up here before it uses the handle as the key.
        /// Written by the START op before it answers — the client cannot send the handle before it
        /// has read the reply — and removed when the transaction's COMMIT, COMMIT_IF_OK or ROLLBACK
        /// op completes. Concurrent because the ops write and the read loop reads.
        /// </summary>
        public ConcurrentDictionary<(long Pt, uint Counter), (long Pt, uint Counter)> HandleAliases { get; } = new();

        /// <summary>
        /// The first failure answered on each transaction chain, by chain key, which is what a
        /// COMMIT_IF_OK answers instead of committing. Written by the chain's own ops, which run one
        /// at a time, and removed when the transaction's finalize op completes. Concurrent because
        /// different chains write at the same time.
        /// </summary>
        public ConcurrentDictionary<(long Pt, uint Counter), BatchOpFailure> ChainFailures { get; } = new();

        private uint aliasSeq;

        /// <summary>
        /// A chain key for a transaction whose handle does not exist yet. A real handle always has
        /// a positive <c>TxnIdPt</c> (see <see cref="HandleKey"/>), so a key whose first half is zero
        /// can never collide with one, and the counter is unique for the life of the stream.
        /// Read-loop only.
        /// </summary>
        public (long Pt, uint Counter) NewAliasKey() => (0, ++aliasSeq);
    }

    /// <summary>A terminal failure one batch op answered with: its domain code and message.</summary>
    private sealed record BatchOpFailure(string Code, string Message);

    /// <summary>
    /// A START inside a request frame that later items of the same frame name by its request id
    /// (<c>txn_start_ref</c>). Those items are admitted before the START has answered, so they are
    /// chained behind it under a stream-local alias key and read its outcome here once their
    /// predecessor completed: the handle the START minted, which each of them then runs on, or the
    /// failure it answered with, which each of them then answers too. The START op writes one of the
    /// two before its task completes and the frame-mates read after awaiting that task, so the
    /// task's completion is the only synchronization needed.
    /// </summary>
    private sealed class FrameStart((long Pt, uint Counter) aliasKey)
    {
        public (long Pt, uint Counter) AliasKey { get; } = aliasKey;

        public TxnHandle? Handle { get; set; }

        public BatchOpFailure? Failure { get; set; }
    }

    /// <summary>
    /// Admits the items of one request frame, <b>in item order</b>, each through
    /// <see cref="AdmitBatchOpAsync"/> exactly as if it had arrived as its own stream message. A frame
    /// is a transport packing only: it gives its items no atomicity and no ordering beyond arrival
    /// order, which is the order the per-handle chain already keeps.
    ///
    /// <para><b>Flow control stays per item.</b> Each item awaits its own read-buffer slot before the
    /// next item is looked at. Never reserve the slots of a frame up front: a frame larger than the
    /// free slots would block the read loop against ops that cannot complete until it reads on.</para>
    ///
    /// <para><b>A whole transaction may ride one frame.</b> An item may name a START earlier in the
    /// frame (<c>txn_start_ref</c>) instead of a handle that does not exist yet. Such a START is
    /// admitted as the head of an alias chain (<see cref="FrameStart"/>) and every item that names
    /// it is chained behind it, so the statements run after the START in item order and resolve the
    /// handle from the START's outcome. The reference must point backwards, at a START of this
    /// frame; anything else is refused with <see cref="CamusDBErrorCodes.InvalidInput"/> and runs
    /// nothing, because a wrong reference run as an autocommit statement would be a silent write
    /// outside the transaction the client meant.</para>
    ///
    /// <para>The byte size of a frame cannot be checked here. The transport rejects a message over
    /// its limit before it is parsed and resets the stream, so the byte budget is the sender's duty.
    /// The item limit can be checked: items past <see cref="BatchFrames.MaxItems"/> are not run and
    /// each is answered with the retryable <see cref="CamusDBErrorCodes.TransactionMustRetry"/> by
    /// its own <c>request_id</c> ("nothing was written; send it again"). A refused COMMIT or ROLLBACK
    /// leaves its transaction open, as any op that never ran does.</para>
    ///
    /// <para>A frame inside a frame is never run. Each op directly inside it is refused with
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> by its own <c>request_id</c> so that no caller
    /// waits for an answer; the nested frame itself has no <c>request_id</c> and gets no answer.</para>
    /// </summary>
    private async Task AdmitBatchFrameAsync(BatchStreamState state, BatchExecuteRequest frame, long receivedAt)
    {
        // A request frame proves that this peer reads response frames. An empty frame proves it as well.
        state.Writer.MarkPeerReadsFrames();

        Google.Protobuf.Collections.RepeatedField<BatchExecuteRequest> items = frame.Items;
        ServerDiagnostics.RecordRequestFrame(items.Count);

        // The request ids this frame's items name as their START, found in one pass before anything
        // is admitted, so that a START knows on admission whether it heads an alias chain. Null for
        // the common frame that names none, which then pays nothing for the feature.
        HashSet<int>? referenced = null;
        for (int i = 0; i < items.Count; i++)
        {
            if (items[i].TxnStartRef != 0)
                (referenced ??= new HashSet<int>()).Add(items[i].TxnStartRef);
        }

        // The named STARTs admitted so far, by request id: a reference resolves only backwards.
        Dictionary<int, FrameStart>? starts = null;

        for (int i = 0; i < items.Count; i++)
        {
            BatchExecuteRequest item = items[i];

            if (item.Kind == BatchStatementKind.Frame)
            {
                if (!state.NestedFrameLogged)
                {
                    state.NestedFrameLogged = true;
                    logger.LogWarning("BatchExecute: a request frame held a frame; the ops inside it were refused");
                }

                for (int j = 0; j < item.Items.Count; j++)
                {
                    if (item.Items[j].Kind != BatchStatementKind.Frame)
                        await RefuseBatchOpAsync(state, item.Items[j], CamusDBErrorCodes.InvalidInput,
                            "A frame inside a frame is not run").ConfigureAwait(false);
                }

                continue;
            }

            if (i >= BatchFrames.MaxItems)
            {
                await RefuseBatchOpAsync(state, item, CamusDBErrorCodes.TransactionMustRetry,
                    $"The request frame holds more than {BatchFrames.MaxItems} ops; this op was not run").ConfigureAwait(false);
                continue;
            }

            if (item.TxnStartRef != 0)
            {
                if (starts is null || !starts.TryGetValue(item.TxnStartRef, out FrameStart? start))
                {
                    await RefuseBatchOpAsync(state, item, CamusDBErrorCodes.InvalidInput,
                        "txn_start_ref must name a START earlier in the same frame").ConfigureAwait(false);
                    continue;
                }

                if (item.Kind is BatchStatementKind.Start or BatchStatementKind.Prepare or BatchStatementKind.Close
                    || item.Request?.TxnHandle is { TxnIdPt: > 0 })
                {
                    await RefuseBatchOpAsync(state, item, CamusDBErrorCodes.InvalidInput,
                        "txn_start_ref is only valid on a statement, COMMIT, COMMIT_IF_OK or ROLLBACK that carries no txn_handle").ConfigureAwait(false);
                    continue;
                }

                await AdmitBatchOpAsync(state, item, startRef: start, receivedAt: receivedAt).ConfigureAwait(false);
                continue;
            }

            if (item.Kind == BatchStatementKind.Start && referenced is not null && referenced.Contains(item.RequestId))
            {
                FrameStart start = new(state.NewAliasKey());
                (starts ??= new Dictionary<int, FrameStart>())[item.RequestId] = start;
                await AdmitBatchOpAsync(state, item, frameStart: start, receivedAt: receivedAt).ConfigureAwait(false);
                continue;
            }

            await AdmitBatchOpAsync(state, item, receivedAt: receivedAt).ConfigureAwait(false);
        }
    }

    /// <summary>Answers an op that is not run with a <c>BatchError</c> by its own <c>request_id</c>. Takes no slot.</summary>
    private static ValueTask RefuseBatchOpAsync(BatchStreamState state, BatchExecuteRequest req, string code, string message)
        => state.Writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId = req.RequestId,
            Error = new BatchError { Code = code, Message = message },
        }, state.Ct);

    /// <summary>
    /// Admits one op: resolves its principal, takes one read-buffer slot, and starts it — chained
    /// after the previous op of its chain, or gated by the execution limit alone. Called only from
    /// the read loop, one op at a time, which is what makes "arrival order" well defined for the
    /// per-handle chain. It returns when the op is started, not when it completes.
    ///
    /// <para><b>Which chain.</b> An op that names a START in its frame (<paramref name="startRef"/>)
    /// joins that START's alias chain. An op that carries a handle joins the handle's chain, which
    /// is an alias chain when the transaction began inside a frame
    /// (<see cref="BatchStreamState.HandleAliases"/>) and the handle's own key otherwise. A START
    /// that its frame-mates name (<paramref name="frameStart"/>) is chained as the head of its alias
    /// chain, so that they run after it; every other START, and every autocommit op, is unchained.</para>
    ///
    /// <para><paramref name="receivedAt"/> is when the read loop received the stream message that
    /// carries the op, or 0 when the stage profile is off.</para>
    /// </summary>
    private async Task AdmitBatchOpAsync(
        BatchStreamState state, BatchExecuteRequest req, FrameStart? startRef = null, FrameStart? frameStart = null,
        long receivedAt = 0)
    {
        CancellationToken ct = state.Ct;

        // A query's stage clock opens here, so the op's admission is part of its profile. It flows to
        // the op through the async context. It is published when the op has ended (RunBatchOpAsync)
        // and the stream's writer has written what the op handed it.
        QueryStageClock? stageClock = req.Kind == BatchStatementKind.Query ? QueryStageProfile.Begin() : null;
        stageClock?.MarkReceived(receivedAt);
        long admitStart = stageClock is null ? 0 : Stopwatch.GetTimestamp();

        // Re-resolve before the op is admitted, so an authorization change reaches this stream
        // instead of waiting for the client to open a new one. Resolved here, ahead of the two
        // reservations below, because a token that has become invalid must fail without first
        // taking a slot it will never release. One resolution covers one op, never a whole frame.
        Principal? opPrincipal;
        try
        {
            opPrincipal = state.Authority is null
                ? null
                : await executor.ResolveStreamPrincipalAsync(state.Authority).ConfigureAwait(false);
        }
        catch (CamusDBException ex) when (ex.Code != CamusDBErrorCodes.AuthenticationFailed)
        {
            // The catalog could not be read. That says nothing about the authority, so it costs
            // this one op and not the stream — and every transaction pinned to it.
            CommandFailureLog.LogFailure(logger, ex);
            await RefuseBatchOpAsync(state, req, ex.Code, ex.Message).ConfigureAwait(false);
            if (frameStart is not null)
                frameStart.Failure = new BatchOpFailure(ex.Code, ex.Message);
            return;
        }

        // Memory-bound only. The execution limit (InFlight) is acquired inside the op, AFTER its
        // chain predecessor completes, so an op queued behind its transaction's chain never pins
        // an execution slot it cannot use yet — see maxBuffered in the caller for the failure this avoids.
        await state.ReadBuffer.WaitAsync(ct).ConfigureAwait(false);

        BatchStreamTracker tracker = state.Tracker;
        (long Pt, uint Counter)? chainKey;
        if (startRef is not null)
            chainKey = startRef.AliasKey;
        else if (frameStart is not null)
            chainKey = frameStart.AliasKey;
        else if (HandleKey(req.Request?.TxnHandle) is { } handle)
            chainKey = state.HandleAliases.TryGetValue(handle, out (long Pt, uint Counter) alias) ? alias : handle;
        else
            chainKey = null;
        stageClock?.AddElapsed(QueryStage.Admit, admitStart);

        // Reserve the outstanding-op reference before the op exists: an op can finish before
        // this line returns, and its completion callback must not decrement a count that was
        // never incremented.
        tracker.Enter();

        Task op;
        if (chainKey is { } key)
        {
            Task prev = tracker.PredecessorFor(key);
            op = RunBatchOpAfterAsync(prev, state, req, opPrincipal, key, startRef, frameStart);
        }
        else
        {
            op = RunBatchOpGatedAsync(state, req, opPrincipal, chainKey: null, frameStart: null);
        }

        // Attach the completion callback before anything else can fail: without it the
        // reserved reference above would never come back and teardown would wait forever.
        _ = op.ContinueWith(state.OnOpCompleted, TaskScheduler.Default);

        if (chainKey is { } recorded)
            tracker.RecordTail(recorded, op);
    }

    /// <summary>
    /// Authenticates a <see cref="BatchExecute"/> stream from its opening metadata, or returns null
    /// when authentication is off.
    ///
    /// <para><b>Why a batch stream needs more than a resolved principal.</b> This stream is long-lived by
    /// design — a multiplexing client keeps one open across a whole session — and it presents a token
    /// exactly once, when it opens. Two opposite mistakes are available. Keeping the principal resolved
    /// at open makes it the authorization for every operation until the client reconnects, so a
    /// <c>GRANT</c> takes a token lifetime to arrive and a revocation never does. Resolving that one
    /// token again per operation fixes both and ends every healthy stream at the token's expiry, along
    /// with the transactions pinned to it. <see cref="StreamAuthority"/> is the model that avoids both:
    /// authorization is refreshed per operation within
    /// <see cref="CamusDBOptions.AuthenticationCacheTtl"/>, a logout, revocation, password change or
    /// dropped account ends the stream, and an ordinary token expiry does not.</para>
    /// </summary>
    private async Task<StreamAuthority?> OpenStreamAuthorityAsync(ServerCallContext context)
    {
        if (!options.AuthenticationEnabled)
            return null;

        GrpcTransportSecurity.EnsureSecureTransport(context, options);

        return await executor.OpenStreamAuthorityAsync(BearerOf(context)).ConfigureAwait(false);
    }

    /// <summary>
    /// Rolls back any transaction that a batched START opened on a stream that is now tearing down
    /// without a matching COMMIT/ROLLBACK, so a client crash or half-close cannot orphan an open
    /// transaction. Best-effort and idempotent: a handle already finalized elsewhere throws from
    /// <see cref="HttpTransactionCoordinator.GetState"/> and is treated as nothing-to-do. Uses no
    /// cancellation token because it must still run when the stream's token is already cancelled.
    /// </summary>
    private async Task RollbackStartedSurvivorsAsync(
        ConcurrentDictionary<(long Pt, uint Counter), bool> startedHandles)
    {
        foreach (KeyValuePair<(long Pt, uint Counter), bool> entry in startedHandles.ToArray())
        {
            if (!startedHandles.TryRemove(entry.Key, out _))
                continue;
            try
            {
                KvTransaction tx = transactions.GetState(entry.Key.Pt, entry.Key.Counter);
                await transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
            }
            catch
            {
                // Already finalized/unknown — nothing to roll back.
            }
        }
    }

    private static (long Pt, uint Counter)? HandleKey(TxnHandle? handle)
        => handle is { TxnIdPt: > 0 } h ? (h.TxnIdPt, h.TxnIdCounter) : null;

    /// <summary>
    /// Chains a batch op after the previous op of its chain so the two run in order, then records
    /// the op's failure, if any, as the chain's first failure for a later <c>COMMIT_IF_OK</c>. An op
    /// that names a START in its frame (<paramref name="startRef"/>) is also where that START's
    /// outcome is read: its predecessor is the START (or a frame-mate chained behind it), so by the
    /// time it runs the START has either minted the handle, which is put on the op before it runs,
    /// or failed, in which case the op is answered with the START's failure and never runs.
    /// </summary>
    private async Task RunBatchOpAfterAsync(
        Task prev,
        BatchStreamState state,
        BatchExecuteRequest req,
        Principal? principal,
        (long Pt, uint Counter) chainKey,
        FrameStart? startRef,
        FrameStart? frameStart)
    {
        // RunBatchOpAsync never throws, so the previous op cannot fault the chain — but await it
        // defensively so a same-handle op only starts once its predecessor has fully completed.
        // The execution slot is acquired only AFTER the predecessor: while queued in the chain this op
        // consumes no execution capacity, so a pipelining transaction cannot starve the stream.
        using (QueryStageProfile.Measure(QueryStage.ChainWait))
        {
            try { await prev.ConfigureAwait(false); } catch { /* predecessor reported its own outcome */ }
        }

        if (startRef is not null && !TryResolveStartRef(req, startRef, out BatchOpFailure? startFailure))
        {
            // There is no transaction to run this op on. It takes no execution slot, and its answer
            // is not recorded on the chain: a COMMIT_IF_OK that names the same START reads the
            // START's failure itself, and no op can ever arrive with a handle that was never minted.
            await RefuseBatchOpAsync(state, req, startFailure!.Code, startFailure.Message).ConfigureAwait(false);
            return;
        }

        BatchOpFailure? failure = await RunBatchOpGatedAsync(state, req, principal, chainKey, frameStart).ConfigureAwait(false);

        // First failure wins: it is the one that ended the transaction, and the one a client that
        // awaits only its conditional commit needs to see. A START that failed is not recorded: its
        // frame-mates answer its failure directly (above) and nothing else can join its chain.
        if (failure is not null && frameStart is null)
            state.ChainFailures.TryAdd(chainKey, failure);
    }

    /// <summary>
    /// Puts the handle a frame START minted on the op that named it, or reports the START's
    /// failure. Called only after the START's task completed, which is what publishes the outcome.
    /// </summary>
    private static bool TryResolveStartRef(BatchExecuteRequest req, FrameStart startRef, out BatchOpFailure? failure)
    {
        if (startRef.Handle is { } handle)
        {
            // Each op gets its own copy: the reply message and every op's request are serialized
            // and read independently, and a shared instance would tie their lifetimes together.
            // An op with no request at all fails for that on its own once it runs.
            if (req.Request is not null)
                req.Request.TxnHandle = handle.Clone();

            failure = null;
            return true;
        }

        failure = startRef.Failure ?? new BatchOpFailure("CADB0000", "The START this op names did not answer");
        return false;
    }

    /// <summary>Acquires an execution slot, runs the op, releases the slot. The slot bounds concurrently
    /// EXECUTING ops only; buffering is bounded separately by the read loop's memory guard. Returns the
    /// failure the op answered with, or null when it answered a success — or nothing, because the stream
    /// ended before it could start.</summary>
    private async Task<BatchOpFailure?> RunBatchOpGatedAsync(
        BatchStreamState state,
        BatchExecuteRequest req,
        Principal? principal,
        (long Pt, uint Counter)? chainKey,
        FrameStart? frameStart)
    {
        CancellationToken ct = state.Ct;

        // An op that waits for a slot waits for the server, so its transaction is not idle.
        using RunningStatement arrived = HandleKey(req.Request?.TxnHandle) is { } handle
            ? transactions.TryEnterStatement(handle.Pt, handle.Counter)
            : default;

        try
        {
            using QueryStageProfile.StageScope slotWait = QueryStageProfile.Measure(QueryStage.SlotWait);
            await state.InFlight.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Stream tearing down before this op could start; nothing was executed, nothing to report.
            if (frameStart is not null)
                frameStart.Failure = new BatchOpFailure("CADB0000", "The stream ended before the START could run");
            return null;
        }

        try
        {
            return await RunBatchOpAsync(state, req, principal, chainKey, frameStart).ConfigureAwait(false);
        }
        finally
        {
            state.InFlight.Release();
        }
    }

    /// <summary>
    /// Executes one batched op and reports its outcome in-band. Never throws — a domain error becomes
    /// a terminal <c>BatchError</c> for this op's <c>request_id</c>, leaving other ops untouched — and
    /// returns that failure (code and message) so the chain can remember it, or null on success.
    ///
    /// <para>Two pieces of transaction bookkeeping live here because every finalize path passes
    /// through this method: a START named by its frame-mates publishes its outcome to them
    /// (<paramref name="frameStart"/>) before this task completes, and a COMMIT, COMMIT_IF_OK or
    /// ROLLBACK, whatever its outcome, closes its transaction's chain records
    /// (<see cref="BatchStreamState.HandleAliases"/>, <see cref="BatchStreamState.ChainFailures"/>)
    /// once it has answered: after a finalize the transaction is over on the server, and any later
    /// op on its handle is answered as unknown either way.</para>
    /// </summary>
    private async Task<BatchOpFailure?> RunBatchOpAsync(
        BatchStreamState state,
        BatchExecuteRequest req,
        Principal? principal,
        (long Pt, uint Counter)? chainKey,
        FrameStart? frameStart)
    {
        BatchResponseWriter writer = state.Writer;
        CancellationToken ct = state.Ct;

        // Count each batched op individually (not the long-lived duplex stream) toward the foreground
        // load signal, so a node saturated purely over BatchExecute still backs off auto-analyze.
        loadGauge.Increment();

        // Per-op request instrumentation over the multiplexed batch transport: this is the real
        // one-logical-operation boundary, not the duplex stream's lifetime.
        string operation = MapBatchOperation(req.Kind);
        string outcome = ServerDiagnostics.Tags.Outcome.Ok;
        BatchOpFailure? failure = null;
        long requestStart = Stopwatch.GetTimestamp();
        ServerDiagnostics.AddRequestInFlight(ServerDiagnostics.Tags.Transport.GrpcBatch, 1);

        // Root span for one logical operation carried over the multiplexed stream (not the duplex
        // connection lifetime). Child spans (parse/execute/commit) parent to it via Activity.Current.
        using System.Diagnostics.Activity? requestSpan = ServerDiagnostics.StartSpan(ServerDiagnostics.Spans.Request);
        requestSpan?.SetTag("operation", operation);
        requestSpan?.SetTag("transport", ServerDiagnostics.Tags.Transport.GrpcBatch);
        try
        {
            SqlRequest request = req.Request
                ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Batch request is missing 'request'");

            switch (req.Kind)
            {
                case BatchStatementKind.Query:
                    await RunBatchQueryAsync(req.RequestId, request, writer, state.Prepared, principal, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.Prepare:
                    await RunBatchPrepareAsync(req.RequestId, request, writer, state.Prepared, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.Close:
                    await RunBatchCloseAsync(req.RequestId, request, writer, state.Prepared, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.Start:
                    await RunBatchStartAsync(req.RequestId, request, state, frameStart, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.Commit:
                    await RunBatchCommitAsync(req.RequestId, request, writer, state.StartedHandles, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.CommitIfOk:
                    failure = await RunBatchCommitIfOkAsync(req.RequestId, request, state, chainKey, ct).ConfigureAwait(false);
                    if (failure is not null)
                        outcome = ClassifyOutcome(failure.Code);
                    break;
                case BatchStatementKind.Rollback:
                    await RunBatchRollbackAsync(req.RequestId, request, writer, state.StartedHandles, ct).ConfigureAwait(false);
                    break;
                case BatchStatementKind.NonQuery:
                case BatchStatementKind.Unspecified:
                default:
                    // A retryable abort comes back as a value and is answered exactly as the thrown one is.
                    CamusDBException? abort = await RunBatchNonQueryAsync(req.RequestId, request, writer, state.Prepared, principal, ct).ConfigureAwait(false);
                    if (abort is not null)
                    {
                        outcome = ClassifyOutcome(abort.Code);
                        failure = new BatchOpFailure(abort.Code, abort.Message);
                        await WriteBatchFailureAsync(req.RequestId, abort, writer, ct).ConfigureAwait(false);
                    }
                    break;
            }
        }
        catch (OperationCanceledException)
        {
            // Stream cancelled — the op's own handler already rolled back; don't write onto a dead stream.
            outcome = ServerDiagnostics.Tags.Outcome.Canceled;
        }
        catch (CamusDBException ex)
        {
            outcome = ClassifyOutcome(ex.Code);
            failure = new BatchOpFailure(ex.Code, ex.Message);
            await WriteBatchFailureAsync(req.RequestId, ex, writer, ct).ConfigureAwait(false);
        }
        catch (RpcException ex) when (KahunaRetryPolicy.IsTransientTransportFailure(ex, ct))
        {
            // A Kahuna forward refused by a dead partition leader that no in-server retry absorbed is
            // answered as the retryable code the client replays from BeginAsync, never as CADB0000: the
            // failing endpoint is a healthy follower, and a generic internal error on it teaches the
            // client's endpoint health exactly the wrong lesson.
            CamusDBException mapped = KahunaRetryPolicy.ToMustRetry(ex, "statement");
            outcome = ClassifyOutcome(mapped.Code);
            failure = new BatchOpFailure(mapped.Code, mapped.Message);
            CommandFailureLog.LogFailure(logger, mapped);
            await writer.TryWriteAsync(new BatchExecuteResponse
            {
                RequestId = req.RequestId,
                Error = new BatchError { Code = mapped.Code, Message = mapped.Message },
            }, ct).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            outcome = ServerDiagnostics.Tags.Outcome.InternalError;
            failure = new BatchOpFailure("CADB0000", "Internal server error");
            logger.LogError("{Name}: {Message}", ex.GetType().Name, ex.Message);
            await writer.TryWriteAsync(new BatchExecuteResponse
            {
                RequestId = req.RequestId,
                Error = new BatchError { Code = "CADB0000", Message = "Internal server error" },
            }, ct).ConfigureAwait(false);
        }
        finally
        {
            // A START named by its frame-mates publishes its outcome before this task completes,
            // which is what they await. A START that minted its handle published it already; any
            // other end — a failure, or a cancel that wrote nothing — is a failure to them.
            if (frameStart is not null && frameStart.Handle is null)
                frameStart.Failure = failure ?? new BatchOpFailure("CADB0000", "The START this op names did not answer");

            if (chainKey is { } key && req.Kind is BatchStatementKind.Commit or BatchStatementKind.CommitIfOk or BatchStatementKind.Rollback)
            {
                state.ChainFailures.TryRemove(key, out _);
                if (HandleKey(req.Request?.TxnHandle) is { } handle)
                    state.HandleAliases.TryRemove(handle, out _);
            }

            loadGauge.Decrement();
            ServerDiagnostics.AddRequestInFlight(ServerDiagnostics.Tags.Transport.GrpcBatch, -1);
            ServerDiagnostics.RecordRequest(
                operation, ServerDiagnostics.Tags.Transport.GrpcBatch, outcome,
                Stopwatch.GetElapsedTime(requestStart).TotalMilliseconds);
            if (QueryStageProfile.Current is { } stageClock)
            {
                stageClock.AddElapsed(QueryStage.Request, requestStart);
                stageClock.CompleteOp();
            }
            requestSpan?.SetTag("outcome", outcome);
            if (outcome != ServerDiagnostics.Tags.Outcome.Ok)
                requestSpan?.SetStatus(System.Diagnostics.ActivityStatusCode.Error);
        }

        return failure;
    }

    /// <summary>Maps a batch statement kind to the bounded <c>operation</c> metric tag.</summary>
    private static string MapBatchOperation(BatchStatementKind kind) => kind switch
    {
        BatchStatementKind.Query => ServerDiagnostics.Tags.Operation.Query,
        BatchStatementKind.Start => ServerDiagnostics.Tags.Operation.Begin,
        BatchStatementKind.Commit => ServerDiagnostics.Tags.Operation.Commit,
        BatchStatementKind.CommitIfOk => ServerDiagnostics.Tags.Operation.Commit,
        BatchStatementKind.Rollback => ServerDiagnostics.Tags.Operation.Rollback,
        BatchStatementKind.Prepare => ServerDiagnostics.Tags.Operation.Prepare,
        BatchStatementKind.Close => ServerDiagnostics.Tags.Operation.Close,
        _ => ServerDiagnostics.Tags.Operation.NonQuery,
    };

    /// <summary>Maps a domain error code to a bounded <c>outcome</c> tag (conflict classes vs other domain errors).</summary>
    private static string ClassifyOutcome(string code) => code switch
    {
        "CADB0502" or "CADB0504" or "CADB0505" => ServerDiagnostics.Tags.Outcome.Conflict,
        _ => ServerDiagnostics.Tags.Outcome.DomainError,
    };

    private async Task RunBatchQueryAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        StreamPreparedStatements prepared,
        Principal? principal,
        CancellationToken ct)
    {
        QueryStageClock? stageClock = QueryStageProfile.Current;
        ResolvedStatement resolved;
        using (QueryStageProfile.Measure(QueryStage.Resolve))
            resolved = await ResolveBatchStatementAsync(request, prepared).ConfigureAwait(false);
        await EnforceEndpointAsync(
            request, SqlEndpointRule.QueryRefusal(resolved.RefusedCommand, resolved.RootType, SqlTransport.GrpcBatch), resolved.RootType).ConfigureAwait(false);
        string sql = resolved.Sql;
        BatchQuerySink sink = new(writer, requestId);

        // An INSERT, UPDATE or DELETE reaches the query kind only with a RETURNING list (without one
        // it is refused above). It writes, so its autocommit form takes a writable transaction and
        // sends its rows only after the commit. A SELECT … FOR UPDATE takes the same path: its row
        // locks need a transaction to own them.
        bool writesRows = StatementScope.BeginsWritableTransaction(resolved.RootType);
        HLCTimestamp commitToken = default;
        CacheMetadataHolder cacheMeta = new();
        Core.Routing.StatementRoutingCollector? routingCollector = null;
        DatabaseDescriptor? routingDb = null;

        // A server-level query needs no database context and no transaction.
        if (resolved.ServerLevel)
        {
            ExecuteSQLTicket ticket = new(
                txnState: null!, database: resolved.Database, sql: sql,
                parameters: resolved.Parameters, principal: principal,
                cancellationToken: ct, discardReturningRows: request.DiscardReturningRows);
            await StreamServerLevelQueryAsync(request, ticket, sink, ct).ConfigureAwait(false);
        }
        else if (request.TxnHandle is { TxnIdPt: > 0 } handle)
        {
            // Explicit transaction — the client owns the commit. Advice is still collected: it
            // describes the statement's table, and a client uses it to place the next transaction's
            // START on that table's leader; it never moves this one.
            if (stageClock is not null)
                stageClock.Path = QueryStageProfile.Paths.Txn;
            using RunningStatement statement = transactions.EnterStatement(handle.TxnIdPt, (uint)handle.TxnIdCounter);
            KvTransaction txnState = statement.Transaction;
            routingCollector = BeginRoutingCollection(request);
            ExecuteSQLTicket ticket = new(
                txnState: txnState, database: resolved.Database, sql: sql,
                parameters: resolved.Parameters, principal: principal,
                cancellationToken: ct, routing: routingCollector,
                discardReturningRows: request.DiscardReturningRows);
            try
            {
                routingDb = await StreamQueryAsync(ticket, sink, ct, writesRows: writesRows).ConfigureAwait(false);
            }
            catch
            {
                // A failed statement ends the transaction, as on the unary path. A write with RETURNING
                // can fail after some of its rows are staged (a RETURNING expression that fails on a
                // later row, for example); the client is told the statement failed, so a later COMMIT
                // must not store those rows. The client's ROLLBACK is then an idempotent no-op.
                await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                throw;
            }
        }
        else if (writesRows)
        {
            // Autocommit write with RETURNING: begin a writable transaction, buffer the rows, commit,
            // and only then hand the schema and rows to the sink. Not server-retried, like the read
            // below: a retryable conflict is reported as BatchError for the client to replay, and
            // nothing of this op is on the stream yet when it is.
            if (stageClock is not null)
                stageClock.Path = QueryStageProfile.Paths.Autocommit;
            (CamusIsolationLevel? reqLevel, CamusTransactionMode? reqMode, KeyValueTransactionLocking? reqLocking, EnginePriority? reqPriority) =
                ParseLevelMode(request);
            KvTransaction tx = await transactions.StartAsync(
                resolved.Database, reqLevel, reqMode, reqLocking, priority: reqPriority, cancellationToken: ct).ConfigureAwait(false);
            IReadOnlyList<DerivedColumnSchema> schema;
            List<QueryResultRow> rows = [];
            try
            {
                routingCollector = BeginRoutingCollection(request);
                QuerySchemaHolder schemaHolder = new();
                ExecuteSQLTicket ticket = new(
                    txnState: tx, database: resolved.Database, sql: sql,
                    parameters: resolved.Parameters, principal: principal,
                    cancellationToken: ct, routing: routingCollector,
                    discardReturningRows: request.DiscardReturningRows);
                (DatabaseDescriptor? db, IAsyncEnumerable<QueryResultRow> cursor) =
                    await executor.ExecuteSQLQuery(ticket, schemaOut: schemaHolder).ConfigureAwait(false);
                rows = await BufferedResultCollector.CollectAsync(cursor, options).ConfigureAwait(false);
                schema = schemaHolder.Schema;
                commitToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                routingDb = db;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }

            await sink.WriteSchemaAsync(schema, ct).ConfigureAwait(false);
            foreach (QueryResultRow row in rows)
                await sink.WriteRowAsync(row.Row, schema, ct).ConfigureAwait(false);
        }
        else
        {
            // Autocommit: begin a read-only snapshot, stream, commit. Not server-retried — a
            // retryable conflict propagates and is reported as BatchError for the client to replay.
            HLCTimestamp? causalToken = ToCausalToken(request.CausalTokenN, request.CausalTokenL, request.CausalTokenC);
            if (stageClock is not null)
                stageClock.Path = QueryStageProfile.Paths.Autocommit;
            // The read-only snapshot holds no Kahuna session and no lock, so only the read
            // observes the stream's token.
            KvTransaction tx;
            using (QueryStageProfile.Measure(QueryStage.Begin))
                tx = await transactions.BeginReadOnlyAsync(
                    resolved.Database, causalToken,
                    declaredReadOnly: ToTransactionMode(request.TransactionMode) == CamusTransactionMode.ReadOnly).ConfigureAwait(false);
            try
            {
                routingCollector = BeginRoutingCollection(request);
                ExecuteSQLTicket ticket = new(
                    txnState: tx, database: resolved.Database, sql: sql,
                    parameters: resolved.Parameters, principal: principal,
                    cancellationToken: ct, routing: routingCollector,
                    discardReturningRows: request.DiscardReturningRows);
                DatabaseDescriptor? db = await StreamQueryAsync(ticket, sink, ct, cacheMeta).ConfigureAwait(false);
                using (QueryStageProfile.Measure(QueryStage.Commit))
                    commitToken = await transactions.CommitOrReleaseAsync(db, tx, CancellationToken.None).ConfigureAwait(false);
                routingDb = db;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }

        // Success terminator (schema was already written first by the sink). Best-effort: a failed
        // terminal write must NOT become a BatchError — the read completed successfully.
        using QueryStageProfile.StageScope completeStage = QueryStageProfile.Measure(QueryStage.Complete);
        QueryComplete complete = new();
        if (!commitToken.IsNull())
        {
            complete.CausalTokenN = commitToken.N;
            complete.CausalTokenL = commitToken.L;
            complete.CausalTokenC = (long)(uint)commitToken.C;
        }
        // Only a cache-hinted statement produces a verdict; leaving it absent tells the client the
        // query never entered the cache path.
        if (cacheMeta.CacheName is not null)
            complete.CacheMetadata = BuildCacheMetadata(cacheMeta);
        // Routing advice rides the terminator, present only for a request that negotiated it.
        // Building it is best-effort — the read already completed successfully.
        RoutingAdvice? queryAdvice = BuildRoutingAdvice(routingDb, routingCollector);
        if (queryAdvice is not null)
            complete.Routing = queryAdvice;
        await sink.CompleteAsync(new BatchExecuteResponse
        {
            RequestId = requestId,
            QueryComplete = complete,
        }, ct).ConfigureAwait(false);
    }

    /// <summary>Logs an engine error and answers the op with it as a <c>BatchError</c>.</summary>
    private async Task WriteBatchFailureAsync(int requestId, CamusDBException ex, BatchResponseWriter writer, CancellationToken ct)
    {
        CommandFailureLog.LogFailure(logger, ex);
        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId = requestId,
            Error = new BatchError { Code = ex.Code, Message = ex.Message },
        }, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs one non-query op and writes its reply. Returns the retryable abort the statement recorded
    /// instead of throwing (see <see cref="RetryableAbortSink"/>), which the caller answers as the op's
    /// error, or null when a reply was written. Every other failure is still thrown.
    ///
    /// <para>A statement that fails, by a recorded abort or a thrown error, is never committed. An
    /// autocommit statement is rolled back here. An explicit transaction is rolled back too, as on the
    /// unary path: the statement may have staged some of its rows before it failed (an UPDATE that
    /// fails in a later chunk, a RETURNING expression that fails on a later row), and the client is
    /// told it failed, so a later COMMIT must not store them. The client's ROLLBACK is then a no-op.</para>
    /// </summary>
    private async Task<CamusDBException?> RunBatchNonQueryAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        StreamPreparedStatements prepared,
        Principal? principal,
        CancellationToken ct)
    {
        ResolvedStatement resolved = await ResolveBatchStatementAsync(request, prepared).ConfigureAwait(false);
        await EnforceEndpointAsync(
            request, SqlEndpointRule.NonQueryRefusal(resolved.RootType, SqlTransport.GrpcBatch), resolved.RootType).ConfigureAwait(false);
        (CamusIsolationLevel? reqLevel, CamusTransactionMode? reqMode, KeyValueTransactionLocking? reqLocking, EnginePriority? reqPriority) =
            ParseLevelMode(request);
        NonQueryReply reply;

        // A database-scoped mutation — CREATE/ALTER/DROP USER, GRANT/REVOKE, and the database
        // lifecycle statements — names its target in the SQL, writes only a shared server-level
        // keyspace, and returns no descriptor. It takes neither a transaction nor a commit, the
        // same rule the unary non-query path applies.
        //
        // One of these sent inside an explicit transaction takes the path of that transaction below. The
        // engine runs a GRANT on a function there, and refuses the others: they commit at once, so a later
        // ROLLBACK could not undo them. The refusal rolls the transaction back as any failed statement does.
        // A cancel, a kill or a flush runs beside the transaction, on this path, and the transaction stays
        // open even when that statement fails.
        if (StatementScope.IsDatabaseScopedMutation(resolved.RootType)
            && !(request.TxnHandle is { TxnIdPt: > 0 } && StatementScope.TakesOpenTransaction(resolved.RootType)))
        {
            ExecuteSQLTicket dbScopedTicket = new(
                txnState: null!, database: resolved.Database, sql: resolved.Sql,
                parameters: resolved.Parameters, principal: principal);

            ExecuteNonSQLResult dbScopedResult = await executor.ExecuteNonSQLQuery(dbScopedTicket).ConfigureAwait(false);

            // No commit ran, so there is no causal token to carry. Zero affected rows matches what
            // the unary path reports for the same statements. A REVOKE that removed less than it
            // named carries a warning.
            reply = new NonQueryReply { AffectedRows = 0, Warning = dbScopedResult.Warning ?? "" };
        }
        else if (request.TxnHandle is { TxnIdPt: > 0 } handle)
        {
            // Explicit transaction — client owns commit/rollback. Advice is collected all the same
            // (see the query path above): it informs where the client starts its next transaction.
            using RunningStatement statement = transactions.EnterStatement(handle.TxnIdPt, (uint)handle.TxnIdCounter);
            KvTransaction txnState = statement.Transaction;
            Core.Routing.StatementRoutingCollector? routingCollector = BeginRoutingCollection(request);
            RetryableAbortSink aborts = new();
            ExecuteSQLTicket ticket = new(
                txnState: txnState, database: resolved.Database, sql: resolved.Sql,
                parameters: resolved.Parameters, principal: principal,
                routing: routingCollector, retryableAborts: aborts,
                discardReturningRows: request.DiscardReturningRows);
            DatabaseDescriptor? resultDatabase;
            try
            {
                ExecuteNonSQLResult result = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);
                resultDatabase = result.Database;
                if (aborts.Abort is { } txnAbort)
                {
                    await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                    return txnAbort;
                }

                reply = new NonQueryReply { AffectedRows = result.ModifiedRows, Warning = result.Warning ?? "" };

                // An oversized RETURNING reply is refused here, after the statement staged its rows; the
                // catch below rolls the transaction back for it as for any other failure.
                AttachReturning(reply, result);
            }
            catch
            {
                // The statement's rows may be staged in the client's transaction, but the client is told
                // the statement failed. Rolling the transaction back makes its later COMMIT fail, so rows
                // the client believes were refused can never be committed.
                await transactions.RollbackIfNotCompletedAsync(txnState).ConfigureAwait(false);
                throw;
            }
            RoutingAdvice? advice = BuildRoutingAdvice(resultDatabase, routingCollector);
            if (advice is not null)
                reply.Routing = advice;
        }
        else
        {
            KvTransaction tx = await transactions.StartAsync(
                resolved.Database, reqLevel, reqMode, reqLocking, priority: reqPriority, cancellationToken: ct).ConfigureAwait(false);
            int rows;
            string? batchWarning;
            HLCTimestamp token;
            Core.Routing.StatementRoutingCollector? routingCollector = BeginRoutingCollection(request);
            DatabaseDescriptor? routingDb;
            RetryableAbortSink aborts = new();
            // The RETURNING part of the reply, built before the commit so an oversized result rolls
            // the statement back rather than failing after it committed.
            NonQueryReply returningReply = new();
            try
            {
                ExecuteSQLTicket ticket = new(
                    txnState: tx, database: resolved.Database, sql: resolved.Sql,
                    parameters: resolved.Parameters, principal: principal,
                    routing: routingCollector, retryableAborts: aborts,
                    discardReturningRows: request.DiscardReturningRows);
                ExecuteNonSQLResult r = await executor.ExecuteNonSQLQuery(ticket).ConfigureAwait(false);

                // The statement lost to a concurrent commit: roll back, never commit what it wrote.
                if (aborts.Abort is { } autocommitAbort)
                {
                    await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                    return autocommitAbort;
                }

                AttachReturning(returningReply, r);

                // Never the stream's token: a commit or rollback that a dropped stream cuts leaves its
                // locks to expire.
                token = await transactions.CommitOrReleaseAsync(r.Database, tx, CancellationToken.None).ConfigureAwait(false);
                rows = r.ModifiedRows;
                batchWarning = r.Warning;
                routingDb = r.Database;
            }
            catch
            {
                await transactions.RollbackIfNotCompletedAsync(tx, CancellationToken.None).ConfigureAwait(false);
                throw;
            }

            reply = returningReply;
            reply.AffectedRows = rows;
            reply.Warning = batchWarning ?? "";
            if (!token.IsNull())
                ApplyCausalToken(reply, token);
            // Best-effort routing advice on the terminator — the mutation already committed.
            RoutingAdvice? advice = BuildRoutingAdvice(routingDb, routingCollector);
            if (advice is not null)
                reply.Routing = advice;
        }

        // Best-effort terminal: the mutation already committed, so a failed write must not be
        // reported as a BatchError (that would invite a double-applying retry).
        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId = requestId,
            NonQuery = reply,
        }, ct).ConfigureAwait(false);

        return null;
    }

    /// <summary>
    /// Begins a transaction from a batched START op and returns its server-minted handle in-band. The
    /// handle is recorded in <see cref="BatchStreamState.StartedHandles"/> so a stream that ends
    /// without a matching COMMIT/ROLLBACK rolls it back on teardown.
    ///
    /// <para>A START that no item of its frame names carries no handle and is never chained: the
    /// client awaits this reply before sending the transaction's statements. A START that its
    /// frame-mates name (<paramref name="frameStart"/>) is the head of their chain instead, and
    /// publishes the handle to them here — and registers the alias the real handle maps to — before
    /// the reply leaves, so that an op arriving with the handle always finds the chain.</para>
    /// </summary>
    private async Task RunBatchStartAsync(
        int requestId,
        SqlRequest request,
        BatchStreamState state,
        FrameStart? frameStart,
        CancellationToken ct)
    {
        ConcurrentDictionary<(long Pt, uint Counter), bool> startedHandles = state.StartedHandles;
        BatchResponseWriter writer = state.Writer;
        (CamusIsolationLevel? level, CamusTransactionMode? mode, KeyValueTransactionLocking? locking, Kahuna.Shared.KeyValue.TransactionPriority? priority) =
            ParseLevelMode(request);

        // A START reuses SqlRequest, whose causal token is the client's last commit.
        KvTransaction tx = await transactions.StartAsync(
            request.Database, level, mode, locking, deferStart: true, priority: priority,
            sessionOwned: true, cancellationToken: ct,
            causalToken: ToCausalToken(request.CausalTokenN, request.CausalTokenL, request.CausalTokenC)).ConfigureAwait(false);

        TxnHandle handle = new()
        {
            TxnIdPt      = tx.ClientId.L,
            TxnIdCounter = (uint)tx.ClientId.C,
        };
        startedHandles[(handle.TxnIdPt, handle.TxnIdCounter)] = true;

        if (frameStart is not null)
        {
            state.HandleAliases[(handle.TxnIdPt, handle.TxnIdCounter)] = frameStart.AliasKey;
            frameStart.Handle = handle;
        }

        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId  = requestId,
            StartReply = handle,
        }, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits the transaction named by a batched COMMIT op's <c>txn_handle</c> and returns its causal
    /// token and its commit timestamp in-band. The handle is removed from <paramref name="startedHandles"/> only on success, so a
    /// failed commit (e.g. a conflict, or the finalize gate rejecting a duplicate) still leaves teardown
    /// free to roll back if the transaction is somehow still open. Chained after the handle's statements.
    /// </summary>
    private async Task RunBatchCommitAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        ConcurrentDictionary<(long Pt, uint Counter), bool> startedHandles,
        CancellationToken ct)
    {
        if (request.TxnHandle is not { TxnIdPt: > 0 } handle)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "COMMIT batch op requires a txn_handle");

        KvTransaction txnState = transactions.GetState(handle.TxnIdPt, (uint)handle.TxnIdCounter);

        // Never the stream's token: a commit that a dropped stream cuts has an unknown outcome, and nobody
        // is left to retry it.
        HLCTimestamp token = await transactions.CommitTrackedAsync(txnState, CancellationToken.None).ConfigureAwait(false);
        startedHandles.TryRemove((handle.TxnIdPt, handle.TxnIdCounter), out _);

        CommitReply reply = new();
        if (!token.IsNull())
            ApplyCausalToken(reply, token);
        ApplyCommitTimestamp(reply, txnState.CommitTimestamp);

        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId   = requestId,
            CommitReply = reply,
        }, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Commits the transaction named by a batched COMMIT_IF_OK op only when no earlier op of that
    /// transaction on this stream failed; otherwise it answers with the first failure instead and
    /// makes sure the transaction is rolled back. A frame gives its items no atomicity, so this is
    /// what lets a client put the commit in the same frame as the statements: the statements' own
    /// answers still arrive, and the commit's answer says whether the transaction stored them.
    ///
    /// <para>The failed statement already rolled the transaction back (every transactional
    /// statement does on failure), so the rollback here is the idempotent backstop, and the handle
    /// is dropped from teardown either way. The answer echoes the first failure's code and message
    /// rather than a code of its own, so a client that awaits only the commit sees the cause and
    /// applies its ordinary retry taxonomy to it (a conflict stays a conflict). Chained after the
    /// transaction's statements, which is what makes "earlier" well defined. Returns the failure it
    /// answered with, or null when it committed.</para>
    /// </summary>
    private async Task<BatchOpFailure?> RunBatchCommitIfOkAsync(
        int requestId,
        SqlRequest request,
        BatchStreamState state,
        (long Pt, uint Counter)? chainKey,
        CancellationToken ct)
    {
        if (request.TxnHandle is not { TxnIdPt: > 0 } handle)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "COMMIT_IF_OK batch op requires a txn_handle or a txn_start_ref");

        if (chainKey is not { } key || !state.ChainFailures.TryGetValue(key, out BatchOpFailure? earlier))
        {
            await RunBatchCommitAsync(requestId, request, state.Writer, state.StartedHandles, ct).ConfigureAwait(false);
            return null;
        }

        try
        {
            await transactions.RollbackByIdAsync(handle.TxnIdPt, (uint)handle.TxnIdCounter, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // The statement that failed rolled the transaction back already; a rollback that fails
            // here is answered by teardown or the reaper, and the client is told the real cause.
            logger.LogWarning("BatchExecute: COMMIT_IF_OK could not roll back {Pt}:{Counter}: {Message}",
                handle.TxnIdPt, handle.TxnIdCounter, ex.Message);
        }
        state.StartedHandles.TryRemove((handle.TxnIdPt, handle.TxnIdCounter), out _);

        await state.Writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId = requestId,
            Error = new BatchError { Code = earlier.Code, Message = earlier.Message },
        }, ct).ConfigureAwait(false);

        return earlier;
    }

    /// <summary>
    /// Rolls back the transaction named by a batched ROLLBACK op's <c>txn_handle</c>. Removes the handle
    /// from <paramref name="startedHandles"/> on success so teardown does not roll it back a second time.
    /// Chained after the handle's statements.
    /// </summary>
    private async Task RunBatchRollbackAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        ConcurrentDictionary<(long Pt, uint Counter), bool> startedHandles,
        CancellationToken ct)
    {
        if (request.TxnHandle is not { TxnIdPt: > 0 } handle)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ROLLBACK batch op requires a txn_handle");

        // Idempotent: a statement earlier in this chain may have failed and already rolled the
        // transaction back, which is precisely when a client sends ROLLBACK. The handle is dropped
        // either way so teardown does not try again. Not on the stream's token: a rollback that a
        // dropped stream cuts leaves its locks to expire.
        await transactions.RollbackByIdAsync(handle.TxnIdPt, (uint)handle.TxnIdCounter, CancellationToken.None).ConfigureAwait(false);
        startedHandles.TryRemove((handle.TxnIdPt, handle.TxnIdCounter), out _);

        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId     = requestId,
            RollbackReply = new RollbackReply(),
        }, ct).ConfigureAwait(false);
    }

    // ─── Transaction lifecycle ────────────────────────────────────────────────

    /// <summary>
    /// Begins an explicit transaction. The Kahuna session start is deferred so a following
    /// <c>SET TRANSACTION LOCKING</c> can still choose the locking mode.
    /// </summary>
    public override Task<TxnHandle> StartTransaction(StartTxnRequest request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            CamusIsolationLevel? level   = ToIsolationLevel(request.IsolationLevel);
            CamusTransactionMode? mode   = ToTransactionMode(request.TransactionMode);
            KeyValueTransactionLocking? locking = ToLocking(request.Locking);
            EnginePriority? priority = ToPriority(request.Priority);

            KvTransaction tx = await transactions.StartAsync(
                request.Database, level, mode, locking, deferStart: true, priority: priority,
                sessionOwned: true,
                causalToken: ToCausalToken(request.CausalTokenN, request.CausalTokenL, request.CausalTokenC)).ConfigureAwait(false);

            return new TxnHandle
            {
                TxnIdPt      = tx.ClientId.L,
                TxnIdCounter = (uint)tx.ClientId.C,
            };
        });

    /// <summary>
    /// Commits an explicit transaction identified by its <see cref="TxnHandle"/>.
    /// A duplicate commit on the same handle is rejected by the finalize gate in
    /// <see cref="HttpTransactionCoordinator"/> rather than being double-driven.
    /// The reply carries the causal token and the commit timestamp
    /// (see <see cref="KvTransaction.CommitTimestamp"/>).
    /// </summary>
    public override Task<CommitReply> CommitTransaction(TxnHandle request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            KvTransaction txnState = transactions.GetState(request.TxnIdPt, (uint)request.TxnIdCounter);
            HLCTimestamp token = await transactions.CommitTrackedAsync(txnState).ConfigureAwait(false);
            CommitReply reply = new();
            if (!token.IsNull())
                ApplyCausalToken(reply, token);
            ApplyCommitTimestamp(reply, txnState.CommitTimestamp);
            return reply;
        });

    /// <summary>
    /// Rolls back an explicit transaction identified by its <see cref="TxnHandle"/>. Idempotent: a
    /// handle that is no longer tracked — because a failed statement or the idle reaper already
    /// rolled it back — succeeds as a no-op, since the requested end state has been reached.
    /// </summary>
    public override Task<RollbackReply> RollbackTransaction(TxnHandle request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            await transactions.RollbackByIdAsync(request.TxnIdPt, (uint)request.TxnIdCounter).ConfigureAwait(false);
            return new RollbackReply();
        });

    /// <summary>Health-check ping.</summary>
    public override Task<PingReply> Ping(PingRequest request, ServerCallContext context)
        => Task.FromResult(new PingReply { Message = "pong" });

    /// <summary>
    /// The receiving node's disk, CPU and memory (see <see cref="NodeStatsCollector"/>). With
    /// authentication on, the caller must be a superuser or hold MONITOR on <c>*.*</c>; anyone else is
    /// refused with <see cref="CamusDBErrorCodes.InsufficientPrivilege"/>. Reads two bounded caches and
    /// the sampler's last tick, so it is safe to poll.
    /// </summary>
    public override Task<NodeStatsReply> GetNodeStats(NodeStatsRequest request, ServerCallContext context)
        => InvokeAsync(async () =>
        {
            Principal? principal = await ResolvePrincipalAsync(context).ConfigureAwait(false);
            NodeStatsCollector.EnsureAuthorized(principal, options.AuthenticationEnabled);

            if (nodeStats is null)
                throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported, "Node stats are not available on this server");

            return NodeStatsWire.ToReply(nodeStats.Collect());
        });

    // ─── RPC boundary: domain-error → RpcException mapping ─────────────────────

    /// <summary>
    /// Runs <paramref name="body"/> and translates a thrown <see cref="CamusDBException"/> (or any
    /// unexpected exception) into an <see cref="RpcException"/> via the domain-code → gRPC
    /// <c>StatusCode</c> + error-trailer mapping in <see cref="GrpcErrorMapper"/>, logging first.
    /// Cancellation and already-mapped <see cref="RpcException"/>s propagate unchanged.
    /// The execution core throws domain exceptions; mapping happens only here so the batch handler can
    /// map the same exceptions to its in-band error message instead.
    /// </summary>
    private async Task<T> InvokeAsync<T>(Func<Task<T>> body)
    {
        try
        {
            return await body().ConfigureAwait(false);
        }
        catch (RpcException ex) when (KahunaRetryPolicy.IsTransientTransportFailure(ex, CancellationToken.None))
        {
            // Same rule as the batch path: an unreachable Kahuna partition leader is the client's
            // retryable code, not a raw Unavailable that reads as this endpoint being down.
            CamusDBException mapped = KahunaRetryPolicy.ToMustRetry(ex, "statement");
            CommandFailureLog.LogFailure(logger, mapped);
            throw GrpcErrorMapper.ToRpcException(mapped);
        }
        catch (RpcException)
        {
            throw;
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (CamusDBException ex)
        {
            CommandFailureLog.LogFailure(logger, ex);
            throw GrpcErrorMapper.ToRpcException(ex);
        }
        catch (Exception ex)
        {
            logger.LogError("{Name}: {Message}", ex.GetType().Name, ex.Message);
            throw GrpcErrorMapper.ToRpcException(ex);
        }
    }

    /// <summary>Void-returning (server-streaming) counterpart of <see cref="InvokeAsync{T}"/>.</summary>
    private Task InvokeStreamingAsync(Func<Task> body)
        => InvokeAsync(async () => { await body().ConfigureAwait(false); return true; });

    // ─── Message builders ────────────────────────────────────────────────────

    /// <summary>
    /// Largest <c>NonQueryReply</c> that carries RETURNING rows. The reply holds every row at once,
    /// and a gRPC client receives at most 4 MiB in one message by default; the margin leaves room for
    /// the batch envelope and the reply's other fields.
    /// </summary>
    internal const int MaxReturningReplyBytes = 4 * 1024 * 1024 - 16 * 1024;

    /// <summary>
    /// Copies the RETURNING schema and rows of <paramref name="result"/> onto a no-rows reply, and
    /// refuses a reply a client could not receive (<see cref="CamusDBErrorCodes.ReturningResultTooLarge"/>).
    /// Leaves <c>returning_schema</c> unset when the statement had no RETURNING list or the request
    /// asked for the count only, so that reply is the same as before RETURNING existed.
    ///
    /// <para>An autocommit caller must call this <b>before</b> it commits: the size refusal must roll
    /// the statement back, never fail a write that already committed.</para>
    /// </summary>
    internal static void AttachReturning(NonQueryReply reply, ExecuteNonSQLResult result)
    {
        if (result.ReturningColumns is not { } columns || result.ReturningRows is not { } rows)
            return;

        reply.ReturningSchema = BuildResultSchema(columns);

        ResultRowBinder binder = new();
        foreach (QueryResultRow row in rows)
            reply.ReturningRows.Add(BuildResultRow(row.Row, columns, binder));

        int size = reply.CalculateSize();
        if (size > MaxReturningReplyBytes)
            throw new CamusDBException(
                CamusDBErrorCodes.ReturningResultTooLarge,
                $"The RETURNING rows of this statement need {size} bytes, more than the {MaxReturningReplyBytes} " +
                "bytes one reply can carry. Send the statement to ExecuteQuery, which streams the rows, or " +
                "set discard_returning_rows to receive the count only.");
    }

    /// <summary>
    /// Builds the ordered output-column <c>ResultSchema</c>. Shared by the unary query stream and the
    /// batch stream so both describe columns identically.
    /// </summary>
    internal static ResultSchema BuildResultSchema(IReadOnlyList<DerivedColumnSchema> schema)
    {
        ResultSchema rs = new();
        foreach (DerivedColumnSchema col in schema)
            rs.Columns.Add(new ColumnSchema
            {
                Name = col.Name,
                // An interval column reaches the client as a marked string column of ISO-8601 text.
                Type = (ProtoColType)(int)IntervalMath.ClientColumnType(col.Type),
                IntervalAsText = col.Type == CoreColumnType.Interval,
            });
        return rs;
    }

    /// <summary>
    /// Builds a positional <c>ResultRow</c> whose values align to <paramref name="schema"/>.
    /// Missing dictionary keys (null cells) map to a typed NULL value via <see cref="GrpcValueCodec"/>.
    ///
    /// <para>A layout-backed <see cref="QueryRow"/> takes the fast path: schema-name→ordinal binding is
    /// resolved once per <see cref="RowLayout"/> identity (carried across rows by
    /// <paramref name="binder"/>), and each projected cell of a slot- or view-backed row is serialized
    /// straight from its <c>ValueSlot</c> — no per-cell dictionary lookup and no <see cref="ColumnValue"/>
    /// materialization for a value that is read once and written to the wire.</para>
    /// </summary>
    internal static ResultRow BuildResultRow(
        IReadOnlyDictionary<string, ColumnValue> row,
        IReadOnlyList<DerivedColumnSchema> schema,
        ResultRowBinder? binder = null)
    {
        ResultRow rr = new();

        if (row is QueryRow queryRow)
        {
            binder ??= new ResultRowBinder();
            binder.Bind(queryRow.Layout, schema);

            for (int i = 0; i < schema.Count; i++)
            {
                int ord = binder.Ordinals![i];
                if (ord >= 0 && queryRow.TryGetSlot(ord, out CamusDB.Core.CommandsExecutor.Models.ValueSlot slot))
                    rr.Values.Add(GrpcValueCodec.ToProto(in slot));
                else
                    rr.Values.Add(GrpcValueCodec.ToProto(ord >= 0 ? queryRow.GetColumnValue(ord) : null));
            }
            return rr;
        }

        foreach (DerivedColumnSchema col in schema)
        {
            ColumnValue? cv = row.TryGetValue(col.RowKey, out ColumnValue? v) ? v : null;
            rr.Values.Add(GrpcValueCodec.ToProto(cv));
        }
        return rr;
    }

    /// <summary>
    /// Builds the <c>QueryStreamMessage</c> that wraps a <c>ResultSchema</c>.
    /// Written once as the first message in every unary query stream, even for an empty result.
    /// </summary>
    internal static QueryStreamMessage BuildSchema(IReadOnlyList<DerivedColumnSchema> schema)
        => new() { Schema = BuildResultSchema(schema) };

    /// <summary>
    /// Builds the wire cache verdict from the holder the query executor populated, using the same
    /// lowercase-kebab strings the REST envelope emits so both transports report identical values.
    /// Callers must only invoke this when <see cref="CacheMetadataHolder.CacheName"/> is set — an
    /// absent message is what tells a client the statement never entered the cache path, which is
    /// distinct from a hinted statement whose verdict was <c>bypass</c>.
    /// </summary>
    internal static CacheMetadata BuildCacheMetadata(CacheMetadataHolder meta)
    {
        CacheMetadata proto = new()
        {
            Status       = CacheMetadataHolder.ToStatusString(meta.Status),
            BypassReason = CacheMetadataHolder.ToBypassReasonString(meta.BypassReason) ?? "",
            Name         = meta.CacheName ?? "",
            EvictedBy    = CacheMetadataHolder.ToEvictedByString(meta.SeesEveryWrite) ?? "",
        };

        if (meta.CachedAtHlc is { } hlc)
            proto.CachedAtHlc = new HlcTimestamp { L = hlc.L, C = hlc.C };

        if (meta.AgeMs is { } age)
            proto.AgeMs = age;

        return proto;
    }

    /// <summary>Wraps a positional <c>ResultRow</c> in a unary <c>QueryStreamMessage</c>.</summary>
    internal static QueryStreamMessage BuildRow(
        IReadOnlyDictionary<string, ColumnValue> row,
        IReadOnlyList<DerivedColumnSchema> schema,
        ResultRowBinder? binder = null)
        => new() { Row = BuildResultRow(row, schema, binder) };

    // ─── Causal token helpers ────────────────────────────────────────────────

    // transactions.CommitAsync returns the Kommander HLCTimestamp (N, L, C); all three components are
    // carried so the token is a faithful, non-lossy copy (N is part of HLC equality / ordering).

    private static void ApplyCausalToken(NonQueryReply reply, HLCTimestamp token)
    {
        reply.CausalTokenN = token.N;
        reply.CausalTokenL = token.L;
        reply.CausalTokenC = (long)(uint)token.C;
    }

    private static void ApplyCausalToken(DdlReply reply, HLCTimestamp token)
    {
        reply.CausalTokenN = token.N;
        reply.CausalTokenL = token.L;
        reply.CausalTokenC = (long)(uint)token.C;
    }

    private static void ApplyCausalToken(CommitReply reply, HLCTimestamp token)
    {
        reply.CausalTokenN = token.N;
        reply.CausalTokenL = token.L;
        reply.CausalTokenC = (long)(uint)token.C;
    }

    /// <summary>
    /// Copies the Kahuna commit timestamp of the transaction into the reply. A zero value leaves the
    /// three fields at zero, which tells the client that the transaction wrote nothing.
    /// </summary>
    private static void ApplyCommitTimestamp(CommitReply reply, HLCTimestamp commitTimestamp)
    {
        if (commitTimestamp.IsNull())
            return;

        reply.CommitTimestampN = commitTimestamp.N;
        reply.CommitTimestampL = commitTimestamp.L;
        reply.CommitTimestampC = (long)(uint)commitTimestamp.C;
    }

    // ─── Request helpers ─────────────────────────────────────────────────────

    private static (CamusIsolationLevel?, CamusTransactionMode?, KeyValueTransactionLocking?, EnginePriority?) ParseLevelMode(
        SqlRequest request)
    {
        CamusIsolationLevel? level  = ToIsolationLevel(request.IsolationLevel);
        CamusTransactionMode? mode  = ToTransactionMode(request.TransactionMode);
        KeyValueTransactionLocking? locking = ToLocking(request.Locking);
        EnginePriority? priority = ToPriority(request.Priority);
        return (level, mode, locking, priority);
    }

    private static CamusIsolationLevel? ToIsolationLevel(IsolationLevel level) => level switch
    {
        IsolationLevel.ReadCommitted  => CamusIsolationLevel.ReadCommitted,
        IsolationLevel.Serializable   => CamusIsolationLevel.Serializable,
        _                             => null,
    };

    private static CamusTransactionMode? ToTransactionMode(TransactionMode mode) => mode switch
    {
        TransactionMode.ReadWrite => CamusTransactionMode.ReadWrite,
        TransactionMode.ReadOnly  => CamusTransactionMode.ReadOnly,
        _                         => null,
    };

    private static KeyValueTransactionLocking? ToLocking(LockingMode locking) => locking switch
    {
        LockingMode.Pessimistic => KeyValueTransactionLocking.Pessimistic,
        LockingMode.Optimistic  => KeyValueTransactionLocking.Optimistic,
        _                       => null,
    };

    /// <summary>
    /// Maps the wire priority to the engine enum. Unspecified — which is what a client built before
    /// the field existed necessarily sends — maps to <c>null</c> so the server default applies. It
    /// must never map to <c>Background</c>, or upgrading the server would silently demote every
    /// pre-upgrade client's transactions to the bottom of the admission queue.
    /// </summary>
    private static EnginePriority? ToPriority(ProtoPriority priority) => priority switch
    {
        ProtoPriority.Background => EnginePriority.Background,
        ProtoPriority.Low => EnginePriority.Low,
        ProtoPriority.Normal => EnginePriority.Normal,
        ProtoPriority.High => EnginePriority.High,
        ProtoPriority.Critical => EnginePriority.Critical,
        _                              => null,
    };

    private static HLCTimestamp? ToCausalToken(int n, long l, long c)
    {
        if (n == 0 && l == 0 && c == 0)
            return null;
        return new HLCTimestamp(n, l, (uint)c);
    }

    private static Dictionary<string, ColumnValue>? ToColumnValueMap(
        Google.Protobuf.Collections.MapField<string, Value> protoMap)
    {
        if (protoMap.Count == 0)
            return null;

        Dictionary<string, ColumnValue> result = new(protoMap.Count);
        foreach (KeyValuePair<string, Value> kv in protoMap)
            result[kv.Key] = GrpcValueCodec.FromProto(kv.Value);
        return result;
    }

    // ─── Prepared statements ──────────────────────────────────────────────────

    /// <summary>
    /// What a batched op executes, after either reading it off the request (inline) or recovering it
    /// from a prepared statement. Carrying <see cref="RootType"/> is the point of the indirection:
    /// the routing decisions below need the statement's root node, and an inline request can only
    /// answer that by parsing the SQL again on every single request.
    /// </summary>
    private readonly record struct ResolvedStatement(
        string Database,
        string Sql,
        Dictionary<string, ColumnValue>? Parameters,
        NodeType RootType,
        bool ServerLevel,
        string? RefusedCommand);

    /// <summary>Cached delegate so binding a prepared execution allocates no closure per op.</summary>
    private static readonly Func<Value, ColumnValue> FromProtoValue = GrpcValueCodec.FromProto;

    /// <summary>
    /// Resolves one batched op to the (database, sql, parameters, root node) it executes.
    ///
    /// <para>An inline request behaves exactly as before, parse included. A prepared request instead
    /// reuses the string instances captured at PREPARE time and the root node recorded then, so it
    /// performs <b>no parse at all</b> at this layer — which is most of the point of the feature.
    /// Past this method the two are indistinguishable, and everything downstream (tickets, txn
    /// handling, cache hints, retry taxonomy) is untouched.</para>
    /// </summary>
    private ResolvedStatement ResolveStatement(SqlRequest request, StreamPreparedStatements prepared)
    {
        if (request.StatementId == 0)
        {
            if (request.PositionalParameters.Count > 0)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "'positional_parameters' requires a 'statement_id'; an inline request binds by name");

            string sql = request.Sql ?? "";
            NodeAst ast = executor.ParseSql(sql);
            return new ResolvedStatement(
                request.Database, sql, ToColumnValueMap(request.Parameters), ast.nodeType, StatementScope.IsServerLevelQuery(ast),
                SqlEndpointRule.RefusedCommand(ast));
        }

        PreparedStatementBinder.ValidateNoInlineFields(
            hasSql: !string.IsNullOrEmpty(request.Sql),
            hasDatabase: !string.IsNullOrEmpty(request.Database),
            hasParameters: request.Parameters.Count > 0);

        PreparedStatement statement = prepared.Resolve(request.StatementId);

        return new ResolvedStatement(
            statement.Database,
            statement.Sql,
            PreparedStatementBinder.Bind(statement, request.PositionalParameters, FromProtoValue),
            statement.RootNodeType,
            statement.ServerLevel,
            statement.RefusedCommand);
    }

    /// <summary>
    /// <see cref="ResolveStatement"/> for an op that may name an explicit transaction. A statement that
    /// cannot be resolved never runs on the transaction, so its failure ends the transaction here.
    /// </summary>
    private async ValueTask<ResolvedStatement> ResolveBatchStatementAsync(SqlRequest request, StreamPreparedStatements prepared)
    {
        try
        {
            return ResolveStatement(request, prepared);
        }
        catch (Exception e)
        {
            await EndTransactionOfAsync(request, e).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Throws <paramref name="refusal"/> when the entry point does not run the statement; see
    /// <see cref="SqlEndpointRule"/>. Call it before a database is opened or a transaction begins.
    /// </summary>
    private ValueTask EnforceEndpointAsync(SqlRequest request, CamusDBException? refusal, NodeType rootType) =>
        SqlEndpointRule.EnforceAsync(
            refusal, rootType, transactions, request.TxnHandle?.TxnIdPt ?? 0, request.TxnHandle?.TxnIdCounter ?? 0);

    /// <summary>
    /// Parses the SQL of a unary request, and refuses the prepared-statement fields that only the batch
    /// stream accepts. A failure ends the explicit transaction the request names, because the statement
    /// never runs on it. Call it after the caller is authenticated.
    /// </summary>
    private async ValueTask<NodeAst> ParseUnaryAsync(SqlRequest request, string rpc)
    {
        try
        {
            RejectStatementId(request, rpc);
            return executor.ParseSql(request.Sql ?? "");
        }
        catch (Exception e)
        {
            await EndTransactionOfAsync(request, e).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Registers a statement on this stream and replies with its id and the parameter names in
    /// binding order. Parsing happens here, once, so a statement that cannot be parsed fails at
    /// registration rather than surprising whichever execution happens to be first.
    /// </summary>
    private async Task RunBatchPrepareAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        StreamPreparedStatements prepared,
        CancellationToken ct)
    {
        if (request.StatementId != 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput, "PREPARE must not carry a 'statement_id'");

        PreparedStatement statement = PreparedStatementBinder.Create(request.Database, request.Sql ?? "", options.MaxStatementBytes);
        int id = prepared.Add(statement);

        PrepareReply reply = new() { StatementId = id };
        reply.ParameterNames.AddRange(statement.ParameterNames);

        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId    = requestId,
            PrepareReply = reply,
        }, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Releases a prepared statement. Idempotent — closing an id that is unknown or already closed
    /// reports success, because the caller's requested end state holds either way and a client
    /// cleaning up after a fault should not have to tell the two apart.
    /// </summary>
    private async Task RunBatchCloseAsync(
        int requestId,
        SqlRequest request,
        BatchResponseWriter writer,
        StreamPreparedStatements prepared,
        CancellationToken ct)
    {
        prepared.Remove(request.StatementId);

        await writer.TryWriteAsync(new BatchExecuteResponse
        {
            RequestId  = requestId,
            CloseReply = new CloseReply(),
        }, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Rejects a prepared-statement id on a unary RPC. A handle is scoped to the duplex stream that
    /// minted it, and a unary call has no such stream, so accepting the field would mean inventing a
    /// second, server-global lifetime that nothing frees.
    /// </summary>
    private static void RejectStatementId(SqlRequest request, string rpc)
    {
        if (request.StatementId != 0 || request.PositionalParameters.Count > 0)
            throw PreparedStatementBinder.NotSupportedHere($"the unary {rpc} RPC — use BatchExecute");
    }
}

/// <summary>
/// Sink for schema-first positional query output, decoupled from the concrete gRPC message shape so
/// one execution core (<see cref="CamusSqlService"/>) drives both the unary <c>ExecuteQuery</c>
/// stream and the upcoming multiplexed batch stream. <see cref="HasWritten"/> reports whether any
/// message has gone on the wire, so an autocommit caller can decide whether a retryable conflict may
/// still be replayed (only before the first write).
/// </summary>
internal interface IQueryRowSink
{
    /// <summary>True once any schema or row message has been handed to the transport.</summary>
    bool HasWritten { get; }

    ValueTask WriteSchemaAsync(IReadOnlyList<DerivedColumnSchema> schema, CancellationToken ct);

    ValueTask WriteRowAsync(
        IReadOnlyDictionary<string, ColumnValue> row,
        IReadOnlyList<DerivedColumnSchema> schema,
        CancellationToken ct);
}

/// <summary>
/// Carries the schema-name→ordinal binding for <see cref="CamusSqlService.BuildResultRow"/> across
/// the rows of one result stream, so the mapping is resolved once per <see cref="RowLayout"/>
/// identity instead of per cell. One binder belongs to exactly one sequentially-written stream —
/// it is deliberately not thread-safe (each sink/stream loop owns its own instance).
/// </summary>
internal sealed class ResultRowBinder
{
    private RowLayout? layout;

    internal int[]? Ordinals { get; private set; }

    /// <summary>Rebinds only when the layout identity or schema width changes (usually never).</summary>
    internal void Bind(RowLayout rowLayout, IReadOnlyList<DerivedColumnSchema> schema)
    {
        if (ReferenceEquals(layout, rowLayout) && Ordinals is { } bound && bound.Length == schema.Count)
            return;

        layout = rowLayout;
        if (Ordinals is null || Ordinals.Length != schema.Count)
            Ordinals = new int[schema.Count];
        for (int i = 0; i < schema.Count; i++)
            Ordinals[i] = rowLayout.IndexOf(schema[i].RowKey);
    }
}

/// <summary>
/// <see cref="IQueryRowSink"/> that writes <c>QueryStreamMessage</c>s onto a unary server stream.
/// Marks <see cref="HasWritten"/> before each write: once a write has been attempted the stream may
/// already carry bytes, so a replay must not re-emit.
/// </summary>
internal sealed class QueryStreamSink : IQueryRowSink
{
    private readonly IServerStreamWriter<QueryStreamMessage> stream;
    private readonly ResultRowBinder binder = new();

    public bool HasWritten { get; private set; }

    public QueryStreamSink(IServerStreamWriter<QueryStreamMessage> stream) => this.stream = stream;

    public async ValueTask WriteSchemaAsync(IReadOnlyList<DerivedColumnSchema> schema, CancellationToken ct)
    {
        HasWritten = true;
        await stream.WriteAsync(CamusSqlService.BuildSchema(schema), ct).ConfigureAwait(false);
    }

    public async ValueTask WriteRowAsync(
        IReadOnlyDictionary<string, ColumnValue> row,
        IReadOnlyList<DerivedColumnSchema> schema,
        CancellationToken ct)
    {
        HasWritten = true;
        await stream.WriteAsync(CamusSqlService.BuildRow(row, schema, binder), ct).ConfigureAwait(false);
    }
}

/// <summary>
/// <see cref="IQueryRowSink"/> that writes a query's schema/rows as <c>BatchExecuteResponse</c>
/// messages tagged with the op's <c>request_id</c>, handed to the stream's one
/// <see cref="BatchResponseWriter"/> (many ops share one duplex stream and gRPC forbids concurrent
/// writes). A write awaits space in the writer's bounded queue, which is what makes a slow client
/// stall the cursor, and it propagates a dead stream as a cancellation so the query aborts and rolls
/// back.
///
/// <para><b>Messages are handed over in groups, not one by one.</b> The writer packs only what waits
/// when it wakes, and it wakes on the first message; handed over singly, the <c>schema</c>, the row
/// and the terminator of a point read mostly travel in three stream messages. So the sink holds the
/// <c>schema</c> and the first row until the <i>next event of its own op</i> — the second row, the
/// terminator (<see cref="CompleteAsync"/>), or a failure — and then hands a
/// <see cref="BatchResponseGroup"/> over. Later rows go in groups whose size doubles from two rows
/// up to <see cref="MaxGroupRows"/> or <see cref="MaxGroupBytes"/>, so a row waits at most for as
/// many rows as were already delivered, and the terminator always joins the last group: a small
/// result is one queue entry, and with frames one stream message. A cell too large for a group
/// travels alone, so a group never takes the writer's large-message slot.</para>
///
/// <para>The cost is one cursor step of latency on the first row, which the present clients cannot
/// observe: they buffer a whole result before they return it. A query that fails after it produced
/// rows drops the rows it still holds and answers only its <c>BatchError</c>; a client discards the
/// rows of a failed query in any case.</para>
/// </summary>
internal sealed class BatchQuerySink : IQueryRowSink
{
    /// <summary>Most rows in one group after the size stopped doubling.</summary>
    internal const int MaxGroupRows = 64;

    /// <summary>A group is handed over once its messages reach this many bytes.</summary>
    internal const int MaxGroupBytes = 32 * 1024;

    private readonly BatchResponseWriter writer;
    private readonly int requestId;
    private readonly ResultRowBinder binder = new();

    private BatchResponseGroup group = new();
    private int rowsInGroup;
    private int flushAtRows = 2;

    public bool HasWritten { get; private set; }

    public BatchQuerySink(BatchResponseWriter writer, int requestId)
    {
        this.writer    = writer;
        this.requestId = requestId;
    }

    public ValueTask WriteSchemaAsync(IReadOnlyList<DerivedColumnSchema> schema, CancellationToken ct)
    {
        HasWritten = true;
        group.Add(new BatchExecuteResponse
        {
            RequestId = requestId,
            Schema    = CamusSqlService.BuildResultSchema(schema),
        });
        return ValueTask.CompletedTask;
    }

    public async ValueTask WriteRowAsync(
        IReadOnlyDictionary<string, ColumnValue> row,
        IReadOnlyList<DerivedColumnSchema> schema,
        CancellationToken ct)
    {
        HasWritten = true;
        BatchExecuteResponse message = new()
        {
            RequestId = requestId,
            // One binder per sink is safe: a sink belongs to one op, and an op's rows are written
            // sequentially (the response writer orders the stream, not this sink's state).
            Row       = CamusSqlService.BuildResultRow(row, schema, binder),
        };

        int cost = BatchFrames.ItemCost(message.CalculateSize());
        if (cost >= BatchResponseWriter.LargeMessageBytes)
        {
            // A large cell travels alone, behind what the sink holds, so the writer's large-message
            // bound sees it as the single large message it is.
            await FlushAsync(ct).ConfigureAwait(false);
            await writer.WriteAsync(message, ct).ConfigureAwait(false);
            return;
        }

        group.Add(message);
        rowsInGroup++;

        if (rowsInGroup >= flushAtRows || group.Bytes >= MaxGroupBytes)
        {
            await FlushAsync(ct).ConfigureAwait(false);
            flushAtRows = Math.Min(flushAtRows * 2, MaxGroupRows);
        }
    }

    /// <summary>
    /// Hands the terminator over together with whatever the sink still holds, best-effort: the read
    /// completed, so a delivery failure must not become a <c>BatchError</c>.
    /// </summary>
    public async ValueTask CompleteAsync(BatchExecuteResponse terminator, CancellationToken ct)
    {
        group.Add(terminator);
        try
        {
            await FlushAsync(ct).ConfigureAwait(false);
        }
        catch
        {
            // Stream gone or cancelled — best effort.
        }
    }

    private ValueTask FlushAsync(CancellationToken ct)
    {
        if (group.Count == 0)
            return ValueTask.CompletedTask;

        BatchResponseGroup handed = group;
        group = new BatchResponseGroup();
        rowsInGroup = 0;
        return writer.WriteGroupAsync(handed, ct);
    }
}
