
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using Kahuna;
using CamusDB.Core.Cache;
using CamusDB.Core.Config;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The read path: every statement that returns rows. That is <c>SELECT</c> in all its forms — plain,
/// FROM-less, through a view, joined, time-travelled — plus the <c>SHOW</c> family, plus the
/// distributed query fragments a peer coordinator asks this node to execute.
///
/// <para><b>The dispatch is ordered, and the order is the design.</b> Statements that need no
/// database context (<c>SHOW DATABASES</c>, engine stats, variables, cluster settings, orphans,
/// branches, grants) are answered before anything is opened, so introspection never forces a
/// database resident. Only then is the database opened, views expanded, and the statement bound.</para>
///
/// <para><b>View expansion happens between opening and binding, and cannot move.</b> Resolving a name
/// to a view needs the schema, so it must follow the open; binding resolves relation names against
/// the table map, where a view does not appear, so it must precede the bind. Expansion is also the
/// only moment a read knows a view was named at all, which is why the view's own authorization check
/// hangs off it.</para>
///
/// <para><b>A source that pins a snapshot owns a lease for as long as its cursor lives.</b> Time
/// travel and materialized-view reads hold a Kahuna snapshot floor so the history they read cannot be
/// reclaimed mid-scan; the lease is tied to the returned <see cref="SelectRowSource"/>, so disposing
/// the source is what releases it. A caller that drains a cursor after disposing its source is
/// reading history nothing is holding open any more.</para>
/// </summary>
internal sealed class SelectStatementExecutor
{
    internal readonly ExecutorContext context;

    /// <summary>Configuration for this engine; injected, never ambient. See <see cref="ApplyOptions"/>.</summary>
    internal CamusDBOptions options;

    internal readonly CatalogsManager catalogs;

    internal readonly QueryExecutor queryExecutor;

    internal readonly SchemaQuerier schemaQuerier;

    internal readonly QueryBinder queryBinder;

    internal readonly SubqueryRewriter subqueryRewriter;

    internal readonly ExistsSubqueryPreparer existsSubqueryPreparer;

    /// <summary>
    /// The bind stages a SELECT runs before planning. Shared with the subquery executors so a nested
    /// SELECT binds exactly as a top-level one does; see <see cref="SelectBindPipeline"/>.
    /// </summary>
    internal readonly SelectBindPipeline bindPipeline;

    internal readonly ExplainExecutor explainExecutor;

    internal readonly TableAnalyzer tableAnalyzer;

    internal readonly SemiJoinAnalyzer semiJoinAnalyzer;

    internal readonly SelectQueryCreator selectQueryCreator;

    internal readonly SqlExecutor sqlExecutor;

    internal readonly SqlParserCache sqlParserCache;

    internal readonly Auth.StatementAuthorizer statementAuthorizer;

    internal readonly Auth.UserAdminService userAdmin;

    internal readonly Maintenance.BackgroundSchedulerHost? backgroundSchedulers;

    internal readonly ClusterSettingsService? clusterSettings;

    internal readonly EngineMetricsCollector? engineMetrics;

    /// <summary>
    /// Times statements into the slow query log and statement statistics. Never null, because the
    /// engine always builds it; its <see cref="StatementRecorder.Log"/> and
    /// <see cref="StatementRecorder.Stats"/> are null until each feature is first enabled.
    /// </summary>
    internal readonly StatementRecorder statementRecorder;

    /// <summary>The node's per-index counters, read by <c>SHOW INDEX USAGE</c>; never null.</summary>
    internal readonly IndexUsageRegistry indexUsage;

    /// <summary>The running-statement list; never null, because the engine always builds it.</summary>
    internal readonly QueryActivityRegistry queryActivity;

    /// <summary>Answers SHOW [CLUSTER] QUERIES and SHOW [CLUSTER] CONNECTIONS.</summary>
    internal readonly QueryActivityService queryActivityService;

    /// <summary>
    /// Reserves the sequence values a FROM-less SELECT will draw, and applies its <c>setval</c>
    /// calls, before the projections are evaluated.
    /// </summary>
    internal readonly Functions.SequenceStatementBinder sequenceBinder;

    /// <summary>
    /// How many times a statement re-attempts a table open that failed the schema catch-up fence.
    /// The fence fires before any write or schema pin, so the in-flight transaction is unmodified
    /// and safe to reuse on each attempt.
    /// </summary>
    internal const int MaxFenceRetries = 3;

    internal SelectStatementExecutor(
        ExecutorContext context,
        CamusDBOptions options,
        CatalogsManager catalogs,
        QueryExecutor queryExecutor,
        SchemaQuerier schemaQuerier,
        QueryBinder queryBinder,
        SubqueryRewriter subqueryRewriter,
        ExistsSubqueryPreparer existsSubqueryPreparer,
        SelectBindPipeline bindPipeline,
        ExplainExecutor explainExecutor,
        TableAnalyzer tableAnalyzer,
        SemiJoinAnalyzer semiJoinAnalyzer,
        SelectQueryCreator selectQueryCreator,
        SqlExecutor sqlExecutor,
        SqlParserCache sqlParserCache,
        Auth.StatementAuthorizer statementAuthorizer,
        Auth.UserAdminService userAdmin,
        Maintenance.BackgroundSchedulerHost? backgroundSchedulers,
        ClusterSettingsService? clusterSettings,
        EngineMetricsCollector? engineMetrics,
        Functions.SequenceStatementBinder sequenceBinder,
        StatementRecorder statementRecorder,
        IndexUsageRegistry indexUsage,
        QueryActivityService queryActivityService
    )
    {
        this.context = context;
        this.options = options;
        this.catalogs = catalogs;
        this.queryExecutor = queryExecutor;
        this.schemaQuerier = schemaQuerier;
        this.queryBinder = queryBinder;
        this.subqueryRewriter = subqueryRewriter;
        this.existsSubqueryPreparer = existsSubqueryPreparer;
        this.bindPipeline = bindPipeline;
        this.explainExecutor = explainExecutor;
        this.tableAnalyzer = tableAnalyzer;
        this.semiJoinAnalyzer = semiJoinAnalyzer;
        this.selectQueryCreator = selectQueryCreator;
        this.sqlExecutor = sqlExecutor;
        this.sqlParserCache = sqlParserCache;
        this.statementAuthorizer = statementAuthorizer;
        this.userAdmin = userAdmin;
        this.backgroundSchedulers = backgroundSchedulers;
        this.clusterSettings = clusterSettings;
        this.engineMetrics = engineMetrics;
        this.sequenceBinder = sequenceBinder;
        this.statementRecorder = statementRecorder;
        this.indexUsage = indexUsage;
        this.queryActivityService = queryActivityService;
        queryActivity = queryActivityService.Registry;
        qualifiedStarExpander = new QualifiedStarExpander(queryBinder, ExpandViews);
    }

    /// <summary>Writes out each <c>t.*</c> of a statement; see <see cref="ExpandQualifiedStarsAsync"/>.</summary>
    private readonly QualifiedStarExpander qualifiedStarExpander;

    /// <summary>
    /// Returns <paramref name="ast"/> with each <c>t.*</c> of a select list written out as the columns of
    /// <c>t</c> (<see cref="QualifiedStarExpander"/>), or <paramref name="ast"/> itself when it holds none.
    /// Call it after the views are expanded, where a statement entry point does that, and before any stage
    /// builds a <see cref="SelectQuery"/> from the tree.
    /// </summary>
    internal ValueTask<NodeAst> ExpandQualifiedStarsAsync(DatabaseDescriptor database, NodeAst ast) =>
        qualifiedStarExpander.ExpandAsync(database, ast);

    /// <summary>
    /// Runs an INSERT, UPDATE or DELETE with a RETURNING list through the no-rows dispatcher. Set once by
    /// <see cref="CommandExecutor"/> after it builds the dispatcher: the dispatcher depends on this
    /// class, so it cannot be a constructor argument here.
    /// </summary>
    internal Func<ExecuteSQLTicket, Task<Models.Results.ExecuteNonSQLResult>>? WriteReturningHandler { get; set; }

    /// <summary>
    /// Answers a write with a RETURNING list on the row-returning entry point: runs the statement,
    /// publishes the RETURNING schema, and returns the buffered rows as a cursor.
    /// </summary>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteWriteReturningAsync(
        ExecuteSQLTicket ticket, QuerySchemaHolder? schemaOut)
    {
        if (WriteReturningHandler is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "A write with RETURNING is not wired on this executor");

        Models.Results.ExecuteNonSQLResult result = await WriteReturningHandler(ticket).ConfigureAwait(false);

        // A retryable abort recorded instead of thrown: the statement did not complete, and the
        // transport that owns the sink reports it. No rows are exposed.
        if (ticket.RetryableAborts is { HasAbort: true } || result.ReturningColumns is null || result.ReturningRows is null)
        {
            if (schemaOut is not null)
                schemaOut.Schema = result.ReturningColumns ?? [];

            return (result.Database!, QueryResultStream.Empty());
        }

        if (schemaOut is not null)
            schemaOut.Schema = result.ReturningColumns;

        return (result.Database!, QueryResultStream.FromRows(result.ReturningRows));
    }

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Each statement pins the field once, so an
    /// in-flight statement keeps the snapshot it started with.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>
    /// Collects the engine-maintained (non-meter) counter rows <c>SHOW ENGINE STATS</c> merges
    /// with the meter snapshot: the TTL scheduler's totals, the <c>distributed.*</c> counters
    /// (only when distributed query execution is enabled, per the statement's all-or-nothing
    /// rule), and the count of hash joins that ran as a nested-loop join (see
    /// <see cref="JoinFallbackMetricsReporter.Build"/> for when that row is present).
    /// </summary>
    private IReadOnlyList<EngineMetricRow>? BuildEngineCounterRows()
    {
        IReadOnlyList<EngineMetricRow>? ttlRows = backgroundSchedulers?.TtlMetricRows();

        IReadOnlyList<EngineMetricRow>? distributedRows = options.DistributedQueryExecutionEnabled
            ? DistributedQueryMetricsReporter.Build(queryExecutor.DistributedMetrics)
            : null;

        // Statement statistics publish how full their table is, how many executions it refused and how
        // many shapes it evicted, so a reader of SHOW STATEMENT STATS can tell a complete view from a
        // truncated one. Absent while the feature has never been enabled, by the statement's
        // all-or-nothing rule.
        IReadOnlyList<EngineMetricRow>? statsRows = statementRecorder.Stats is { } stats
            ?
            [
                new EngineMetricRow("camusdb", "statement_stats.dropped", "", EngineMetricKind.Counter, stats.Dropped, stats.Dropped, null, null, null),
                new EngineMetricRow("camusdb", "statement_stats.evicted", "", EngineMetricKind.Counter, stats.Evicted, stats.Evicted, null, null, null),
                new EngineMetricRow("camusdb", "statement_stats.shapes", "", EngineMetricKind.Gauge, 1, null, null, null, stats.Count),
            ]
            : null;

        IReadOnlyList<EngineMetricRow>? joinRows = JoinFallbackMetricsReporter.Build(queryExecutor.JoinFallbacks, options.SpillEnabled);

        if (ttlRows is null && distributedRows is null && statsRows is null && joinRows is null)
            return null;

        return [.. ttlRows ?? [], .. distributedRows ?? [], .. statsRows ?? [], .. joinRows ?? []];
    }

    /// <summary>
    /// Executes a SQL statement that returns rows, under PostgreSQL's rule for an explicit transaction:
    /// a statement on an aborted transaction is refused before it runs, and a failure, while the
    /// statement plans or while its rows stream, aborts the transaction
    /// (<see cref="KvTransaction.MarkRollbackOnly(string)"/>). The write-with-RETURNING hand-off meets
    /// the same rule again in the DML dispatcher; the first reason is kept.
    ///
    /// <para>A statement of an explicit transaction that a host tracks (one with
    /// <see cref="KvTransaction.Activity"/>) runs under a token linked to
    /// <see cref="KvTransaction.KillToken"/>, so <c>KILL TRANSACTION</c> stops it at its next token
    /// check, and its cursor before its next row, with <see cref="CamusDBErrorCodes.TransactionKilled"/>.
    /// The link is made before the statement registers on the running-statement list, so a kill that
    /// comes at any point of the statement stops it, also with that list off. A write with a RETURNING
    /// list on this path gets the same token; it is refused at its next write in any case
    /// (<see cref="KvTransaction.ReserveMutations"/>). Other transactions pay nothing for this.</para>
    /// </summary>
    public async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQuery(ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut = null, QuerySchemaHolder? schemaOut = null)
    {
        // Null when the ticket carries no transaction.
        KvTransaction? tx = ticket.TxnState;
        tx?.ThrowIfRollbackOnly();

        CancellationToken request = ticket.CancellationToken;
        CancellationTokenSource? killWatch = null;

        if (tx?.Activity is not null)
        {
            killWatch = CancellationTokenSource.CreateLinkedTokenSource(request, tx.KillToken);
            ticket = ticket.WithCancellationToken(killWatch.Token);
        }

        try
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
                await ExecuteSQLQueryBounded(ticket, metaOut, schemaOut).ConfigureAwait(false);

            if (tx is null)
                return (database, cursor);

            cursor = tx.AbortOnFailure(cursor);
            return (database, killWatch is null ? cursor : tx.StopOnKill(cursor, killWatch, request));
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(tx, miss))
        {
            killWatch?.Dispose();
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(tx, miss);
        }
        catch (Exception ex)
        {
            tx?.MarkRollbackOnly(ex);
            killWatch?.Dispose();

            if (tx is not null && tx.IsKillCancellation(ex, request))
                throw tx.KilledError();

            throw;
        }
    }

    /// <summary>
    /// Runs the statement under its time limit, <see cref="CamusDBOptions.StatementTimeoutMs"/> (see
    /// <see cref="StatementDeadline"/>).
    ///
    /// <para>The ticket from here on carries a token linked to the transport's, and the deadline fires
    /// it once the parse shows a read (<see cref="StatementDeadline.ArmReadToken"/>, next to the
    /// running-statement list's own <c>AllowCancel</c>). This path also runs writes with a RETURNING
    /// list, and those never get the token: they check the deadline themselves. The deadline ends when
    /// the cursor ends, because the cursor is lazy and the read has not started when this method
    /// returns.</para>
    /// </summary>
    private Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryBounded(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut)
    {
        // Not an async method, so the statement without a limit pays no extra frame. The ambient value
        // Begin sets lands in the frame of the async caller, which ends with the statement's method.
        StatementDeadline? deadline = StatementDeadline.Begin(options.StatementTimeoutMs, out bool owned);

        // No limit, or the deadline of the statement this one runs inside, which that statement ends.
        return owned
            ? ExecuteSQLQueryUnderDeadline(deadline!, ticket, metaOut, schemaOut)
            : ExecuteSQLQueryTracked(ticket, metaOut, schemaOut);
    }

    /// <summary>The statement of <see cref="ExecuteSQLQueryBounded"/> that started its own deadline.</summary>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryUnderDeadline(
        StatementDeadline deadline, ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut)
    {
        try
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await ExecuteSQLQueryTracked(
                ticket.WithCancellationToken(deadline.LinkReadToken(ticket.CancellationToken)), metaOut, schemaOut)
                .ConfigureAwait(false);

            return (database, deadline.Wrap(cursor));
        }
        catch (OperationCanceledException) when (deadline.TimedOut)
        {
            // The deadline passed while the statement planned.
            deadline.End();
            throw deadline.Exceeded();
        }
        catch
        {
            deadline.End();
            throw;
        }
    }

    /// <summary>
    /// Runs the statement on the running-statement list and times it for the slow query log.
    ///
    /// <para><b>The returned cursor is lazy, and that is why the timing is where it is.</b> When
    /// this method returns, the statement has been parsed, authorized and planned, and no row has
    /// been read. The clock therefore stops inside the wrapped cursor, when the caller stops reading
    /// it — see <see cref="StatementRecording.Wrap"/>. A duration measured at return would report
    /// every query in the engine as fast.</para>
    ///
    /// <para>With the log off, <paramref name="ticket"/> is passed through untouched and nothing is
    /// allocated: no probe, no clock, no wrapper around the cursor.</para>
    /// </summary>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryTracked(ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut)
    {
        // A read observes its ticket's token for its whole run, so CANCEL QUERY can stop it: the
        // ticket from here on carries the entry's token, which is linked to the transport's. The
        // entry accepts a cancel only after the parse shows a read, because this path also runs
        // writes with a RETURNING list.
        QueryActivityEntry? activity = queryActivity.BeginRowReturning(ticket);

        if (activity is null)
            return await ExecuteSQLQueryTimed(ticket, metaOut, schemaOut, activity: null).ConfigureAwait(false);

        try
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) = await ExecuteSQLQueryTimed(
                ticket.WithCancellationToken(activity.CancellationToken), metaOut, schemaOut, activity).ConfigureAwait(false);

            // The entry ends when the cursor ends, never here: the cursor is lazy, and the read has
            // not started yet.
            return (database, activity.Wrap(cursor, activity.CancellationToken));
        }
        catch (OperationCanceledException) when (activity.CancelRequested)
        {
            // Cancelled while it planned: the client is still there and must learn why.
            activity.End();
            throw activity.Cancelled();
        }
        catch (Exception)
        {
            activity.End();
            throw;
        }
    }

    /// <param name="activity">
    /// The statement's entry in the running-statement list, or null when the list is off. The parse
    /// gives it the statement kind, and lets a cancel stop the statement when it is a read.
    /// </param>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryTimed(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut, QueryActivityEntry? activity)
    {
        StatementRecording? recording = statementRecorder.Begin(ticket.Sql, ticket.DatabaseName, ticket.Principal?.UserName);

        if (recording is null)
            return await ExecuteSQLQueryInternal(ticket, metaOut, schemaOut, recording: null, activity).ConfigureAwait(false);

        try
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
                await ExecuteSQLQueryInternal(ticket.WithProbe(recording.Probe), metaOut, schemaOut, recording, activity)
                    .ConfigureAwait(false);

            return (database, recording.Wrap(cursor, ticket.CancellationToken));
        }
        catch (Exception exception)
        {
            // A statement that fails before it produces a cursor never reaches the wrapper, so it is
            // recorded here instead. A slow failure — a lock wait that timed out, a schema catch-up
            // that never caught up — is exactly what an operator wants the log to show.
            recording.FinishFailed(exception);
            throw;
        }
    }

    /// <param name="recording">
    /// The statement's slow-query timing, or null when the log is off. Used only to name the
    /// statement's kind once the parse has identified it; the clock and the counters live on the
    /// recording and on the probe already attached to <paramref name="ticket"/>.
    /// </param>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSQLQueryInternal(
        ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut, StatementRecording? recording,
        QueryActivityEntry? activity)
    {
        context.Validator.Validate(ticket);

        // A row-returning request that asks for no rows is a client error, whatever the statement.
        // Refused before the parse so the answer does not depend on the statement text.
        if (ticket.DiscardReturningRows)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Discarding RETURNING rows is only supported for statements that return no rows");

        NodeAst ast;
        using (Diagnostics.QueryStageProfile.Measure(Diagnostics.QueryStage.Parse))
            ast = SQLParserProcessor.Parse(ticket.Sql, sqlParserCache);

        recording?.Describe(ast);
        activity?.Describe(ast.nodeType);

        // A statement with a CTE that it computes once keeps that CTE's rows until its cursor ends.
        ComputedOnceScope? computedOnce = ComputedOnceRows.Begin(ticket.TxnState, ast);
        if (computedOnce is null)
            return await ExecuteParsedQueryAsync(ast, ticket, metaOut, schemaOut, recording, activity, beforeStartAgain: null).ConfigureAwait(false);

        // A SELECT that starts again read the kept rows at the snapshot of the attempt it drops, so it
        // ends them and opens the entries again. The scope that is open when the cursor ends is the one
        // to end then.
        ComputedOnceScope current = computedOnce;

        async ValueTask OpenAgainAsync()
        {
            await current.DisposeAsync().ConfigureAwait(false);
            current = ComputedOnceRows.Begin(ticket.TxnState, ast)!;
        }

        async IAsyncEnumerable<QueryResultRow> EndCurrentWhenDone(
            IAsyncEnumerable<QueryResultRow> rows, [EnumeratorCancellation] CancellationToken ct = default)
        {
            try
            {
                await foreach (QueryResultRow row in rows.WithCancellation(ct).ConfigureAwait(false))
                    yield return row;
            }
            finally
            {
                await current.DisposeAsync().ConfigureAwait(false);
            }
        }

        try
        {
            (DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor) =
                await ExecuteParsedQueryAsync(ast, ticket, metaOut, schemaOut, recording, activity, OpenAgainAsync).ConfigureAwait(false);

            return (database, EndCurrentWhenDone(cursor));
        }
        catch
        {
            await current.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Runs a parsed row-returning statement; the rest of <see cref="ExecuteSQLQueryInternal"/>, after
    /// the parse.
    /// </summary>
    /// <param name="beforeStartAgain">
    /// Drops the state that the statement keeps for its whole run, for a SELECT that starts again
    /// (<see cref="ConsistentSelectCursor"/>); null when it keeps none.
    /// </param>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteParsedQueryAsync(
        NodeAst ast, ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut, StatementRecording? recording,
        QueryActivityEntry? activity, Func<ValueTask>? beforeStartAgain)
    {

        // An INSERT, UPDATE or DELETE with a RETURNING list is a write that returns rows. The no-rows
        // dispatcher owns every write statement, so it runs the statement and this path only exposes
        // its buffered rows as a cursor. The statement completes before the cursor exists, so draining
        // the cursor does no further work.
        if (StatementScope.IsWriteReturningRows(ast))
        {
            // A write: once its first row lands it runs to its commit or rollback, whatever the token
            // says, so the entry never accepts a cancel, and a cancel is refused rather than reported
            // as done.
            activity?.MarkExecuting();
            return await ExecuteWriteReturningAsync(ticket, schemaOut).ConfigureAwait(false);
        }

        // Every other statement on this path is a read, which observes its token for its whole run.
        activity?.AllowCancel();

        // For the same reason the statement's deadline may fire that token from now on.
        StatementDeadline.Current?.ArmReadToken();

        // Reading the log must not change it. Recording this statement would make every read evict
        // an entry, so a dashboard polling the log every few seconds would erase the history it
        // exists to display — and on a small ring it erases it completely.
        if (ast.nodeType == NodeType.ShowSlowQueries)
            recording?.Discard();

        using (Diagnostics.QueryStageProfile.Measure(Diagnostics.QueryStage.Authorize))
        {
            statementAuthorizer.SetAuthorizationScope(ticket, ast);
            ticket = StatementScopedValues.Attach(ticket, ast);
            await statementAuthorizer.EnforceAsync(ticket, ast).ConfigureAwait(false);
        }

        // SHOW DATABASES does not require a database context — resolve the registry and return.
        if (ast.nodeType == NodeType.ShowDatabases)
        {
            DatabaseRegistry reg = await context.Registry.ConfigureAwait(false);
            string? dbPattern = UnquoteLikePattern(ast.leftAst?.yytext);
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowDatabasesSchema;
            Principal? databasePrincipal = await statementAuthorizer.DatabaseVisibilityPrincipalAsync(ticket).ConfigureAwait(false);
            return (null!, schemaQuerier.ShowDatabases(reg.List(), dbPattern, databasePrincipal));
        }

        // SHOW ENGINE STATS reports this process's own embedded Kommander/Kahuna metrics. Node-local by
        // definition — it must not forward to the leader — and it opens no database and no transaction.
        if (ast.nodeType == NodeType.ShowEngineStats)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowEngineStatsSchema;

            return (null!, schemaQuerier.ShowEngineStats(
                engineMetrics,
                UnquoteLikePattern(ast.leftAst?.yytext),
                LocalNodeLabel(),
                BuildEngineCounterRows()));
        }

        // SHOW PARTITIONS reports this node's view of the Raft partitions. Node-local for the same
        // reason as the metrics above: it reads only the local Raft state and never asks a peer. It
        // opens no database and no transaction. An executor without a shared node has no Raft to read
        // and returns no rows.
        if (ast.nodeType == NodeType.ShowPartitions)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowPartitionsSchema;

            EmbeddedKahuna? sharedNode = context.SharedNode;
            List<ShowPartitionsRow> partitions = sharedNode is null
                ? []
                : await ShowPartitionsReader.ReadAsync(sharedNode).ConfigureAwait(false);

            return (null!, schemaQuerier.ShowPartitions(partitions, LocalNodeLabel()));
        }

        // SHOW CLUSTER MEMBERS reports the committed Raft roster. The roster is a consensus record that
        // every node holds in memory, so this node answers alone and asks no peer. It opens no database
        // and no transaction. An executor without a shared node has no roster and returns no rows.
        if (ast.nodeType == NodeType.ShowClusterMembers)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowClusterMembersSchema;

            return (null!, schemaQuerier.ShowClusterMembers(
                context.SharedNode is null ? [] : ShowClusterMembersReader.Read(context.SharedNode)));
        }

        // SHOW SLOW QUERIES reports the statements this process recorded as slow. Node-local for the
        // same reason as the metrics above — the log is this process's own memory — and it opens no
        // database and no transaction.
        if (ast.nodeType == NodeType.ShowSlowQueries)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowSlowQueriesSchema;

            return (null!, schemaQuerier.ShowSlowQueries(
                statementRecorder.Log, UnquoteLikePattern(ast.leftAst?.yytext), statementAuthorizer.ActivityViewerFor(ticket)));
        }

        // SHOW STATEMENT STATS reports this process's per-shape statement totals. Node-local for the
        // same reason as the slow query log. It never records itself: statement statistics record
        // only SELECT, INSERT, UPDATE and DELETE.
        if (ast.nodeType == NodeType.ShowStatementStats)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowStatementStatsSchema;

            return (null!, schemaQuerier.ShowStatementStats(
                statementRecorder.Stats, LocalNodeLabel(), UnquoteLikePattern(ast.leftAst?.yytext), statementAuthorizer.ActivityViewerFor(ticket)));
        }

        // SHOW [CLUSTER] QUERIES and SHOW [CLUSTER] CONNECTIONS report what this node, or every member,
        // serves now. They open no database and no transaction. The rows are filtered to the caller
        // where they are built — on each peer too — so another user's SQL text never enters the result.
        if (ast.nodeType is NodeType.ShowQueries or NodeType.ShowClusterQueries)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowQueriesSchema;

            List<QueryActivityRow> rows = await queryActivityService.ListQueriesAsync(
                ast.nodeType == NodeType.ShowClusterQueries,
                statementAuthorizer.ActivityViewerFor(ticket),
                ticket.CancellationToken).ConfigureAwait(false);

            return (null!, schemaQuerier.ShowQueries(rows, UnquoteLikePattern(ast.leftAst?.yytext)));
        }

        if (ast.nodeType is NodeType.ShowConnections or NodeType.ShowClusterConnections)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowConnectionsSchema;

            List<ConnectionActivityRow> rows = await queryActivityService.ListConnectionsAsync(
                ast.nodeType == NodeType.ShowClusterConnections,
                statementAuthorizer.ActivityViewerFor(ticket),
                ticket.CancellationToken).ConfigureAwait(false);

            return (null!, schemaQuerier.ShowConnections(rows));
        }

        // SHOW [CLUSTER] TRANSACTIONS reports the open explicit transactions, idle ones included, that
        // the host of this node, or of every member, tracks. Filtered to the caller where the rows are
        // built, as above.
        if (ast.nodeType is NodeType.ShowTransactions or NodeType.ShowClusterTransactions)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowTransactionsSchema;

            List<TransactionActivityRow> rows = await queryActivityService.ListTransactionsAsync(
                ast.nodeType == NodeType.ShowClusterTransactions,
                statementAuthorizer.ActivityViewerFor(ticket),
                ticket.CancellationToken).ConfigureAwait(false);

            return (null!, schemaQuerier.ShowTransactions(rows));
        }

        // SHOW EXTENSIONS reports the C# extensions this engine loaded when it was constructed, and, when
        // the statement names a database, which of them that database installed and which installed
        // ones this node cannot run. Node-local: each node deploys its own files, and comparing the rows
        // node by node is how an operator finds a node that runs a different build. A database that does
        // not exist leaves only the node view.
        if (ast.nodeType == NodeType.ShowExtensions)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowExtensionsSchema;

            DatabaseDescriptor? current = null;

            if (!string.IsNullOrEmpty(ticket.DatabaseName))
            {
                try
                {
                    current = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
                }
                catch (CamusDBException ex) when (ex.Code == CamusDBErrorCodes.DatabaseDoesntExist)
                {
                }
            }

            return (null!, schemaQuerier.ShowExtensions(
                context.Extensions,
                current?.Schema.Extensions,
                current is null ? null : context.ExtensionScopes.Resolve(current)));
        }

        // SHOW VARIABLES reports the configuration this engine was constructed with, and the kahuna.*
        // values its embedded node was built with. Node-local for the same reason as the metrics above,
        // and it opens no database and no transaction.
        if (ast.nodeType == NodeType.ShowVariables)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowVariablesSchema;

            return (null!, schemaQuerier.ShowVariables(
                options,
                context.IsClusterMode,
                context.SharedNode?.Options,
                UnquoteLikePattern(ast.leftAst?.yytext)));
        }

        // SHOW CLUSTER SETTINGS lists the overlay entries the cluster currently carries — what SET
        // CLUSTER SETTING has changed and RESET has not yet dropped. It opens no database and no
        // transaction; the per-key effect on this node is what SHOW VARIABLES reports.
        if (ast.nodeType == NodeType.ShowClusterSettings)
        {
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowClusterSettingsSchema;

            if (clusterSettings is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "Cluster settings are not available on this engine");

            return (null!, schemaQuerier.ShowClusterSettings(await clusterSettings.ListAsync().ConfigureAwait(false), UnquoteLikePattern(ast.leftAst?.yytext)));
        }

        // SHOW ORPHAN DATABASES lists recoverable dropped databases from the registry — no db context.
        if (ast.nodeType == NodeType.ShowOrphanDatabases)
        {
            DatabaseRegistry reg = await context.Registry.ConfigureAwait(false);
            List<OrphanDatabaseRecord> orphans = await reg.Orphans.LoadDatabaseOrphansAsync().ConfigureAwait(false);
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowOrphanDatabasesSchema;
            return (null!, schemaQuerier.ShowOrphanDatabases(orphans, statementAuthorizer.VisibilityPrincipal(ticket)));
        }

        // SHOW DATABASE ALIASES lists the aliases that renames kept, from the registry: no database context. Both
        // lists are read from KV, so the statement sees the aliases and the names that other nodes wrote.
        if (ast.nodeType == NodeType.ShowDatabaseAliases)
        {
            DatabaseRegistry reg = await context.Registry.ConfigureAwait(false);
            IReadOnlyList<DatabaseAliasRecord> aliases = await reg.ListAliasesAsync().ConfigureAwait(false);
            IReadOnlyList<DatabaseRegistryEntry> entries = aliases.Count == 0 ? [] : await reg.ScanAllEntriesAsync().ConfigureAwait(false);
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowDatabaseAliasesSchema;
            Principal? aliasPrincipal = await statementAuthorizer.DatabaseVisibilityPrincipalAsync(ticket).ConfigureAwait(false);
            return (null!, SchemaQuerier.ShowDatabaseAliases(aliases, entries, aliasPrincipal));
        }

        // SHOW BRANCHES and SHOW ANCESTORS operate on the registry directly.
        if (ast.nodeType is NodeType.ShowBranches or NodeType.ShowAncestors)
        {
            string targetName = ast.leftAst!.yytext!;
            DatabaseRegistry reg = await context.Registry.ConfigureAwait(false);
            DatabaseRegistryEntry? target = await reg.TryResolveEntryAsync(targetName).ConfigureAwait(false);
            Principal? branchPrincipal = await statementAuthorizer.DatabaseVisibilityPrincipalAsync(ticket).ConfigureAwait(false);

            // A database the caller has no grant on is reported as non-existent, deliberately using the
            // same error as a name that really is unregistered: an "insufficient privilege" here would
            // confirm the database exists, which is exactly what naming an arbitrary database in
            // SHOW BRANCHES / SHOW ANCESTORS would otherwise be used to probe for.
            if (target is null || DatabaseVisibility.IsHiddenFrom(branchPrincipal, target.Id))
                throw DatabaseVisibility.DoesNotExist(targetName);
            IReadOnlyList<DatabaseRegistryEntry> allEntries = await reg.ScanAllEntriesAsync().ConfigureAwait(false);
            if (ast.nodeType == NodeType.ShowBranches)
            {
                if (schemaOut is not null)
                    schemaOut.Schema = DerivedTableSchemaBuilder.ShowBranchesSchema;
                return (null!, schemaQuerier.ShowBranches(allEntries, target, branchPrincipal));
            }
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowAncestorsSchema;
            return (null!, schemaQuerier.ShowAncestors(target, allEntries, branchPrincipal));
        }

        // SHOW TABLES FROM|IN db lists the tables of the database it names, never of the context
        // database, and starts no transaction: the listing reads only the in-memory schema. The
        // opener is the visibility gate. A database the caller has no grant on fails there with the
        // same error as a name that is not registered, so the statement cannot probe for a name.
        // The rows are then filtered per table, exactly as SHOW TABLES filters them.
        //
        // Returns no descriptor, like every other server-level query: the transports run these
        // outside any transaction because of that classification, and a descriptor here would invite
        // a caller to commit against a database the statement never began a transaction on.
        if (ast.nodeType == NodeType.ShowTablesFrom)
        {
            DatabaseDescriptor target;
            using (Diagnostics.QueryStageProfile.Measure(Diagnostics.QueryStage.DbOpen))
                target = await context.DatabaseOpener.Open(ast.rightAst!.yytext!).ConfigureAwait(false);

            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowTablesSchema;

            return (null!, schemaQuerier.ShowTables(
                target, UnquoteLikePattern(ast.leftAst?.yytext), statementAuthorizer.VisibilityPrincipal(ticket)));
        }

        // SHOW GRANTS reads the server-level auth catalog — no database context, except FOR PUBLIC.
        if (ast.nodeType == NodeType.ShowGrants)
        {
            // `SHOW GRANTS` (no FOR) defaults to the authenticated caller. Without a principal (auth
            // disabled) there is no "current user", so the bare form needs an explicit FOR.
            // PUBLIC is no account: what it has is on the routines of a database, so this form reads the
            // context database, with the visibility rule that the opener applies to every statement.
            // While an account of that name exists, the statement keeps its old meaning: the grants of the account.
            if (ast.leftAst?.yytext is { } named && ExecutableRoutine.IsPublicName(named)
                && await userAdmin.TryGetPublicAccountAsync().ConfigureAwait(false) is null)
            {
                IReadOnlyList<PublicExecuteGrant> publicGrants = await userAdmin.ListPublicGrantsAsync(ticket.DatabaseName).ConfigureAwait(false);

                if (schemaOut is not null)
                    schemaOut.Schema = DerivedTableSchemaBuilder.ShowGrantsSchema;

                return (null!, schemaQuerier.ShowPublicGrants(publicGrants));
            }

            string? grantUser = ast.leftAst?.yytext ?? ticket.Principal?.UserName;
            if (grantUser is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "SHOW GRANTS without FOR requires an authenticated session; use SHOW GRANTS FOR <user>");

            (IReadOnlyList<GrantRecord> grants, bool userExists) = await userAdmin.ListGrantsForShowAsync(grantUser).ConfigureAwait(false);
            if (!userExists)
                throw new CamusDBException(CamusDBErrorCodes.UserDoesNotExist, $"User '{grantUser}' does not exist");

            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowGrantsSchema;
            return (null!, schemaQuerier.ShowGrants(grantUser, grants, await DroppedRoutineGrantsAsync(grants).ConfigureAwait(false)));
        }

        // SHOW USERS and SHOW GRANTS FOR * read the same server-level auth catalog — no database
        // context — and take the same picture of it. One snapshot serves either statement, and it is
        // read from storage rather than from a cache, because an operator taking an inventory of
        // accounts would believe a short list. The snapshot is complete or it raises.
        if (ast.nodeType is NodeType.ShowUsers or NodeType.ShowAllGrants)
        {
            AuthCatalogSnapshot snapshot = await userAdmin.SnapshotForShowAsync().ConfigureAwait(false);

            if (ast.nodeType == NodeType.ShowUsers)
            {
                if (schemaOut is not null)
                    schemaOut.Schema = DerivedTableSchemaBuilder.ShowUsersSchema;

                return (null!, schemaQuerier.ShowUsers(snapshot, UnquoteLikePattern(ast.leftAst?.yytext)));
            }

            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.ShowGrantsSchema;

            return (null!, schemaQuerier.ShowAllGrants(
                snapshot, await DroppedRoutineGrantsAsync(snapshot.Entries.SelectMany(entry => entry.Grants)).ConfigureAwait(false)));
        }

        // SHOW EDITIONS and SHOW EDITION read the edition records of the shared schema, and an operator must reach
        // them with the database name alone, also while a passed deadline closes the previous edition to requests.
        if (ast.nodeType is NodeType.ShowEditions or NodeType.ShowEdition)
            Catalogs.Editions.EditionScope.Suppress();

        DatabaseDescriptor database;
        using (Diagnostics.QueryStageProfile.Measure(Diagnostics.QueryStage.DbOpen))
            database = await context.DatabaseOpener.Open(ticket.DatabaseName);

        // Before the result cache and the bound-query cache are read, so neither answers a user who lost
        // EXECUTE, and before the views are expanded: the calls of a view body are its owner's, and the
        // binder checks them. Both checks read the routine records under this node's schema lease.
        await Auth.RoutineAuthorization.RequireSchemaLeaseAsync(database, catalogs).ConfigureAwait(false);
        Auth.RoutineAuthorization.RequireCalls(database, ast, ticket.Principal);

        // SELECT … FOR UPDATE runs the SELECT path with its locking clause carried beside the query, so
        // view expansion, binding and planning see the plain Select they know (see RowLockingAst). An
        // EXPLAIN of it is unwrapped the same way: the EXPLAIN node is rebuilt over the plain Select (the
        // parsed tree can be shared from the parser cache, so it is never changed in place).
        NodeAst? lockingClause = null;
        if (ast.nodeType == NodeType.SelectForUpdate)
        {
            lockingClause = ast.rightAst;
            ast = ast.leftAst!;
        }
        else if (ast.nodeType is NodeType.Explain or NodeType.ExplainLogical or NodeType.ExplainPhysical or NodeType.ExplainAnalyzeForUpdate
            && ast.leftAst is { nodeType: NodeType.SelectForUpdate } lockedQuery)
        {
            lockingClause = lockedQuery.rightAst;
            ast = new NodeAst(ast.nodeType, lockedQuery.leftAst, null, null, null, null, null, null, null);
        }

        // A SELECT whose snapshot the server picks sees a transaction that commits schema changes with
        // rows as a whole or not at all; see ConsistentSelectCursor. It takes its snapshot, expands its
        // views and binds as one attempt, and makes the attempt again when such a commit ran across it.
        if (ast.nodeType == NodeType.Select
            && ConsistentSelectCursor.AppliesTo(
                database, ticket.TxnState, firstStatement: !ticket.TxnState.HasExecutedStatement, timeTravel: ast.extendedSeven is not null))
        {
            Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);
            ticket.TxnState.MarkStatementExecuted();

            IAsyncEnumerable<QueryResultRow> consistent = await ConsistentSelectCursor.RunAsync(
                this, database, ticket.TxnState, beforeStartAgain,
                new SelectAttempt(ast, ticket, metaOut, schemaOut, lockingClause)).ConfigureAwait(false);

            return (database, consistent);
        }

        ast = ExpandViews(database, ast, ticket.TxnState, expanded: null);

        // On the expanded tree, so the relations of every view body count, and before any binding or
        // planning work.
        EnforceTableLimit(ast);

        // Before any stage builds a query from the tree, so every stage reads plain column references.
        ast = await ExpandQualifiedStarsAsync(database, ast).ConfigureAwait(false);

        // Expansion can pull a session call (current_user() and friends) or a clock call (now()) in
        // from a view body that the statement itself never names, so both are reconsidered against
        // the expanded tree. A clock already attached keeps its times.
        ticket = StatementScopedValues.Attach(ticket, ast);

        // Mark the transaction as having executed a statement for every statement type except the
        // SET TRANSACTION family — those must be the first statement per standard SQL semantics.
        if (!DML.SetTransactionStatement.IsSetTransactionStatement(ast.nodeType))
        {
            // SHOW EDITIONS and SHOW EDITION read the edition records, not the catalog of an edition. They leave
            // the transaction free, so a statement after them can still select the edition it names.
            if (ast.nodeType is not (NodeType.ShowEditions or NodeType.ShowEdition))
                Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);

            ticket.TxnState.MarkStatementExecuted();
        }

        switch (ast.nodeType)
        {
            case NodeType.Select:
                {
                    // Checked after the views are expanded, so a view body stored with the clause
                    // before CREATE VIEW refused it is refused at read rather than read at the wrong time.
                    NestedAsOfSystemTime.RequireOnlyOnTheOuterQuery(ast);

                    // A Read Committed SELECT of a transaction reads at one statement timestamp; see
                    // KvTransaction.QueryReadView. Taken from the statement's own transaction, before an
                    // AS OF SYSTEM TIME clause rebinds the ticket to a snapshot.
                    KvTransaction statementTx = ticket.TxnState;
                    if (!database.Transactions.TryMintStatementTimestamp(statementTx, out HLCTimestamp statementTimestamp))
                        return await ExecuteSelectAsync(database, ast, ticket, metaOut, schemaOut, lockingClause).ConfigureAwait(false);

                    object statementSnapshot = statementTx.BeginStatementSnapshot(statementTimestamp);
                    try
                    {
                        (DatabaseDescriptor selectDatabase, IAsyncEnumerable<QueryResultRow> cursor) =
                            await ExecuteSelectAsync(database, ast, ticket, metaOut, schemaOut, lockingClause).ConfigureAwait(false);

                        return (selectDatabase, CloseStatementSnapshotAtEnd(cursor, statementTx, statementSnapshot));
                    }
                    catch
                    {
                        statementTx.EndStatementSnapshot(statementSnapshot);
                        throw;
                    }
                }

            case NodeType.ShowTables:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowTablesSchema;
                    string? tablePattern = UnquoteLikePattern(ast.leftAst?.yytext);
                    return (database, schemaQuerier.ShowTables(database, tablePattern, statementAuthorizer.VisibilityPrincipal(ticket)));
                }

            case NodeType.ShowViews:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowViewsSchema;
                    return (database, schemaQuerier.ShowViews(
                        database, UnquoteLikePattern(ast.leftAst?.yytext), statementAuthorizer.VisibilityPrincipal(ticket)));
                }

            case NodeType.ShowMaterializedViews:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowMaterializedViewsSchema;
                    return (database, schemaQuerier.ShowMaterializedViews(
                        database, UnquoteLikePattern(ast.leftAst?.yytext), statementAuthorizer.VisibilityPrincipal(ticket)));
                }

            case NodeType.ShowSequences:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowSequencesSchema;

                    return (database, schemaQuerier.ShowSequences(
                        database, UnquoteLikePattern(ast.leftAst?.yytext)));
                }

            case NodeType.ShowFunctions:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowFunctionsSchema;

                    return (database, schemaQuerier.ShowFunctions(
                        database, context.ExtensionScopes.ResolveInline(database), context.ExtensionScopes.InlineFunctions));
                }

            case NodeType.ShowCreateFunction:
                {
                    string shownFunctionName = ast.leftAst!.yytext!;

                    if (!database.Schema.Functions.TryGetValue(shownFunctionName, out InlineFunctionDefinition? shownFunction))
                        throw new CamusDBException(
                            CamusDBErrorCodes.FunctionNotFound, $"Function '{shownFunctionName}' does not exist in database '{database.Name}'");

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateFunctionSchema;

                    return (database, QueryResultStream.FromRow(new QueryResultRow(
                        default,
                        new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                        {
                            { "function", new ColumnValue(ColumnType.String, shownFunction.Name) },
                            { "create function", new ColumnValue(ColumnType.String, CamusDB.Core.Extensions.Inline.InlineFunctionSignature.RenderCreate(shownFunction)) },
                        })));
                }

            case NodeType.ShowProcedures:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowProceduresSchema;

                    return (database, schemaQuerier.ShowProcedures(database, context.ExtensionScopes.InlineFunctions));
                }

            case NodeType.ShowCreateProcedure:
                {
                    string shownProcedureName = ast.leftAst!.yytext!;

                    if (!database.Schema.Procedures.TryGetValue(shownProcedureName, out InlineProcedureDefinition? shownProcedure))
                        throw Catalogs.Apply.InlineProcedureDeltaApplier.ExtensionThatDefinesProcedure(database.Schema, shownProcedureName) is { } definedBy
                            ? new CamusDBException(
                                CamusDBErrorCodes.InvalidInput,
                                $"Procedure '{shownProcedureName}' has no CREATE PROCEDURE statement: the installed extension '{definedBy.Name}' defines it")
                            : new CamusDBException(
                                CamusDBErrorCodes.ProcedureNotFound, $"Procedure '{shownProcedureName}' does not exist in database '{database.Name}'");

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateProcedureSchema;

                    return (database, QueryResultStream.FromRow(new QueryResultRow(
                        default,
                        new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                        {
                            { "procedure", new ColumnValue(ColumnType.String, shownProcedure.Name) },
                            { "create procedure", new ColumnValue(ColumnType.String, CamusDB.Core.Extensions.Inline.InlineFunctionSignature.RenderCreate(shownProcedure)) },
                        })));
                }

            case NodeType.ShowTriggers:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowTriggersSchema;

                    return (database, schemaQuerier.ShowTriggers(database, ast.leftAst?.yytext));
                }

            case NodeType.ShowCreateTrigger:
                {
                    string shownTriggerName = ast.leftAst!.yytext!;
                    string shownTableName = ast.rightAst!.yytext!;

                    if (!database.Schema.Tables.TryGetValue(shownTableName, out TableSchema? shownTable))
                        throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{shownTableName}' does not exist");

                    TriggerDefinition shownTrigger = CamusDB.Core.Catalogs.Apply.TriggerDeltaApplier.Find(shownTable, shownTriggerName)
                        ?? throw new CamusDBException(
                            CamusDBErrorCodes.TriggerNotFound, $"Table '{shownTable.Name}' has no trigger named '{shownTriggerName}'");

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateTriggerSchema;

                    return (database, QueryResultStream.FromRow(new QueryResultRow(
                        default,
                        new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                        {
                            { "trigger", new ColumnValue(ColumnType.String, shownTrigger.Name) },
                            { "table", new ColumnValue(ColumnType.String, shownTable.Name ?? shownTableName) },
                            { "create trigger", new ColumnValue(ColumnType.String, CamusDB.Core.Extensions.TriggerStatementRenderer.RenderCreate(shownTrigger, shownTable.Name ?? shownTableName)) },
                        })));
                }

            case NodeType.ShowCreateSequence:

                {
                    string shownSequenceName = ast.leftAst!.yytext!;

                    if (!database.Schema.Sequences.TryGetValue(shownSequenceName, out SequenceSchema? shownSequence))
                        throw new CamusDBException(
                            CamusDBErrorCodes.SequenceDoesntExist, $"Sequence '{shownSequenceName}' does not exist");

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateSequenceSchema;

                    return (database, QueryResultStream.FromRow(new QueryResultRow(
                        default,
                        new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
                        {
                            { "sequence", new ColumnValue(ColumnType.String, shownSequenceName) },
                            { "create sequence", new ColumnValue(ColumnType.String, SchemaQuerier.RenderCreateSequence(shownSequence)) },
                        })));
                }

            case NodeType.ShowCreateView:
                {
                    string showViewName = ast.leftAst!.yytext!;

                    if (!database.Schema.Views.TryGetValue(showViewName, out ViewSchema? shownView))
                        throw new CamusDBException(
                            CamusDBErrorCodes.ViewDoesntExist, $"View '{showViewName}' does not exist");

                    ViewAuthorization.Require(
                        database, showViewName, shownView, Privilege.Select);

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateViewSchema;

                    return (database, schemaQuerier.ShowCreateView(SchemaForBodyOf(database, showViewName), showViewName, shownView));
                }

            case NodeType.ShowCreateMaterializedView:
                {
                    string shownMatViewName = ast.leftAst!.yytext!;
                    TableSchema shownMatView = DDL.MaterializedViewRefresher
                        .RequireMaterializedView(database, shownMatViewName);

                    // The definition is read from the schema, not from the relation, so the per-table
                    // chokepoint never runs here. Without this check any caller who could see the
                    // database could read the body of every materialized view in it.
                    DDL.MaterializedViewRefresher.RequireTargetPrivilege(database, shownMatViewName, shownMatView);

                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateMaterializedViewSchema;

                    return (database, schemaQuerier.ShowCreateMaterializedView(SchemaForBodyOf(database, shownMatView.Name ?? ""), shownMatView));
                }

            case NodeType.ShowEditions:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowEditionsSchema;

                    // The use counts are in the memory of each node, so they are collected from every node.
                    Catalogs.Editions.ClusterEditionUse editionUse = new(
                        await queryActivityService.GatherEditionUseAsync(database.Id, ticket.CancellationToken).ConfigureAwait(false));

                    return (database, SchemaQuerier.ShowEditions(database, editionUse).ToAsyncEnumerable());
                }

            case NodeType.ShowEdition:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowEditionSchema;
                    return (database, (await SchemaQuerier.ShowEditionAsync(database, SqlStringLiteral.Decode(ast.leftAst?.yytext ?? "")).ConfigureAwait(false)).ToAsyncEnumerable());
                }

            case NodeType.ShowOrphanTables:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowOrphanTablesSchema;
                    return (database, schemaQuerier.ShowOrphanTables(database));
                }

            case NodeType.ShowColumns:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowColumnsSchema;

                    string describedName = ast.leftAst!.yytext!;

                    // Checked before the table open, which resolves physical relations only and would
                    // otherwise refuse a view. DESCRIBE is a read, so it must work on a view.
                    if (database.Schema.Views.TryGetValue(describedName, out ViewSchema? describedView))
                    {
                        ViewAuthorization.Require(
                            database, describedName, describedView, Privilege.Select);

                        return (database, schemaQuerier.ShowViewColumns(describedView));
                    }

                    TableDescriptor table = await context.TableOpener.Open(database, describedName).ConfigureAwait(false);
                    PinSchemaVersion(database, table, ticket.TxnState);

                    return (database, schemaQuerier.ShowColumns(database, table));
                }

            case NodeType.ShowIndexes:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowIndexesSchema;
                    TableDescriptor table = await context.TableOpener.Open(database, ast.leftAst!.yytext!).ConfigureAwait(false);
                    PinSchemaVersion(database, table, ticket.TxnState);

                    return (database, schemaQuerier.ShowIndexes(table));
                }

            case NodeType.ShowIndexUsage:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowIndexUsageSchema;

                    // Read from the catalog, never by opening the tables: inspecting index use must
                    // not make every table of the database resident on this node.
                    string? usageTable = ast.leftAst?.yytext;
                    if (usageTable is not null && !database.Schema.Tables.ContainsKey(usageTable))
                        throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{usageTable}' does not exist");

                    return (database, schemaQuerier.ShowIndexUsage(database, indexUsage, LocalNodeLabel(), usageTable));
                }

            case NodeType.ShowClusterIndexUsage:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowClusterIndexUsageSchema;

                    string? clusterUsageTable = ast.leftAst?.yytext;
                    TableSchema? clusterUsageSchema = null;
                    if (clusterUsageTable is not null && !database.Schema.Tables.TryGetValue(clusterUsageTable, out clusterUsageSchema))
                        throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{clusterUsageTable}' does not exist");

                    // Names come from this node's catalog and counts from each node's memory, so no peer
                    // opens the database for this.
                    List<NodeAnswer<NodeIndexUsage>> usageByNode = await queryActivityService.GatherIndexUsageAsync(
                        database.Id, clusterUsageSchema?.Id, ticket.CancellationToken).ConfigureAwait(false);

                    return (database, schemaQuerier.ShowClusterIndexUsage(database, usageByNode, clusterUsageTable));
                }

            case NodeType.ShowStatistics:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowStatisticsSchema;

                    string statisticsTarget = ast.leftAst!.yytext!;

                    // A non-materialized view stores no rows, so it has no statistics of its own —
                    // the estimates a plan over it uses belong to the tables its body reads. Caught
                    // here because the table-open path would otherwise reject it as "cannot be
                    // written to", which is both wrong (this is a read) and unhelpful.
                    //
                    // Privilege first, and through the view's own check: nothing opens a view, so the
                    // chokepoint that guards every other relation never runs for one. Explaining that
                    // a name is a view before checking the grant would answer "does this object
                    // exist, and what is it?" for a caller who may not read it at all.
                    if (database.Schema.Views.TryGetValue(statisticsTarget, out ViewSchema? viewDefinition))
                    {
                        ViewAuthorization.Require(
                            database, statisticsTarget, viewDefinition, Privilege.Select);

                        throw new CamusDBException(
                            CamusDBErrorCodes.ViewDoesntExist,
                            $"'{statisticsTarget}' is a view and has no statistics of its own; "
                            + "ask for the statistics of the tables its definition reads");
                    }

                    TableDescriptor table = await context.TableOpener.Open(database, statisticsTarget).ConfigureAwait(false);
                    PinSchemaVersion(database, table, ticket.TxnState);

                    // Read before returning the stream: a snapshot taken here fails as a statement
                    // error, while one taken lazily inside the projection would fail mid-result.
                    Statistics.Models.TableStatisticsView? statisticsView = await context.Statistics
                        .ReadForDisplayAsync(database, table, CancellationToken.None)
                        .ConfigureAwait(false);

                    // A caller that opened the table on MONITOR alone gets no column bounds: they are
                    // values stored in the table.
                    bool showBounds = !AuthorizationContext.Current.LacksRowAccess(database.Id, table.Schema.Id);

                    return (database, schemaQuerier.ShowStatistics(table, statisticsView, showBounds));
                }

            case NodeType.ShowRanges:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowRangesSchema;

                    string rangesTarget = ast.leftAst!.yytext!;
                    string? rangesIndex = ast.rightAst?.yytext;

                    // A plain view has no key space of its own; its ranges are those of the tables
                    // its body reads. Caught before the table open, which would otherwise reject a
                    // read with "cannot be written to". Privilege first and through the view's own
                    // check: nothing opens a view, so the chokepoint that guards every other
                    // relation never runs for one, and naming a name as a view before checking the
                    // grant would answer "does this object exist?" for a caller who may not read it.
                    //
                    // A materialized view is deliberately not caught here. It is a real relation
                    // with a real store, so it is absent from Schema.Views and resolves below.
                    if (database.Schema.Views.TryGetValue(rangesTarget, out ViewSchema? rangesView))
                    {
                        ViewAuthorization.Require(database, rangesTarget, rangesView, Privilege.Select);

                        throw new CamusDBException(
                            CamusDBErrorCodes.ViewDoesntExist,
                            $"'{rangesTarget}' is a view and stores no rows, so it has no key space "
                            + "of its own; ask for the ranges of the tables its definition reads");
                    }

                    TableDescriptor rangesTable =
                        await context.TableOpener.Open(database, rangesTarget).ConfigureAwait(false);

                    PinSchemaVersion(database, rangesTable, ticket.TxnState);

                    // Read before returning the stream, so a failure to resolve the target or to
                    // reach the range map surfaces as a statement error rather than mid-result.
                    ShowRangesResult ranges;

                    if (ast.extendedOne is null)
                    {
                        ranges = ShowRangesReader.Read(rangesTable, rangesIndex, database.Kahuna);
                    }
                    else
                    {
                        List<ColumnValue> forRowValues = [];
                        CollectForRowValues(ast.extendedOne, ticket.Parameters, forRowValues);

                        ObjectIdValue? probeRowId = null;

                        // Only the table form needs a read: an index probe key is computed from the
                        // values alone, while a row key is built from the stored row id.
                        if (ShowRangesReader.TargetsRowSpace(rangesIndex))
                            probeRowId = await ShowRangesReader
                                .ResolveRowIdForTableProbeAsync(rangesTable, forRowValues, CancellationToken.None)
                                .ConfigureAwait(false);

                        ranges = ShowRangesReader.ReadForRow(
                            rangesTable, rangesIndex, forRowValues, probeRowId, database.Kahuna);
                    }

                    return (database, schemaQuerier.ShowRanges(ranges));
                }

            case NodeType.ShowCreateTable:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowCreateTableSchema;
                    TableDescriptor table = await context.TableOpener.Open(database, ast.leftAst!.yytext!).ConfigureAwait(false);
                    PinSchemaVersion(database, table, ticket.TxnState);

                    // A non-null rightAst is the WITHOUT INDEXES marker; its presence is the whole flag.
                    return (database, schemaQuerier.ShowCreateTable(database, table, includeSecondaryIndexes: ast.rightAst is null));
                }

            case NodeType.ShowDatabase:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.ShowDatabaseSchema;

                    // The comment lives on the cross-database registry entry, not on the descriptor,
                    // so it is resolved here. A cache miss (another node set it and this node has not
                    // reconciled yet) simply renders empty rather than failing the statement.
                    DatabaseRegistry showRegistry = await context.Registry.ConfigureAwait(false);
                    string? databaseComment = showRegistry.GetById(database.Id)?.Comment;

                    return (database, schemaQuerier.ShowDatabase(database, databaseComment));
                }

            case NodeType.Explain:
            case NodeType.ExplainPhysical:
            case NodeType.ExplainLogical:
            case NodeType.ExplainAnalyze:
            case NodeType.ExplainAnalyzeForUpdate:
                return (database, await ExplainInStatementSnapshotAsync(database, ast, ticket, schemaOut, lockingClause).ConfigureAwait(false));

            case NodeType.AnalyzeTable:
                {
                    if (schemaOut is not null)
                        schemaOut.Schema = DerivedTableSchemaBuilder.AnalyzeTableSchema;
                    TableDescriptor table = await context.TableOpener.Open(database, ast.leftAst!.yytext!).ConfigureAwait(false);
                    QueryResultRow result = await tableAnalyzer.AnalyzeAsync(database, table, ticket.TxnState, ticket.CancellationToken).ConfigureAwait(false);
                    return (database, QueryResultStream.FromRow(result));
                }

            case NodeType.SetTransaction:
            case NodeType.SetTransactionLocking:
            case NodeType.SetTransactionPriority:
                DML.SetTransactionStatement.Apply(ast, ticket, database.Transactions);
                return (database, AsyncEnumerable.Empty<QueryResultRow>());

            default:
                throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, "Unknown query AST stmt: " + ast.nodeType);
        }
    }

    /// <summary>
    /// Runs an EXPLAIN form in the statement snapshot that the <see cref="NodeType.Select"/> case opens
    /// for the query, so the EXPLAIN reads as the statement reads. Without it, a Read Committed
    /// transaction reads in the default mode instead of at one statement timestamp
    /// (<see cref="KvTransaction.QueryReadView"/>). That changes what the subqueries folded at bind time
    /// see, what EXPLAIN (ANALYZE) counts, and, for a locking read, how the read after the lock meets a
    /// row that a concurrent commit deleted.
    /// </summary>
    private async Task<IAsyncEnumerable<QueryResultRow>> ExplainInStatementSnapshotAsync(
        DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket, QuerySchemaHolder? schemaOut, NodeAst? lockingClause)
    {
        KvTransaction statementTx = ticket.TxnState;
        if (!database.Transactions.TryMintStatementTimestamp(statementTx, out HLCTimestamp statementTimestamp))
            return await ExplainAsync(database, ast, ticket, schemaOut, lockingClause).ConfigureAwait(false);

        object statementSnapshot = statementTx.BeginStatementSnapshot(statementTimestamp);
        try
        {
            IAsyncEnumerable<QueryResultRow> cursor = await ExplainAsync(database, ast, ticket, schemaOut, lockingClause).ConfigureAwait(false);
            return CloseStatementSnapshotAtEnd(cursor, statementTx, statementSnapshot);
        }
        catch
        {
            statementTx.EndStatementSnapshot(statementSnapshot);
            throw;
        }
    }

    /// <param name="lockingClause">The locking clause of the explained query, or null.</param>
    private Task<IAsyncEnumerable<QueryResultRow>> ExplainAsync(
        DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket, QuerySchemaHolder? schemaOut, NodeAst? lockingClause)
    {
        bool analyze = ast.nodeType is NodeType.ExplainAnalyze or NodeType.ExplainAnalyzeForUpdate;

        if (schemaOut is not null)
            schemaOut.Schema = analyze ? DerivedTableSchemaBuilder.ExplainAnalyzeSchema : DerivedTableSchemaBuilder.ExplainSchema;

        if (analyze)
            return explainExecutor.ExplainAnalyzeQueryAsync(database, ast.leftAst!, ticket, lockingClause);

        string stage = ast.nodeType == NodeType.ExplainLogical ? "logical" : "physical";
        return explainExecutor.ExplainQueryAsync(database, ast.leftAst!, ticket, stage, lockingClause);
    }

    /// <summary>
    /// Replaces every non-materialized view reference in <paramref name="ast"/> with a derived table
    /// over the view's stored body, so the rest of the pipeline never has to know views exist.
    ///
    /// <para>Must run <b>after</b> the database is opened (the schema is what resolves a name to a
    /// view) and <b>before</b> the statement is bound (binding resolves relation names against the
    /// table map, where a view is not). Returns the same AST instance when the statement references
    /// no view, which is both the common case and the only safe treatment of an AST shared from the
    /// parser cache.</para>
    ///
    /// <para>The view body is re-parsed through that same cache. Keying on the body's SQL text needs
    /// no explicit invalidation: <c>CREATE OR REPLACE VIEW</c> stores different normalized text, so
    /// the next expansion is simply a different cache key.</para>
    /// </summary>
    internal NodeAst ExpandViews(DatabaseDescriptor database, NodeAst ast)
        => ExpandViews(database, ast, tx: null, expanded: null);

    /// <summary>
    /// As <see cref="ExpandViews(DatabaseDescriptor, NodeAst)"/>, and for each view it expands, the
    /// views inside view bodies included, tells <paramref name="expanded"/> its name and pins its
    /// definition in <paramref name="tx"/> (<see cref="PinViewDefinition"/>).
    /// </summary>
    private NodeAst ExpandViews(DatabaseDescriptor database, NodeAst ast, KvTransaction? tx, ConsistentSelectCursor? expanded)
    {
        // Before the callbacks below are allocated: most statements run in a database with no view.
        if (database.Schema.Views.Count == 0)
            return ast;

        return ViewExpander.Expand(
            database.Schema,
            ast,
            options.MaxViewExpansionDepth,
            sql => SQLParserProcessor.Parse(sql, sqlParserCache),
            // Expansion is the only point at which a read knows a view was named, so the caller is
            // checked against the view object here or nowhere. Select regardless of the statement's own
            // requirement: reading through a view is a read of the view, whatever the outer statement
            // goes on to do with the rows.
            (viewName, view) => ViewAuthorization.Require(database, SharedNameOf(database, viewName, view), view, Privilege.Select),
            options.MaxViewExpandedNodes,
            options.MaxViewExpandedRelations,
            (viewName, view) =>
            {
                expanded?.NoteExpandedView(SharedNameOf(database, viewName, view));

                if (tx is not null)
                    PinViewDefinition(database, view, tx);
            });
    }

    /// <summary>
    /// The name of a view that the shared schema knows, for a message and for the comparison with the views of a
    /// pending change set. It differs from <paramref name="viewName"/> for an object that the catalog of a request with
    /// no edition holds under a hidden name (<see cref="Catalogs.Editions.EditionNames.NewEditionName"/>).
    /// </summary>
    private static string SharedNameOf(DatabaseDescriptor database, string viewName, ViewSchema view) =>
        Catalogs.Editions.EditionNames.IsHidden(viewName)
        && view.Id is { } id
        && database.SharedSchema.TryGetRelationNameById(id, out string? shared)
            ? shared
            : viewName;

    /// <summary>
    /// The schema that gives the names for the text of the view <paramref name="viewName"/>. The catalog of a request
    /// with no edition resolves the body of a view of the new edition to objects that can have a hidden name. The shared
    /// schema is the new edition while such a view exists, and it has the names that a user can write.
    /// </summary>
    private static Schema SchemaForBodyOf(DatabaseDescriptor database, string viewName) =>
        database.Schema.IsOfTheNewEdition(viewName) ? database.SharedSchema : database.Schema;

    /// <summary>What every attempt of one SELECT starts from: the parsed statement before its views are expanded, and its ticket.</summary>
    internal readonly record struct SelectAttempt(
        NodeAst Statement, ExecuteSQLTicket Ticket, CacheMetadataHolder? MetaOut, QuerySchemaHolder? SchemaOut, NodeAst? LockingClause);

    /// <summary>
    /// One attempt of a SELECT that <see cref="ConsistentSelectCursor"/> runs: expands the views of the
    /// statement, telling <paramref name="cursor"/> each one, and binds and plans the statement up to its
    /// lazy cursor. The caller took the snapshot before, and closes it.
    /// </summary>
    internal async ValueTask<IAsyncEnumerable<QueryResultRow>> PlanSelectAttemptAsync(
        DatabaseDescriptor database, SelectAttempt attempt, ConsistentSelectCursor cursor)
    {
        NodeAst ast = ExpandViews(database, attempt.Statement, attempt.Ticket.TxnState, cursor);

        cursor.NoteExpandedStatement(ast);

        EnforceTableLimit(ast);

        // Inside the attempt: the columns of each t.* come from the catalog that this attempt binds.
        ast = await ExpandQualifiedStarsAsync(database, ast).ConfigureAwait(false);

        ExecuteSQLTicket ticket = StatementScopedValues.Attach(attempt.Ticket, ast);

        NestedAsOfSystemTime.RequireOnlyOnTheOuterQuery(ast);

        (DatabaseDescriptor _, IAsyncEnumerable<QueryResultRow> rows) =
            await ExecuteSelectAsync(database, ast, ticket, attempt.MetaOut, attempt.SchemaOut, attempt.LockingClause).ConfigureAwait(false);

        return rows;
    }

    /// <summary>
    /// Refuses <paramref name="ast"/> with <see cref="CamusDBErrorCodes.TooManyTablesInStatement"/>
    /// when it reads more relations than <see cref="CamusDBOptions.MaxTablesPerStatement"/> allows
    /// (see <see cref="StatementTableCount"/>). Reads the current options, so a published change
    /// applies to the next statement. Pass a tree after <see cref="ExpandViews"/>, or the relations
    /// of a view body are not counted.
    /// </summary>
    internal void EnforceTableLimit(NodeAst ast) => StatementTableCount.Enforce(ast, options.MaxTablesPerStatement);

    /// <summary>
    /// Plans and starts one SELECT statement whose AST has been expanded: a FROM-less projection, a join
    /// plan, or a single-source query. The caller owns the statement snapshot around it.
    /// </summary>
    /// <param name="lockingClause">
    /// The <see cref="NodeType.LockingClause"/> of a <c>SELECT … FOR UPDATE</c>, or null for a plain
    /// read. With it, the statement and its transaction are checked before anything is bound
    /// (<see cref="RowLockingRules"/>), and the single-table plan gets its lock step.
    /// </param>
    private async Task<(DatabaseDescriptor database, IAsyncEnumerable<QueryResultRow> cursor)> ExecuteSelectAsync(
        DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket, CacheMetadataHolder? metaOut, QuerySchemaHolder? schemaOut,
        NodeAst? lockingClause = null)
    {
        RowLockWaitPolicy? lockPolicy = null;
        if (lockingClause is not null)
        {
            lockPolicy = RowLockingRules.PolicyOf(lockingClause);
            RowLockingRules.RequireLockableStatement(ast, ticket.TxnState, lockPolicy.Value);
        }

        ast = SelectQueryCreator.BindFromlessWhere(ast);

        // FROM-less SELECT (no table node): project scalar expressions against a single
        // synthetic row. With its WHERE already moved to the bound path, only a projection list plus
        // optional LIMIT/OFFSET reaches here, so there is no scan, join, filter, or grouping to plan.
        if (ast.rightAst is null)
            return (database, await ExecuteFromlessSelectAsync(database, ast, ticket, schemaOut).ConfigureAwait(false));

        // AS OF SYSTEM TIME: rebind the whole statement onto a read-only snapshot pinned
        // to the requested past timestamp, so every scan/join/subquery below reads that
        // one historical point. No-op when the SELECT carries no time-travel clause.
        ticket = ApplyAsOfSystemTime(ast, ticket);

        (BoundSelectQuery boundQuery, QueryTicket queryTicket) =
            await BuildBoundQueryAsync(database, ast, ticket, metaOut: metaOut).ConfigureAwait(false);

        if (lockPolicy is { } policy)
        {
            RowLockingRules.RequireLockableQuery(boundQuery, queryTicket, lockingClause!);
            RowLockingRules.RequireUpdatePrivilege(database, boundQuery.PrimaryTable);
            queryTicket.RowLocking = policy;
        }

        SelectQuery selectQuery = boundQuery.Query;

        // Classify the statement for advisory routing metadata before the cursor runs:
        // the decision is a pure shape question, and a retried attempt simply
        // re-classifies (last write wins on the collector).
        ticket.Routing?.RecordSelect(
            boundQuery,
            hasTimeTravel: ast.extendedSeven is not null,
            hasSubquery: Routing.StatementRoutingCollector.ContainsSubqueryNodes(ast),
            hasCacheHint: selectQuery.CacheHint is not null);

        // Join queries bypass the result cache: caching a multi-table result
        // requires fencing ALL involved tables' row keyspaces, not just one.
        // Until the multi-keyspace fence is implemented, any {cache=name} hint
        // on a join executes live every time. Surface the bypass so the response
        // is not silently identical to an unhinted query.
        if (boundQuery.IsMultiSource)
        {
            if (queryTicket.CacheHint is { } joinHint && metaOut is not null)
            {
                metaOut.CacheName = joinHint.CacheName;
                metaOut.Status = QueryCacheStatus.Bypass;
                // A query that reads through a view is multi-source only because expansion
                // produced a derived table; reporting "Join" would send its author looking
                // for a join they did not write.
                metaOut.BypassReason =
                    selectQuery.Source is JoinSource || boundQuery.Sources.Count > 1
                        ? QueryCacheBypassReason.Join
                        : QueryCacheBypassReason.DerivedSource;
            }
            if (schemaOut is not null)
                schemaOut.Schema = DerivedTableSchemaBuilder.Build(selectQuery, boundQuery);

            // Planned before the cursor is handed out, as a single-table query is: the
            // plan-time lookup of the dimension leaves is the one awaited step.
            QueryPlan joinPlan = await queryExecutor.PlanJoinQueryAsync(database, boundQuery, queryTicket).ConfigureAwait(false);
            return (database, queryExecutor.ExecuteJoinPlan(joinPlan));
        }

        if (schemaOut is not null)
            schemaOut.Schema = DerivedTableSchemaBuilder.Build(selectQuery, boundQuery);

        return (database, ExecuteBoundQuery(database, boundQuery, queryTicket, metaOut));
    }

    /// <summary>
    /// Yields the rows of <paramref name="cursor"/> and closes the statement snapshot
    /// <paramref name="token"/> opened when the cursor ends: after the last row, on a failure, or when
    /// the consumer stops early and disposes it. The statement's reads run while the cursor runs, so the
    /// snapshot must outlive the call that returned the cursor. A cursor that is never enumerated or
    /// disposed leaves the snapshot open until the transaction's next statement starts
    /// (<see cref="KvTransaction.MarkStatementExecuted"/>).
    /// </summary>
    private static async IAsyncEnumerable<QueryResultRow> CloseStatementSnapshotAtEnd(
        IAsyncEnumerable<QueryResultRow> cursor, KvTransaction tx, object token,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        try
        {
            await foreach (QueryResultRow row in cursor.WithCancellation(cancellationToken).ConfigureAwait(false))
                yield return row;
        }
        finally
        {
            tx.EndStatementSnapshot(token);
        }
    }

    /// <summary>
    /// Applies an <c>AS OF SYSTEM TIME</c> clause (carried on the SELECT node's
    /// <see cref="NodeAst.extendedSeven"/> slot) by returning a ticket whose transaction is a cheap
    /// read-only snapshot pinned to the resolved historical timestamp. Returns the ticket unchanged
    /// when the SELECT has no time-travel clause.
    /// <para>
    /// Time-travel is only supported for an autocommit read-only SELECT: the incoming transaction must
    /// be the lock-free zero-identity snapshot the autocommit read path creates
    /// (<see cref="KvTransaction.CreateReadOnly"/> / <see cref="KvTransaction.CreateSnapshotReadOnly"/>).
    /// A transaction that already holds a live Kahuna session — an explicit multi-statement
    /// transaction — is pinned to its own read snapshot and cannot be
    /// retroactively moved to an arbitrary past point, so the clause is rejected there rather than
    /// silently ignored.
    /// </para>
    /// </summary>
    internal ExecuteSQLTicket ApplyAsOfSystemTime(NodeAst ast, ExecuteSQLTicket ticket)
    {
        if (ast.extendedSeven is null)
            return ticket;

        KvTransaction current = ticket.TxnState;

        if (!current.IsReadOnly || current.TransactionId != HLCTimestamp.Zero)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidAsOfSystemTime,
                "AS OF SYSTEM TIME is only supported for an autocommit read-only SELECT, not inside an " +
                "explicit transaction.");

        if (context.SharedNode is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "AS OF SYSTEM TIME requires a storage node to resolve the snapshot timestamp.");

        HLCTimestamp now = context.SharedNode.Raft.HybridLogicalClock.SendOrLocalEvent(context.SharedNode.Raft.GetLocalNodeId());
        HLCTimestamp snapshotT = AsOfSystemTimeResolver.Resolve(ast.extendedSeven, ticket.Parameters, now);

        // A request that declared ReadOnly keeps that declaration on the time-travel snapshot.
        KvTransaction snapshotTx = KvTransaction.CreateSnapshotReadOnly(
            snapshotT, declaredReadOnly: current.IsDeclaredReadOnly);
        // Only the transaction is replaced. Every other per-statement value is carried forward,
        // because a rebuild that drops one loses it for the rest of the statement with nothing to
        // say so.
        //
        // The caller identity is carried for that reason rather than because a reader needs it here:
        // the per-table and per-view gates below read the ambient AuthorizationScope, which was set
        // from this ticket before the rebind, so today nothing downstream of this line consults the
        // ticket's own principal. Dropping it would therefore be invisible until someone added a
        // check that does read it — and a null principal reads as "authentication disabled", which
        // fails open. Carrying it costs nothing and removes that trap.
        return new ExecuteSQLTicket(
            snapshotTx, ticket.DatabaseName, ticket.Sql, ticket.Parameters, ticket.Principal,
            ticket.CancellationToken, ticket.Probe, ticket.Routing, ticket.RetryableAborts,
            ticket.DiscardReturningRows);
    }

    /// <summary>
    /// Runs a SELECT statement's AST through the full logical pipeline — semi-join extraction,
    /// subquery rewriting, binding, correlated-EXISTS preparation — and returns the bound query
    /// together with the executable <see cref="QueryTicket"/>, with every source's schema version
    /// pinned to the transaction.
    ///
    /// <para>This is shared by <c>SELECT</c> and by the statements that consume a query as a row
    /// source (<c>INSERT … SELECT</c>). Those must go through the identical pipeline: a second copy
    /// of this sequence would drift, and a source query that skipped, say, subquery rewriting would
    /// fail or silently read the wrong rows. The stages are order-dependent — semi-join extraction
    /// must precede subquery rewriting (which would otherwise materialise those subqueries), and
    /// EXISTS preparation needs the bound sources.</para>
    /// </summary>
    /// <param name="exclusivePredicateLocks">
    /// True when the caller's writes depend on the rows this scan reads, which makes the scan
    /// write-driving: predicate range locks become exclusive and the scan's reads fold into the
    /// commit-time read set.
    /// </param>
    /// <param name="suppressCacheHint">True to ignore any <c>{cache=name}</c> hint on the query.</param>
    internal async Task<(BoundSelectQuery Bound, QueryTicket QueryTicket)> BuildBoundQueryAsync(
        DatabaseDescriptor database,
        NodeAst ast,
        ExecuteSQLTicket ticket,
        bool exclusivePredicateLocks = false,
        bool suppressCacheHint = false,
        CacheMetadataHolder? metaOut = null)
    {
        // Bound-statement reuse. The parse cache returns the same AST instance for repeated SQL
        // text, so a probe on that instance finds the binding a previous execution built. A hit is
        // only served after re-validation (same table descriptor instance, unchanged schema stamp)
        // and after the per-execution guards below re-run inside the validation helper. The two
        // metaOut inner-hint blocks further down are no-ops for a cached shape: eligibility
        // requires no cache hint and no subquery in the WHERE, so there is nothing to surface.
        BoundQuerySlot? slot = options.BoundQueryCacheEnabled ? database.BoundQueries.TryGet(ast) : null;

        if (slot is { Eligible: true })
        {
            (BoundSelectQuery Bound, QueryTicket QueryTicket)? cached = await TryUseCachedBoundQueryAsync(
                database, slot, ticket, exclusivePredicateLocks, suppressCacheHint).ConfigureAwait(false);

            if (cached is not null)
                return cached.Value;
        }

        // A slot marked ineligible records that this statement's shape can never be cached, so the
        // shape analysis and stamping below are skipped for it on every execution.
        bool attemptCache = options.BoundQueryCacheEnabled && (slot is null || slot.Eligible);

        SelectQuery selectQuery = selectQueryCreator.CreateSelectQuery(ast);

        // The instance CreateSelectQuery produced. If the analysis/rewrite stages below return this
        // same instance, none of them changed the statement, which is one of the cache's
        // eligibility conditions: a rewritten WHERE carries materialized data values that must not
        // outlive the execution that read them.
        SelectQuery createdQuery = selectQuery;

        // Shape eligibility, decided from the AST alone so the decision is stable across
        // executions. Excluded here: AS OF SYSTEM TIME (per-execution snapshot), cache hints
        // (result-cache path), non-table sources, subqueries in the WHERE, the select list or the
        // HAVING (each is folded into per-execution data), and session-scoped functions
        // (conservatively excluded until their reuse is proven safe).
        bool cacheCandidate = attemptCache
            && ast.extendedSeven is null
            && selectQuery.CacheHint is null
            && selectQuery.Source is TableSource
            && (selectQuery.Where is null || !QueryTicketAdapter.ContainsSubquery(selectQuery.Where.Expression))
            && (selectQuery.Having is null || !QueryTicketAdapter.ContainsSubquery(selectQuery.Having.Expression))
            && !ProjectionsContainSubquery(selectQuery.Projections)
            && !ScalarFunctionEvaluator.ContainsSessionScopedFunction(ast);

        // Schema stamp, read before the bind pipeline runs and re-checked at store time. Version
        // and contents generation are monotonic, so equal values on both reads prove no schema
        // change committed while the pipeline observed the schema — a torn binding is then
        // impossible to cache. The open itself is the same call the binder makes a moment later
        // (it resolves the cached AsyncLazy descriptor), so errors surface identically.
        TableDescriptor? stampTable = null;
        int stampVersion = 0;
        long stampGeneration = 0;

        // The installed-extension stamp joins the schema stamp: a binding resolves function calls,
        // and an install, update or drop changes what a call means.
        long stampExtensions = database.Schema.CallableStamp;

        if (cacheCandidate)
        {
            stampTable = await context.TableOpener
                .Open(database, ((TableSource)selectQuery.Source).TableName).ConfigureAwait(false);
            stampVersion = stampTable.Schema.Version;
            stampGeneration = stampTable.Schema.ContentsGeneration;
        }

        // Detect an inner subquery that carries a {cache=name} hint when the outer SELECT has none.
        // SubqueryRewriter executes all inner subqueries live and discards inner cache hints — they
        // are inert. Surface the bypass in the outer response so the caller sees an explicit
        // "inner-hint" bypass rather than silence (which looks identical to an un-hinted query).
        if (selectQuery.CacheHint is null && metaOut is not null)
        {
            CacheHintOptions? innerHint = FindInnerSubqueryCacheHint(selectQuery.Where?.Expression);
            if (innerHint is not null)
            {
                metaOut.CacheName = innerHint.CacheName;
                metaOut.Status = QueryCacheStatus.Bypass;
                metaOut.BypassReason = QueryCacheBypassReason.InnerHint;
            }
        }

        // Before the pipeline, which replaces a subquery with its value and so hides a volatile call in it.
        if (!suppressCacheHint
            && selectQuery.CacheHint is { } hint
            && ResultCacheEligibility.BypassReasonOf(ast) is var bypass and not QueryCacheBypassReason.None)
        {
            suppressCacheHint = true;

            if (metaOut is not null)
            {
                metaOut.CacheName = hint.CacheName;
                metaOut.Status = QueryCacheStatus.Bypass;
                metaOut.BypassReason = bypass;
            }
        }

        // Semi-join extraction, subquery materialization, binding and EXISTS preparation, in the
        // order the pipeline fixes. The same pipeline binds every nested subquery's SELECT.
        (BoundSelectQuery boundQuery, ExistsSubqueryRegistry? existsRegistry, List<SemiJoinSpec> semiJoinSpecs) =
            await bindPipeline.BindAsync(database, selectQuery, ticket).ConfigureAwait(false);
        IReadOnlyList<SemiJoinSpec>? specs = semiJoinSpecs.Count > 0 ? semiJoinSpecs : null;

        BoundQuerySlot? newSlot = attemptCache
            ? TryStoreBoundQuerySlot(
                database, ast, createdQuery, boundQuery, semiJoinSpecs, existsRegistry,
                cacheCandidate, stampTable, stampVersion, stampGeneration, stampExtensions)
            : null;

        QueryTicket queryTicket = QueryTicketAdapter.ToQueryTicket(
            boundQuery, ticket, existsRegistry, specs, exclusivePredicateLocks, useCacheHint: !suppressCacheHint,
            newSlot?.RequiredColumns);
        PinSchemaVersions(database, boundQuery.Sources, ticket.TxnState);

        return (boundQuery, queryTicket);
    }

    /// <summary>
    /// Serves a cached bound statement when its stamps still hold, or returns null so the caller
    /// rebinds. The per-execution guards are deliberately NOT skipped on a hit: the table open is
    /// the universal chokepoint that enforces the schema catch-up fence and per-table privileges,
    /// the materialized-view readability guard re-runs, the query ticket (which carries transaction
    /// state and parameter-value analysis) is rebuilt, and the schema version is re-pinned to this
    /// execution's transaction. What a hit skips is only the work that is a pure function of the
    /// AST and the stamped schema: query creation, source binding, name resolution, validation,
    /// and — through the slot's memo — the required-column analysis.
    /// </summary>
    private async ValueTask<(BoundSelectQuery Bound, QueryTicket QueryTicket)?> TryUseCachedBoundQueryAsync(
        DatabaseDescriptor database,
        BoundQuerySlot slot,
        ExecuteSQLTicket ticket,
        bool exclusivePredicateLocks,
        bool suppressCacheHint)
    {
        BoundSelectQuery bound = slot.Bound!;

        TableDescriptor table = await context.TableOpener
            .Open(database, bound.Sources[0].Source.TableName).ConfigureAwait(false);

        // Fail closed on any drift. A replaced descriptor instance (drop/recreate, index DDL,
        // element-state eviction) or a moved schema stamp (ALTER, RENAME, materialized-view
        // refresh) discards the binding wholesale; the caller rebinds and stores a fresh slot.
        if (!ReferenceEquals(table, slot.Table)
            || table.Schema.Version != slot.SchemaVersion
            || table.Schema.ContentsGeneration != slot.ContentsGeneration
            || database.Schema.CallableStamp != slot.ExtensionStamp)
            return null;

        MaterializedViewAccessGuard.RequireReadable(table);

        QueryTicket queryTicket = QueryTicketAdapter.ToQueryTicket(
            bound, ticket, existsSubqueries: null, semiJoinSpecs: null,
            exclusivePredicateLocks, useCacheHint: !suppressCacheHint, slot.RequiredColumns);
        PinSchemaVersions(database, bound.Sources, ticket.TxnState);

        return (bound, queryTicket);
    }

    /// <summary>
    /// Decides, after a full bind, whether the result may be published for reuse. A shape that can
    /// never be cached (a stage rewrote the query, semi-join specs were extracted, EXISTS
    /// subqueries were prepared, or more than one source bound) stores the shared ineligible
    /// marker so later executions skip the analysis. An eligible shape is published only when the
    /// schema stamp read before the pipeline still holds — a stamp that moved means a schema
    /// change raced the bind, and a possibly-torn binding is dropped rather than cached (the next
    /// execution simply tries again) — and while the table descriptor is still the open one.
    /// Freezing the resolver must precede publication: from the
    /// moment another execution can see it, its memo is read-only.
    /// </summary>
    private static BoundQuerySlot? TryStoreBoundQuerySlot(
        DatabaseDescriptor database,
        NodeAst ast,
        SelectQuery createdQuery,
        BoundSelectQuery boundQuery,
        List<SemiJoinSpec> semiJoinSpecs,
        ExistsSubqueryRegistry? existsRegistry,
        bool cacheCandidate,
        TableDescriptor? stampTable,
        int stampVersion,
        long stampGeneration,
        long stampExtensions)
    {
        bool shapeEligible = cacheCandidate
            && ReferenceEquals(boundQuery.Query, createdQuery)
            && semiJoinSpecs.Count == 0
            && existsRegistry is null
            && boundQuery.Sources.Count == 1
            && boundQuery.DerivedSources.Count == 0;

        if (!shapeEligible)
        {
            database.BoundQueries.Store(ast, BoundQuerySlot.Ineligible);
            return null;
        }

        // A descriptor that left the map while the statement bound (index DDL replaces it without a new
        // schema version) can never be served. Its slot would only hold the old table store until the
        // statement runs again.
        if (!ReferenceEquals(boundQuery.Sources[0].Table, stampTable)
            || stampTable!.Schema.Version != stampVersion
            || stampTable.Schema.ContentsGeneration != stampGeneration
            || database.Schema.CallableStamp != stampExtensions
            || !BoundQueryCache.IsOpen(database.TableDescriptors, stampTable))
            return null;

        boundQuery.RowNames.FreezeForSharedReuse();

        BoundQuerySlot slot = new(stampTable, boundQuery, stampVersion, stampGeneration, stampExtensions);
        database.BoundQueries.Store(ast, slot);
        return slot;
    }

    /// <summary>
    /// Opens the row cursor for an already-bound query, choosing the join executor or the
    /// single-table scan the same way the SELECT path does. Callers that consume a query as a row
    /// source must route through here so a multi-source source query is not silently executed as a
    /// single-table scan of its first table.
    /// </summary>
    internal IAsyncEnumerable<QueryResultRow> ExecuteBoundQuery(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket queryTicket,
        CacheMetadataHolder? metaOut = null)
        => bound.IsMultiSource
            ? queryExecutor.ExecuteJoinQuery(database, bound, queryTicket)
            : queryExecutor.Query(database, bound.PrimaryTable, queryTicket, metaOut);

    /// <summary>
    /// Binds the source query of a statement that writes rows (<c>CREATE TABLE … AS SELECT</c>,
    /// <c>INSERT … SELECT</c>, a materialized-view refresh) or that derives columns from a body
    /// (<c>CREATE VIEW</c>), and returns its output schema and an unopened row cursor.
    ///
    /// <para><b>The views are expanded here.</b> Each caller hands over the parsed tree, and this method
    /// replaces each view in it with a derived table over the view's body (<see cref="ExpandViews"/>),
    /// as the SELECT path does. A view that reached the binder would resolve against the table map, where
    /// a view is not, and the table-open path answers that with "is a view and cannot be written to",
    /// although the statement only reads the view.</para>
    ///
    /// <para><paramref name="pinViews"/> is true for a statement that writes rows of a user's
    /// transaction, which pins each view it reads (<see cref="PinViewDefinition"/>). A schema statement
    /// passes false: it holds the DDL lock while it runs, so no view changes under it, and it can change
    /// a view that its own source reads.</para>
    /// </summary>
    internal async Task<SelectRowSource> BuildSelectSourceAsync(
        DatabaseDescriptor database,
        NodeAst sourceAst,
        ExecuteSQLTicket ticket,
        string statementName,
        HLCTimestamp? explicitSnapshot = null,
        bool pinViews = true)
    {
        sourceAst = ExpandViews(database, sourceAst, pinViews ? ticket.TxnState : null, expanded: null);

        // A CREATE TABLE … AS, a view body and a materialized-view refresh reach this method without
        // passing a statement entry point's check, and the entry points cannot count a view's body.
        EnforceTableLimit(sourceAst);

        // CREATE TABLE … AS and INSERT … SELECT reach this method with no entry point that writes out a
        // t.*. A view body has none left (see ViewCreator.BuildDefinitionAsync).
        sourceAst = await ExpandQualifiedStarsAsync(database, sourceAst).ConfigureAwait(false);

        // The expanded source may call a session or clock function that the outer statement never named.
        ticket = StatementScopedValues.Attach(ticket, sourceAst);

        sourceAst = SelectQueryCreator.BindFromlessWhere(sourceAst);

        // A time-travel source reads through its OWN read-only snapshot transaction while the writes
        // keep using the caller's; see PrepareTimeTravelSourceAsync for why that is both possible and
        // safer than the live path. Null when the source carries no AS OF SYSTEM TIME clause.
        (ExecuteSQLTicket sourceTicket, SnapshotHoldLease? lease) =
            await PrepareTimeTravelSourceAsync(database, sourceAst, ticket, statementName, explicitSnapshot).ConfigureAwait(false);

        bool isTimeTravel = lease is not null;

        try
        {
            using AuthorizationContext.PrivilegeSwap _ = AuthorizationContext.WithRequiredPrivilege(Privilege.Select);

            // FROM-less source (SELECT <expressions>): one synthetic row, no scan to plan.
            if (sourceAst.rightAst is null)
            {
                QuerySchemaHolder fromlessSchema = new();
                IAsyncEnumerable<QueryResultRow> fromlessCursor = await ExecuteFromlessSelectAsync(
                    database, sourceAst, sourceTicket, fromlessSchema).ConfigureAwait(false);

                List<NodeAst> fromlessProjections = new();
                FlattenProjectionList(sourceAst.leftAst!, fromlessProjections);

                return new SelectRowSource(fromlessSchema.Schema, fromlessCursor, fromlessProjections, lease);
            }

            (BoundSelectQuery bound, QueryTicket queryTicket) = await BuildBoundQueryAsync(
                database,
                sourceAst,
                sourceTicket,
                // A live source scan is write-driving: the rows it reads decide what is written, so its
                // predicate range locks are exclusive and its reads fold into the commit-time read set.
                // A historical source needs neither — no transaction can alter what was committed at a
                // past timestamp, so there is no phantom to fence and nothing to detect at commit. That
                // also means a large as-of copy does not block concurrent writers on the source range.
                exclusivePredicateLocks: !isTimeTravel,
                suppressCacheHint: true).ConfigureAwait(false);

            // The statement stores the rows it reads now, so a parameter takes the type of its value: a
            // CREATE TABLE … AS SELECT of @p * 1.0 creates a FLOAT64 column. A stored definition (a view
            // body) keeps no value, so it types a parameter as before.
            IReadOnlyList<DerivedColumnSchema> columns = DerivedTableSchemaBuilder.Build(
                bound.Query, bound, StoredDefinitionBind.IsActive ? null : sourceTicket.Parameters);

            return new SelectRowSource(
                columns,
                ExecuteBoundQuery(database, bound, queryTicket),
                bound.Query.Projections.Select(projection => projection.Expression).ToList(),
                lease)
            {
                StaticTypes = ConditionalResultTypes.OutputTypes(bound, columns),
                SetOperation = bound.Query.Source is DerivedTableSource { SetOperation: not null } && bound.DerivedSources.Count == 1
                    ? bound.DerivedSources[0].SetOperation
                    : null,
            };
        }
        catch
        {
            // The lease is owned by the SelectRowSource once one exists; if we fail before returning it,
            // nothing else will ever release it, so do it here rather than leave the MVCC floor pinned
            // until the lease lapses.
            if (lease is not null)
                await lease.DisposeAsync().ConfigureAwait(false);

            throw;
        }
    }

    /// <summary>
    /// Binds a view body and returns its output schema and projections without reading any rows.
    ///
    /// <para>Exists so <c>CREATE VIEW</c> derives a view's columns through exactly the same path that
    /// produces a query's client-facing column metadata and a CTAS target's schema. A view column
    /// therefore always has the type a plain <c>SELECT</c> of that expression would report — a second
    /// derivation would be free to drift from the first, and the drift would only surface as a wrong
    /// type in somebody's client.</para>
    ///
    /// <para>The returned source's cursor is never opened by the caller; disposing it releases the
    /// binding without having scanned anything.</para>
    ///
    /// <para><b>A body with no FROM.</b> The statement path for that form evaluates its projections and
    /// its subqueries at once, which would run the body here. So the body binds over one row, as it does
    /// when a statement reads the view.</para>
    ///
    /// <para><b>No subquery runs.</b> The bind runs inside <see cref="StoredDefinitionBind"/>, so a
    /// subquery of the body binds and gives its declared type, and its rows are not read. A body that
    /// fails on the current rows (a division by zero, a scalar subquery with two rows) is accepted, and
    /// the statement that reads the view fails, as in PostgreSQL.</para>
    /// </summary>
    internal async Task<SelectRowSource> BuildViewSourceAsync(
        DatabaseDescriptor database, NodeAst bodyAst, ExecuteSQLTicket ticket)
    {
        // A view adds no FROM to the outer query, so this check needs no expanded tree;
        // BuildSelectSourceAsync expands the views.
        if (bodyAst.nodeType == NodeType.Select && bodyAst.rightAst is null)
            bodyAst = SelectQueryCreator.WithOneRowSource(bodyAst);

        using (StoredDefinitionBind.Enter())
            return await BuildSelectSourceAsync(database, bodyAst, ticket, "CREATE VIEW", pinViews: false).ConfigureAwait(false);
    }

    /// <summary>
    /// Opens a materialized view's body as a row source pinned to <paramref name="snapshot"/>, with
    /// the revision floor held for as long as the source lives.
    ///
    /// <para>A refresh writes its rows over many transactions, so the pin is what makes the result a
    /// relation that actually existed: reading each chunk at "now" would assemble a table from
    /// several different instants and so from a state the database was never in. Pinning also removes
    /// the need for range locks over the source — history at a past instant cannot gain a phantom —
    /// so a long rebuild does not block writers on the tables it reads.</para>
    /// </summary>
    internal Task<SelectRowSource> BuildMaterializedViewSourceAsync(
        DatabaseDescriptor database, NodeAst bodyAst, ExecuteSQLTicket ticket, HLCTimestamp snapshot)
    {
        // REFRESH reads the stored body with the rights of the user who runs it, for functions as for
        // tables, and the statement itself names none of its calls.
        Auth.RoutineAuthorization.RequireCalls(database, bodyAst);

        return BuildSelectSourceAsync(database, bodyAst, ticket, "REFRESH MATERIALIZED VIEW", snapshot, pinViews: false);
    }

    /// <summary>
    /// Resolves an <c>AS OF SYSTEM TIME</c> source clause into a read-only snapshot transaction the
    /// source query alone will use, and pins Kahuna's revision floor for as long as the copy runs.
    /// Returns the caller's own ticket unchanged, and no hold, when the source is not time-travelling.
    ///
    /// <para>The statement ends up using <b>two</b> transactions: this snapshot one for the read, and
    /// the caller's live one for the writes. That is what makes "recover data as it was" expressible —
    /// and it is safer than the live path, not riskier. History at a past timestamp is immutable, so
    /// the source needs no range locks, contributes no phantoms, and cannot observe this statement's
    /// own writes (the resolver refuses future instants, so the snapshot always precedes them). The
    /// historical reads are deliberately not folded into the write transaction's read set: nothing a
    /// concurrent transaction does can change what was committed before the snapshot.</para>
    ///
    /// <para><b>Retention is the real hazard.</b> Revision GC is age/count based, so a copy reading at
    /// T while the sweeper reclaims past T would produce a silently partial table. The hold prevents
    /// that for the duration of the copy. It cannot resurrect revisions reclaimed <i>before</i> the
    /// hold was taken — Kahuna exposes no way to ask whether a timestamp is still readable — so a
    /// recovery from beyond the retention window can still come back empty. Callers report a
    /// zero-row time-travel copy for that reason.</para>
    /// </summary>
    /// <param name="explicitSnapshot">
    /// A snapshot chosen by the caller rather than written in the statement, used by materialized-view
    /// refresh. Supplying it pins the source exactly as an <c>AS OF SYSTEM TIME</c> clause would —
    /// including dropping the range locks a live source would take — which is what a multi-transaction
    /// rebuild needs and is the whole reason this parameter exists.
    /// </param>
    internal async Task<(ExecuteSQLTicket SourceTicket, SnapshotHoldLease? Lease)> PrepareTimeTravelSourceAsync(
        DatabaseDescriptor database,
        NodeAst sourceAst,
        ExecuteSQLTicket ticket,
        string statementName,
        HLCTimestamp? explicitSnapshot = null)
    {
        if (sourceAst.extendedSeven is null && explicitSnapshot is null)
            return (ticket, null);

        if (context.SharedNode is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "AS OF SYSTEM TIME requires a storage node to resolve the snapshot timestamp.");

        HLCTimestamp now = context.SharedNode.Raft.HybridLogicalClock.SendOrLocalEvent(context.SharedNode.Raft.GetLocalNodeId());
        HLCTimestamp snapshotT = explicitSnapshot
            ?? AsOfSystemTimeResolver.Resolve(sourceAst.extendedSeven!, ticket.Parameters, now);

        IKahuna kahuna = database.Kahuna.Kahuna;
        string holderId = $"{database.Id}-asof-{ObjectIdGenerator.Generate()}";

        // The hold is leased, and the lease is shorter than a large copy. Renewing it — and failing
        // closed when renewal stops being confirmed — is what makes "one pinned snapshot" true for the
        // whole read rather than only for its first few minutes.
        // A refresh has its own lease knob; an AS OF SYSTEM TIME copy still shares the branch one.
        int leaseMs = explicitSnapshot is null
            ? options.BranchSnapshotHoldLeaseMs
            : options.MaterializedViewRefreshHoldLeaseMs;

        SnapshotHoldLease lease = await SnapshotHoldLease.AcquireAsync(
            kahuna, context.Logger, holderId, snapshotT, leaseMs,
            options.SnapshotHoldRetryBudgetMs, statementName)
            .ConfigureAwait(false);

        ExecuteSQLTicket snapshotTicket = new(
            KvTransaction.CreateSnapshotReadOnly(snapshotT),
            ticket.DatabaseName,
            ticket.Sql,
            ticket.Parameters);

        return (snapshotTicket, lease);
    }

    /// <summary>
    /// Executes a FROM-less <c>SELECT &lt;expr, …&gt; [LIMIT n] [OFFSET n]</c>: evaluates each
    /// projection as a scalar expression against a single synthetic (empty) row and returns exactly
    /// one row, subject to LIMIT/OFFSET. Uncorrelated subqueries in a projection (the existence-check
    /// idiom, e.g. <c>SELECT EXISTS(…)</c> / <c>SELECT (SELECT COUNT(*) …) &gt; 0</c>) are
    /// pre-materialized into literals via <see cref="SubqueryRewriter"/> before evaluation. There is
    /// no table, so a projection may not reference columns (a bare identifier surfaces
    /// <see cref="CamusDBErrorCodes.UnknownColumn"/> at evaluation), use <c>*</c>, or aggregate —
    /// those are rejected with a clear <see cref="CamusDBErrorCodes.InvalidInput"/>.
    /// </summary>
    internal async Task<IAsyncEnumerable<QueryResultRow>> ExecuteFromlessSelectAsync(
        DatabaseDescriptor database, NodeAst ast, ExecuteSQLTicket ticket, QuerySchemaHolder? schemaOut = null)
    {
        // Read first, so a LIMIT or OFFSET that is negative or not an integer fails the statement before
        // a sequence value is drawn or a projection is evaluated.
        long offset = EvalRowCount(ast.extendedFour, ticket.Parameters, "OFFSET");
        long limit = ast.extendedThree is null ? long.MaxValue : EvalRowCount(ast.extendedThree, ticket.Parameters, "LIMIT");

        // The binder reads setval's arguments before anything is evaluated, so a subquery in them runs
        // first. The returned tree is the one bound and evaluated below, so the subquery runs once.
        ast = await Functions.SequenceStatementBinder
            .ResolveSetValSubqueriesAsync(database, ast, ticket, subqueryRewriter)
            .ConfigureAwait(false);

        // A FROM-less SELECT produces exactly one row, so each nextval call site draws exactly one
        // value and the reservation is sized by counting the call sites. This is also where setval
        // is applied: it moves a counter, which is an asynchronous call that takes about one block
        // lease to answer and so cannot run from the synchronous evaluator below.
        ticket = await sequenceBinder.BindAsync(
            database,
            ticket,
            ast,
            allowedRegion: ast.leftAst,
            rowCount: 1,
            defaultSequenceIds: null,
            statementKind: "a FROM-less SELECT",
            ticket.CancellationToken,
            regionIsProjectionList: true).ConfigureAwait(false);

        List<NodeAst> projections = new();
        FlattenProjectionList(ast.leftAst!, projections);

        Dictionary<string, ColumnValue> emptyRow = new();
        Dictionary<string, ColumnValue> projected = new(projections.Count, StringComparer.OrdinalIgnoreCase);
        NodeAst[] resolvedProjections = new NodeAst[projections.Count];
        string[] rowKeys = QueryProjectionResolver.GetRowKeys(projections);

        for (int i = 0; i < projections.Count; i++)
        {
            NodeAst projection = projections[i];
            NodeAst valueExpr = projection.nodeType == NodeType.ExprAlias ? projection.leftAst! : projection;

            if (valueExpr.nodeType == NodeType.ExprAllFields)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "SELECT * requires a FROM clause");

            if (QueryExpressionClassifier.IsAggregateProjection(valueExpr)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(valueExpr))
            {
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Aggregate functions require a FROM clause");
            }

            // Pre-materialize any uncorrelated projection subquery (EXISTS / scalar / IN) into a
            // literal so the synchronous evaluator only ever sees literals.
            NodeAst resolved = await subqueryRewriter
                .RewriteExpressionAsync(database, valueExpr, ticket, "the select list")
                .ConfigureAwait(false);

            // No binding runs for a FROM-less SELECT, so the statement checks run here, over its
            // literal inputs, before the expression is evaluated.
            ConditionalResultTypes.Check(resolved, lookup: null, recorder: null);
            ConstantDivisionCheck.Check(valueExpr);

            resolvedProjections[i] = resolved;
            projected[rowKeys[i]] = SQLExecutorBaseCreator.EvalExpr(resolved, emptyRow, ticket.Parameters);
        }

        // The projections above are the whole statement's evaluation, so this is the point at
        // which what was drawn is known. Recorded here rather than at reservation time: a value
        // inside a branch the evaluator skipped was never issued, and currval must not report one.
        Functions.SequenceStatementBinder.RecordDrawnValues(ticket.Parameters, ticket.TxnState);

        if (schemaOut is not null)
            schemaOut.Schema = DerivedTableSchemaBuilder.BuildFromless(projections, projected, resolvedProjections);

        // A single constant row: apply OFFSET (any offset >= 1 skips it) then LIMIT (0 drops it).
        if (offset >= 1 || limit == 0)
            return QueryResultStream.Empty();

        return QueryResultStream.FromRow(new QueryResultRow(new ObjectIdValue(), projected));
    }

    /// <summary>
    /// Executes a peer coordinator's span-scan fragment on this node: verifies the request
    /// resolves to exactly the objects the coordinator planned against (database and table by
    /// immutable id, schema by version, time zone rules by version — any mismatch fails closed
    /// so the coordinator falls back to a local scan), then runs the bounded snapshot scan with
    /// the residual filter evaluated here, yielding surviving rows' raw bytes. Read path only: a zero-identity
    /// snapshot transaction at the coordinator's timestamp, no locks, no session.
    /// </summary>
    public async IAsyncEnumerable<QueryFragmentRow> ExecuteQueryFragment(
        QueryFragmentRequest request,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (request.FormatVersion is < 1 or > QueryFragmentRequest.CurrentFormatVersion)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Unsupported query-fragment format version {request.FormatVersion} (this node reads versions 1 to {QueryFragmentRequest.CurrentFormatVersion})");

        if (string.IsNullOrEmpty(request.FilterJson) && request.AggregatesJson is null && request.Join is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "A row fragment must carry a residual filter; unfiltered spans are scanned by the coordinator");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(request.DatabaseName).ConfigureAwait(false);

        if (!string.Equals(database.Id, request.DatabaseId, StringComparison.Ordinal))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Query fragment database id mismatch: resolved '{database.Id}', coordinator planned '{request.DatabaseId}'");

        // Open through the TableOpener, never the raw descriptor dictionary: descriptors are
        // populated lazily per node on first local use, and the node serving a fragment has
        // often never touched this table (a freshly split span's leader is the common case).
        // The opener loads the descriptor on demand; the raw indexer would throw and silently
        // demote every broadcast probe on this node to the coordinator's local fallback.
        TableDescriptor table = await context.TableOpener.Open(database, request.TableName).ConfigureAwait(false);

        if (!string.Equals(table.Id, request.TableId, StringComparison.Ordinal))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Query fragment table id mismatch: resolved '{table.Id}', coordinator planned '{request.TableId}'");

        if (table.Schema.Version != request.SchemaVersion)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Query fragment schema version mismatch: this node has {table.Schema.Version}, coordinator planned {request.SchemaVersion}");

        // Zone arguments in the filter or aggregates must use the coordinator's zone rules.
        if (request.TimeZoneDataVersion is { } zoneDataVersion
            && !string.Equals(zoneDataVersion, Functions.TimeZoneRules.DataVersion, StringComparison.Ordinal))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Query fragment time zone data mismatch: this node has '{Functions.TimeZoneRules.DataVersion}', coordinator has '{zoneDataVersion}'");

        NodeAst? filter = string.IsNullOrEmpty(request.FilterJson)
            ? null
            : NodeAstWireCodec.Deserialize(request.FilterJson);

        ObjectIdValue? fromRowId = request.FromRowIdHex is null ? null : ObjectId.ToValue(request.FromRowIdHex);
        ObjectIdValue? untilRowId = request.UntilRowIdHex is null ? null : ObjectId.ToValue(request.UntilRowIdHex);

        KvTransaction snapshotTx = KvTransaction.CreateSnapshotReadOnly(
            new HLCTimestamp(request.ReadTsNode, request.ReadTsPhysical, request.ReadTsCounter));

        // The names have the letter case of the statement, so they match the schema without case, as the
        // set of the coordinator does.
        IReadOnlySet<string>? requiredColumns = request.RequiredColumns is { Length: > 0 }
            ? new HashSet<string>(request.RequiredColumns, StringComparer.OrdinalIgnoreCase)
            : null;

        Interlocked.Increment(ref queryExecutor.DistributedMetrics.FragmentsServed);
        long shippedOut = 0;

        try
        {
            if (request.Join is not null)
            {
                await foreach (QueryFragmentRow probeRow in queryExecutor.JoinExecutor.ExecuteFragmentJoinProbe(
                    database, table, request.Join, fromRowId, untilRowId,
                    request.SchemaVersion, requiredColumns, snapshotTx,
                    wantStats: request.WantStats, cancellationToken).ConfigureAwait(false))
                {
                    if (probeRow.Stats is null)
                        shippedOut++;

                    yield return probeRow;
                }

                yield break;
            }

            if (request.AggregatesJson is not null)
            {
                NodeAst[] projections = request.AggregatesJson.Select(NodeAstWireCodec.Deserialize).ToArray();
                NodeAst[]? groupBy = request.GroupByJson?.Select(NodeAstWireCodec.Deserialize).ToArray();

                await foreach (QueryFragmentRow partial in queryExecutor.ExecuteFragmentAggregate(
                    database, table, projections, groupBy, filter, fromRowId, untilRowId,
                    request.SchemaVersion, requiredColumns, snapshotTx, rowNames: null, request.TopK, cancellationToken).ConfigureAwait(false))
                {
                    shippedOut++;
                    yield return partial;
                }

                yield break;
            }

            await foreach (QueryFragmentRow row in queryExecutor.ExecuteFragmentScan(
                database, table, filter!, fromRowId, untilRowId, request.MaxRows, request.MaxSurvivors,
                request.SchemaVersion, requiredColumns, snapshotTx,
                wantStats: request.WantStats, cancellationToken).ConfigureAwait(false))
            {
                // Stats frames are protocol bookkeeping, not shipped data.
                if (row.Stats is null)
                    shippedOut++;

                yield return row;
            }
        }
        finally
        {
            if (shippedOut > 0)
                Interlocked.Add(ref queryExecutor.DistributedMetrics.RowsShippedOut, shippedOut);
        }
    }

    internal static void PinSchemaVersions(
        DatabaseDescriptor database,
        IEnumerable<BoundTableSource> sources,
        KvTransaction tx
    )
    {
        foreach (BoundTableSource source in sources)
            PinSchemaVersion(database, source.Table, tx);
    }

    /// <summary>
    /// Pins what this transaction assumed about a table when it resolved it: the row-layout version,
    /// and — for a writer — the contents generation it is writing into.
    /// </summary>
    /// <remarks>
    /// <para>The two pins answer different questions. The version pin catches a column layout that
    /// changed underneath the transaction. The contents pin catches the whole key-space moving: a
    /// <c>TRUNCATE</c> keeps the relation's id, name and version, so nothing the version pin looks at
    /// would differ, while the rows the transaction addressed are in storage nothing reads any more.
    /// It is a secondary guard behind the durable range fence, not a replacement for it — a check made
    /// here and a commit made later leave a window that only the fence closes.</para>
    ///
    /// <para>The contents pin is taken for read-write transactions only. A reader that bound the old
    /// generation before the cut is entitled to finish against its snapshot, so failing its commit
    /// would turn a legal read into a spurious error.</para>
    /// </remarks>
    /// <summary>
    /// Flattens the left-leaning <c>ExprList</c> tree a <c>FOR ROW (…)</c> clause parses into, in
    /// source order, evaluating each leaf against the statement's bind parameters.
    ///
    /// <para>The clause reuses the grammar's ordinary value list, so a leaf may be a literal or a
    /// placeholder — which is what lets <c>FOR ROW (@id)</c> be prepared. A single value parses to
    /// the leaf directly rather than to a one-element list, so the non-list case is not a special
    /// case to guard but the base of the recursion.</para>
    /// </summary>
    private static void CollectForRowValues(
        NodeAst? node,
        Dictionary<string, ColumnValue>? parameters,
        List<ColumnValue> values)
    {
        if (node is null)
            return;

        if (node.nodeType == NodeType.ExprList)
        {
            CollectForRowValues(node.leftAst, parameters, values);
            CollectForRowValues(node.rightAst, parameters, values);
            return;
        }

        values.Add(SqlExecutor.EvalExpr(node, EmptyRow, parameters));
    }

    /// <summary>
    /// The row a <c>FOR ROW</c> value is evaluated against. There is no row: the clause admits
    /// literals and placeholders only, and an identifier leaf resolves to nothing here so it fails
    /// the value coercion with the same error any other unusable value gets.
    /// </summary>
    private static readonly Dictionary<string, ColumnValue> EmptyRow = new();

    /// <summary>
    /// <see cref="PinSchemaVersion"/> for a statement that writes <paramref name="table"/>, plus the
    /// write-shape pin: the commit is refused when the table gained an index or a constraint after
    /// <paramref name="writeShapeEpoch"/>, because the statement staged its writes without it.
    ///
    /// <para><b>The caller reads <paramref name="writeShapeEpoch"/> from
    /// <c>database.WriteShape.Current</c> before it opens the table</b>, never after. An epoch read
    /// after the open could be newer than the descriptor the statement plans with, and the pin would
    /// then vouch for writes that lack the new index entry. See <see cref="Catalogs.WriteShapeClock"/>.
    /// </para>
    ///
    /// <para>Only the write statements of a user take this pin. A read does not: an index or a
    /// constraint added later cannot make a read wrong. The backfill and the validation pass do not
    /// either: they are the work that the pin protects.</para>
    /// </summary>
    internal static void PinForWrite(DatabaseDescriptor database, TableDescriptor table, KvTransaction tx, long writeShapeEpoch)
    {
        PinSchemaVersion(database, table, tx);

        tx.PinWriteShape(table.Schema, writeShapeEpoch);

        // The statement opened the table under a valid schema lease. The commit checks that the node
        // held it without a gap since.
        tx.PinSchemaLease(database.SchemaLease.Epoch);
    }

    internal static void PinSchemaVersion(DatabaseDescriptor database, TableDescriptor table, KvTransaction tx)
    {
        Catalogs.Editions.EditionScope.RequireEditionOfStatement(database, table, tx);
        RequireSnapshotAtOrAfterFork(database, table, tx);
        RequireSnapshotWithinContentsGeneration(table, tx);

        string resource = $"{database.Id}/{table.Id}";
        tx.PinSchemaVersion(
            resource,
            table.Schema.Version,
            () => CatalogSchemaOf(database, table).Version,
            () => FindCatalogSchema(database, table) is not null
        );

        if (tx.TransactionMode != CamusTransactionMode.ReadWrite)
            return;

        string pinnedStorageId = table.Schema.EffectiveStorageId;
        tx.PinSchemaVersion(
            $"{resource}#contents",
            table.Schema.ContentsGeneration,
            () => CatalogSchemaOf(database, table).ContentsGeneration,
            () => string.Equals(CatalogSchemaOf(database, table).EffectiveStorageId, pinnedStorageId, StringComparison.Ordinal)
        );
    }

    /// <summary>
    /// Pins the definition of a view that a statement of <paramref name="tx"/> read: the first schema
    /// statement of the transaction, and its commit, are refused with
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/> when the view was replaced, renamed, dropped
    /// or otherwise changed since (<see cref="ViewSchema.Generation"/> moved, or the name holds another
    /// view). A view expands into a derived table before the statement binds, so the table pins of the
    /// statement cover the tables under the view and nothing covers the view itself. Without this pin a
    /// transaction that reads a view and then replaces it writes its new body over a change that
    /// another transaction committed in between.
    ///
    /// <para>The pin reads the shared schema, where a change shows only once it is committed. It is not
    /// taken by a transaction that has already changed the schema: such a transaction holds the DDL
    /// lock, its statements and its commit are refused when the shared schema moved from the base of
    /// its private copy, and its own changes of a view must not refuse it. A pin taken before the
    /// first schema statement stays valid across the transaction's own change of the view for the
    /// same reason: the shared schema shows that change only after the commit.</para>
    ///
    /// <para>Taken only with transactional DDL on. With it off a schema statement inside a transaction
    /// commits apart from it, and the pin would refuse the transaction for its own change.</para>
    ///
    /// <para>A sequence or a function that a statement resolves is not pinned.</para>
    /// </summary>
    internal static void PinViewDefinition(DatabaseDescriptor database, ViewSchema view, KvTransaction tx)
    {
        if (!database.Options.TransactionalDdlEnabled || tx.SchemaChanges is not null)
            return;

        if (view.Id is not { } viewId || view.Name is not { } viewName)
            return;

        tx.PinSchemaVersion(
            $"{database.Id}/view:{viewId}",
            view.Generation,
            () => SharedViewOf(database, viewName, viewId)?.Generation ?? -1,
            () => SharedViewOf(database, viewName, viewId) is not null
        );
    }

    /// <summary>
    /// The view of this id in the shared schema, or null when it is gone. The name is tried first. A view
    /// is found by id when the name holds none or another one: a statement bound to the previous schema
    /// edition reads a view under the name that edition gives it, and the shared schema holds the view
    /// under its new name. A rename outside an edition still refuses the pin, because the rename moves
    /// <see cref="ViewSchema.Generation"/>.
    /// </summary>
    private static ViewSchema? SharedViewOf(DatabaseDescriptor database, string viewName, string viewId)
    {
        Schema shared = database.SharedSchema;

        if (shared.Views.TryGetValue(viewName, out ViewSchema? current) && string.Equals(current.Id, viewId, StringComparison.Ordinal))
            return current;

        return shared.TryGetRelationNameById(viewId, out string? name)
            && shared.Views.TryGetValue(name, out ViewSchema? byId)
            && string.Equals(byId.Id, viewId, StringComparison.Ordinal)
                ? byId
                : null;
    }

    /// <summary>
    /// The schema object the catalog holds now for the relation <paramref name="table"/> was opened on:
    /// the table of the same name and id. A pin reads its current values from this object, never from
    /// the one the descriptor captured.
    ///
    /// <para>A single schema statement changes the captured object in place, so both objects are the
    /// same one. The publish of a change set installs a new object for each table it changes
    /// (<see cref="Catalogs.Apply.ChangeSetDeltaApplier.ApplyPublish"/>), and the captured object keeps
    /// the version it had: a pin that read it would let a transaction commit, or open its private
    /// schema, on a layout that another transaction changed after it read the table.</para>
    ///
    /// <para>Inside a statement or a commit of a transaction that changed the schema,
    /// <see cref="DatabaseDescriptor.Schema"/> is its private schema, so a pin taken on a table that the
    /// transaction created or changed reads the private object. Returns the captured object when the
    /// catalog holds no such relation under that name; the validity check of the version pin reports
    /// that case.</para>
    /// </summary>
    private static TableSchema CatalogSchemaOf(DatabaseDescriptor database, TableDescriptor table) =>
        FindCatalogSchema(database, table) ?? table.Schema;

    /// <summary>
    /// The relation of <paramref name="table"/> in the catalog that the checking flow reads, found by its id.
    /// A pin checks the relation by id and not by name: a rename changes no stored format (rows and index
    /// entries are keyed by the storage id), and a statement bound to one schema edition can commit in a flow
    /// that reads another edition, where the same relation has another name.
    /// </summary>
    private static TableSchema? FindCatalogSchema(DatabaseDescriptor database, TableDescriptor table)
    {
        Schema schema = database.Schema;

        if (schema.Tables.TryGetValue(table.Name, out TableSchema? named) && named.Id == table.Id)
            return named;

        return table.Id is { } id && schema.TryGetRelationNameById(id, out string? name)
            && schema.Tables.TryGetValue(name, out TableSchema? current) && current.Id == id
                ? current
                : null;
    }

    /// <summary>
    /// Refuses a read pinned to a point in time before the table's current contents generation began.
    /// </summary>
    /// <remarks>
    /// <para>Placed on the binding path, and called from <see cref="PinSchemaVersion"/> so it cannot be
    /// forgotten: every statement shape that reads a relation — a point read, a scan, each side of a
    /// join, a subquery, a cached bound plan — resolves it through here. A per-statement copy of the
    /// check would be one statement short sooner or later.</para>
    ///
    /// <para>The alternative is worse than an error. A <c>TRUNCATE</c> moves the rows into a key-space
    /// the live schema cannot name any more, so a snapshot from before the cut would scan the new,
    /// empty generation and answer "no rows" — indistinguishable from a correct empty answer for a
    /// point in time when the table was full.</para>
    ///
    /// <para>Equality passes: the cut is the instant the new generation became valid, so a read exactly
    /// at it correctly observes the new, empty contents. After several truncates only the latest cut is
    /// known, so every snapshot before it is refused — conservative, and honest about what the engine
    /// can still locate.</para>
    /// </remarks>
    private static void RequireSnapshotWithinContentsGeneration(TableDescriptor table, KvTransaction tx)
    {
        if (table.Schema.ContentsValidFrom is not { } cut)
            return;

        HLCTimestamp snapshot = tx.ReadTimestamp;
        if (snapshot.IsNull() || snapshot == HLCTimestamp.Zero || snapshot >= cut)
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.SnapshotPrecedesContentsGeneration,
            $"Cannot read table '{table.Name}' AS OF SYSTEM TIME {snapshot}: its contents were replaced at " +
            $"{cut}, and the rows it held before that point are no longer reachable through this table. " +
            "Read at or after that timestamp, or recover the retired contents with CREATE TABLE … RELINK TO.");
    }

    /// <summary>
    /// Refuses a read of a branch database at a snapshot older than the fork of the branch.
    /// </summary>
    /// <remarks>
    /// <para>A branch reads its own keys at the snapshot and each ancestor level at the fork timestamp
    /// of that level (<see cref="KvTableStore"/>). The branch holds no key from before its fork. A
    /// snapshot before the fork therefore finds nothing at the branch level and returns the ancestor
    /// rows as of the fork, which is a later point than the one the statement named. A recovery copy
    /// (<c>INSERT … SELECT … AS OF SYSTEM TIME</c>) would then write the wrong rows with no error.</para>
    ///
    /// <para><c>Ancestors[0]</c> is the immediate parent, and its fork is the newest of the chain, so
    /// one comparison covers every ancestor level.</para>
    ///
    /// <para>Equality passes: at the fork instant the branch equals its source. A transaction with no
    /// fixed snapshot reads the latest state and is not checked. A snapshot that the server picks on
    /// this node is newer than the fork, because <see cref="DatabaseOpener"/> moves the local clock
    /// past the fork when it loads the branch. A snapshot can be older only when the statement named
    /// it (<c>AS OF SYSTEM TIME</c>), or when its transaction began before this node loaded the
    /// branch. The refusal is correct for the two cases: the branch did not exist at that point.</para>
    ///
    /// <para>Called from <see cref="PinSchemaVersion"/> for the same reason as
    /// <see cref="RequireSnapshotWithinContentsGeneration"/>: every statement shape that reads a
    /// relation resolves it through there.</para>
    /// </remarks>
    private static void RequireSnapshotAtOrAfterFork(DatabaseDescriptor database, TableDescriptor table, KvTransaction tx)
    {
        if (database.Ancestors.Count == 0)
            return;

        HLCTimestamp snapshot = tx.ReadTimestamp;
        if (snapshot.IsNull() || snapshot == HLCTimestamp.Zero)
            return;

        HLCTimestamp fork = database.Ancestors[0].ForkTimestamp;
        if (snapshot >= fork)
            return;

        string forkUtc = DateTimeOffset.FromUnixTimeMilliseconds(fork.L).UtcDateTime
            .ToString("yyyy-MM-ddTHH:mm:ss.fff'Z'", System.Globalization.CultureInfo.InvariantCulture);

        throw new CamusDBException(
            CamusDBErrorCodes.SnapshotPrecedesBranchFork,
            $"Cannot read table '{table.Name}' at the snapshot {snapshot}: database '{database.Name}' is a branch " +
            $"forked at {fork} ({forkUtc}), and it has no state before its fork. Read at or after the fork, or run " +
            $"the read in the source database at that time (SHOW ANCESTORS FROM {database.Name} lists it).");
    }

    /// <summary>
    /// Walks a WHERE-clause predicate AST looking for an IN/NOT IN/scalar subquery node whose
    /// inner SELECT carries a <c>{cache=name}</c> table-reference hint.
    /// Returns the first such <see cref="CacheHintOptions"/> found, or <c>null</c> if none.
    ///
    /// <para>Used to detect the "inner subquery hint" case, where the outer SELECT has no
    /// cache hint but a subquery in its WHERE clause does. SubqueryRewriter executes such
    /// subqueries live and silently discards the inner hint; calling this method before
    /// SubqueryRewriter runs lets <c>ExecuteSQLQuery</c> surface an explicit
    /// <see cref="QueryCacheBypassReason.InnerHint"/> bypass in the response metadata.</para>
    ///
    /// <para><b>Scope limitation:</b> this walks only the WHERE-clause predicate. A
    /// <c>{cache=name}</c> hint on a subquery in the projection list, a FROM-derived table,
    /// or a HAVING clause is <em>not</em> detected here and still produces a silent bypass
    /// (the hint is discarded by SubqueryRewriter with no <c>InnerHint</c> metadata). WHERE is
    /// the common case and the one the surfacing contract currently covers; extend this walk
    /// if inner hints in those other positions need to be surfaced too.</para>
    /// </summary>
    /// <summary>True when one select-list expression holds a subquery of any kind.</summary>
    private static bool ProjectionsContainSubquery(IReadOnlyList<ProjectionItem> projections)
    {
        for (int i = 0; i < projections.Count; i++)
        {
            if (QueryTicketAdapter.ContainsSubquery(projections[i].Expression))
                return true;
        }

        return false;
    }

    internal static CacheHintOptions? FindInnerSubqueryCacheHint(NodeAst? node)
    {
        if (node is null)
            return null;

        // ExprInSubquery / ExprNotInSubquery: rightAst is the inner SELECT.
        // ExprScalarSubquery: leftAst is the inner SELECT.
        NodeAst? subSelect = node.nodeType switch
        {
            NodeType.ExprInSubquery or NodeType.ExprNotInSubquery => node.rightAst,
            NodeType.ExprScalarSubquery                           => node.leftAst,
            _                                                     => null,
        };

        if (subSelect is not null)
        {
            SelectQuery inner = new SelectQueryCreator().CreateSelectQuery(subSelect);
            if (inner.CacheHint is not null)
                return inner.CacheHint;
        }

        return FindInnerSubqueryCacheHint(node.leftAst)
            ?? FindInnerSubqueryCacheHint(node.rightAst);
    }

    /// <summary>
    /// Names this process for the <c>node</c> column of <c>SHOW ENGINE STATS</c>, so output pasted into
    /// an issue says which node produced it. This is the Raft endpoint, the identity peers use. An
    /// engine built without a shared node (some tests) has no endpoint and reports an empty label.
    /// </summary>
    internal string LocalNodeLabel()
    {
        try
        {
            return context.SharedNode?.Raft.GetLocalEndpoint() ?? "";
        }
        catch (Exception)
        {
            // A node still starting up (or already torn down) has no endpoint to give. Reporting the
            // metrics without a label beats failing an introspection statement.
            return "";
        }
    }

    /// <summary>
    /// Selects the grants among <paramref name="grants"/> that are on a routine that was dropped. <c>SHOW GRANTS</c>
    /// lists them, so that its rows agree with the count of <c>SHOW USERS</c>, but marks them, so that nobody
    /// restores them on a new routine of the same name. Each database that a routine grant names is opened once.
    /// </summary>
    private async Task<Func<GrantRecord, bool>> DroppedRoutineGrantsAsync(IEnumerable<GrantRecord> grants)
    {
        HashSet<string> databaseIds = new(StringComparer.Ordinal);

        foreach (GrantRecord grant in grants)
        {
            if (GrantScope.IsRoutine(grant.Scope.Kind))
                databaseIds.Add(grant.Scope.DatabaseId);
        }

        if (databaseIds.Count == 0)
            return static _ => false;

        IReadOnlyDictionary<string, Schema> schemas = await context.DatabaseOpener.SchemasByIdAsync(databaseIds).ConfigureAwait(false);
        return grant => StatementAuthorizer.IsDroppedRoutineGrant(grant, schemas);
    }

    internal static string? UnquoteLikePattern(string? raw)
        => raw is null ? null : SqlStringLiteral.Decode(raw);

    /// <summary>Flattens the left-recursive <see cref="NodeType.IdentifierList"/> projection chain into order.</summary>
    internal static void FlattenProjectionList(NodeAst ast, List<NodeAst> projections)
    {
        if (ast.nodeType == NodeType.IdentifierList)
        {
            if (ast.leftAst is not null)
                FlattenProjectionList(ast.leftAst, projections);
            if (ast.rightAst is not null)
                FlattenProjectionList(ast.rightAst, projections);
            return;
        }

        projections.Add(ast);
    }

    /// <summary>
    /// Evaluates a LIMIT/OFFSET count node with <see cref="QueryLimiter.ReadRowCount"/>, which refuses a
    /// value that is negative or not an integer; a null node means "none" and gives 0.
    /// </summary>
    internal static long EvalRowCount(NodeAst? node, Dictionary<string, ColumnValue>? parameters, string clause) =>
        node is null ? 0 : QueryLimiter.ReadRowCount(node, parameters, clause);

}