
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using Kahuna;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Jsonb;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers;

internal sealed class QueryExecutor
{
    private readonly ILogger<ICamusDB> logger;

    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>Configuration of the engine this executor belongs to.</summary>
    internal CamusDBOptions Options => options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot and forwards it to the planners that
    /// captured their own copy at construction. Each query pins the planner's snapshot once when
    /// it plans, so an in-flight query keeps the configuration it started with and the new value
    /// takes effect for the next query.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next)
    {
        options = next;
        queryPlanner.ApplyOptions(next);
        queryJoinExecutor.ApplyOptions(next);

        // The plan cache latched its cap at construction; re-cap it (trimming immediately when the
        // cap shrank) so a runtime change bounds memory now, not only on future inserts.
        PlanCache.SetMaxEntries(next.PlanCacheMaxEntries);
    }

    private readonly QueryPlanner queryPlanner;

    private readonly QueryFilterer queryFilterer = new();

    private readonly QuerySorter querySorter = new();

    private readonly QueryAggregator queryAggregator;

    private readonly QueryProjector queryProjector = new();

    private readonly QueryLimiter queryLimiter = new();

    private readonly QueryDistincter queryDistincter = new();

    private readonly SemiJoinExecutor semiJoinExecutor = new();

    private readonly QueryJoinExecutor queryJoinExecutor;

    private readonly QueryScanner queryScanner;

    internal readonly PlanCache PlanCache;

    /// <summary>
    /// Kahuna instance used by the strict-validation path to probe point and range deps.
    /// Null when running in test contexts that do not inject a shared node; strict validation
    /// fails closed (evicts the entry, serves live rows) when this is null.
    /// </summary>
    private readonly IKahuna? _kahuna;

    /// <summary>Node-to-node fragment channel; null in standalone mode. See <see cref="QueryScanner"/>.</summary>
    private readonly IQueryFragmentTransport? fragmentTransport;

    /// <summary>
    /// Distributed-execution counters for <c>SHOW ENGINE STATS</c>. Owned here because both
    /// roles record into it: the coordinator side (gather dispatch, fallbacks, partial-merge
    /// aggregation, via <see cref="QueryScanner"/> and this class) and the serving side
    /// (peer fragments, via <c>SelectStatementExecutor.ExecuteQueryFragment</c>).
    /// </summary>
    internal DistributedQueryMetrics DistributedMetrics { get; } = new();

    /// <summary>
    /// The count of hash joins that ran as a nested-loop join, for <c>SHOW ENGINE STATS</c>, and the
    /// rate limit of their warning. Owned here so the join operators and the statement that reports
    /// the count use one instance.
    /// </summary>
    internal JoinFallbackMetrics JoinFallbacks { get; } = new();

    public QueryExecutor(ILogger<ICamusDB> logger, CamusDBOptions options, StatisticsManager? stats = null, IKahuna? kahuna = null, IQueryFragmentTransport? fragmentTransport = null)
    {
        this.logger = logger;
        this.options = options;
        _kahuna = kahuna;
        this.fragmentTransport = fragmentTransport;
        PlanCache = new PlanCache(options.PlanCacheMaxEntries);
        queryPlanner = new QueryPlanner(stats, PlanCache, options);
        queryAggregator = new QueryAggregator(stats);
        queryJoinExecutor = new QueryJoinExecutor(this, options, stats, PlanCache, logger, fragmentTransport, DistributedMetrics, JoinFallbacks);
        this.queryScanner = new(logger, fragmentTransport, DistributedMetrics);
    }

    /// <summary>
    /// The join executor, exposed for the fragment-serving path: a broadcast-join probe
    /// fragment executes through the join machinery (hash comparer, row merger, ON predicate
    /// evaluation), not the single-table scan path.
    /// </summary>
    internal QueryJoinExecutor JoinExecutor => queryJoinExecutor;

    /// <summary>
    /// Evaluates an UPDATE or DELETE predicate against a row that the write phase read after it
    /// locked the row. Uses the same filter as the locate scan, so both reads of one row are judged
    /// by one rule. See <see cref="MutationRowRecheck"/>.
    /// </summary>
    /// <summary>
    /// Test-only interleaving hook of <c>SELECT … FOR UPDATE</c>, awaited after the scan chose a page of
    /// candidate rows and before the lock step locks and reads them again. Lets a test commit a change
    /// inside that window, which no external caller can time deterministically. Null (zero-cost) in
    /// production.
    /// </summary>
    internal Func<Task>? TestBeforeRowLockHook;

    internal ValueTask<bool> MeetMutationPredicateAsync(
        NodeAst predicate,
        IReadOnlyDictionary<string, ColumnValue> row,
        QueryTicket locateTicket,
        DatabaseDescriptor database)
        => queryFilterer.MeetWhereAsync(predicate, row, locateTicket, database);

    /// <param name="metaOut">
    /// Optional holder populated with cache resolution metadata after the returned cursor is
    /// fully drained. Pass a <see cref="CacheMetadataHolder"/> instance when the caller needs
    /// to surface cache status in the response envelope; pass <c>null</c> for internal callers
    /// (DML, DDL, subquery) that do not need the metadata.
    /// </param>
    public IAsyncEnumerable<QueryResultRow> Query(DatabaseDescriptor database, TableDescriptor table, QueryTicket ticket, CacheMetadataHolder? metaOut = null)
    {
        QueryPlan plan = queryPlanner.GetPlan(database, table, ticket);

        // Only reads of the current committed state are cache-eligible (IsReadOnly ensures no
        // writes). Two kinds are admitted:
        //
        // 1. Synthetic zero-snapshot reads (TransactionId == Zero): CreateReadOnly() and
        //    CreateSnapshotReadOnly(T), the autocommit SELECT in every routing mode. These have
        //    no Kahuna identity; T is minted from the local clock at begin, so the read sees the
        //    current committed state.
        //
        // 2. Read-only transactions with a live Kahuna identity but no pinned read snapshot
        //    (TransactionId != Zero, ReadTimestamp == Zero): an explicit Read Committed
        //    read-only transaction. Each of its statements reads the latest committed state,
        //    which is what a fenced cache entry holds, so it is equivalent to case 1.
        //
        // Excluded: explicit Serializable RO transactions (TransactionId != Zero AND
        //    ReadTimestamp != Zero), opened via BeginAsync(Serializable, ReadOnly). These
        //    pin a specific read snapshot; serving a cached result from a different snapshot
        //    would violate their isolation guarantee.
        if (ticket.CacheHint is { } hint
                && ticket.TxnState.IsReadOnly
                && (ticket.TxnState.TransactionId == HLCTimestamp.Zero
                    || ticket.TxnState.ReadTimestamp == HLCTimestamp.Zero))
        {
            if (HasVolatileFunction(ticket))
            {
                if (metaOut is not null)
                {
                    metaOut.Status = QueryCacheStatus.Bypass;
                    metaOut.BypassReason = QueryCacheBypassReason.NonDeterministic;
                    metaOut.CacheName = hint.CacheName;
                }
                return ExecuteQueryPlanInternal(plan);
            }

            // A correlated subquery that runs for each row reads a table the entry does not fence:
            // a write to it would leave the stored rows in place.
            if (ticket.ExistsSubqueries is not null)
            {
                if (metaOut is not null)
                {
                    metaOut.Status = QueryCacheStatus.Bypass;
                    metaOut.BypassReason = QueryCacheBypassReason.CorrelatedSubquery;
                    metaOut.CacheName = hint.CacheName;
                }
                return ExecuteQueryPlanInternal(plan);
            }

            if (database.Cache is { } cache)
                return QueryWithCache(database, plan, hint, cache, metaOut);

            // Cache is disabled (database.Cache == null). Report CacheDisabled so the client
            // can distinguish "hint ignored due to config" from a non-hinted query where
            // cacheName is absent entirely.
            if (metaOut is not null)
            {
                metaOut.Status = QueryCacheStatus.Bypass;
                metaOut.BypassReason = QueryCacheBypassReason.CacheDisabled;
                metaOut.CacheName = hint.CacheName;
            }
        }
        else if (ticket.CacheHint is { CacheName: { } txCacheName } && metaOut is not null)
        {
            // The hint was present but the gate rejected the transaction: either a write
            // transaction (IsReadOnly == false) or an explicit Serializable RO transaction
            // with a pinned read snapshot (TransactionId != Zero && ReadTimestamp != Zero).
            // Execute live without caching and surface the bypass so the caller can
            // distinguish "hint seen but ineligible" from "query had no hint at all."
            metaOut.CacheName = txCacheName;
            metaOut.Status = QueryCacheStatus.Bypass;
            metaOut.BypassReason = QueryCacheBypassReason.InTransaction;
        }

        return ExecuteQueryPlanInternal(plan);
    }

    /// <summary>
    /// Executes a cached-read path for autocommit SELECTs with a <c>{cache=name}</c> hint.
    /// Admitted are synthetic zero-snapshot reads (<see cref="KvTransaction.TransactionId"/> ==
    /// <see cref="HLCTimestamp.Zero"/>), the shape of every autocommit SELECT, and read-only
    /// transactions with a live identity but no pinned snapshot
    /// (<see cref="KvTransaction.TransactionId"/> != Zero but <see cref="KvTransaction.ReadTimestamp"/>
    /// == Zero), which read the latest committed state per statement. Excluded are explicit Serializable RO transactions, which have a pinned read
    /// snapshot (<see cref="KvTransaction.ReadTimestamp"/> != Zero); serving them a cached result
    /// from a different snapshot would violate their isolation guarantee.
    ///
    /// <para><b>Single-table only.</b> The generation fence snapshots only the primary table's row
    /// keyspace. Multi-source (join) plans must never be routed here — they require all involved
    /// tables' row keyspaces to be fenced, or a write to a non-primary table would go undetected.
    /// This invariant is enforced by routing <c>IsMultiSource</c> queries to
    /// <c>QueryJoinExecutor.ExecuteJoinQuery</c> before this path is reachable (see
    /// <c>CommandExecutor.ExecuteSQLQuery</c>).</para>
    ///
    /// <para>On a cache hit the stored rows are yielded immediately. On a miss, the real plan
    /// executes while a <see cref="QueryDependencyCollector"/> captures range/schema deps; after the
    /// drain the entry is published through the generation fence (see <see cref="CachePublishGate"/>).
    /// If a write is in-flight for the table's row keyspace the live rows are served without
    /// publishing to avoid a stale-hit window.</para>
    ///
    /// <para><b>Single-flight is a completion notification only.</b> Concurrent callers for the same
    /// fingerprint wait for the owner and then re-run the same probe every other reader runs; they
    /// never receive the owner's materialized rows. Otherwise a write committing between the owner's
    /// publish and its signal would leave a waiter — a query that began after that invalidation —
    /// serving rows older than a committed write, and skipping strict/schema validation while doing
    /// it. A waiter whose re-probe misses simply executes live.</para>
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> QueryWithCache(
        DatabaseDescriptor database,
        QueryPlan plan,
        CacheHintOptions hint,
        IQueryResultCache cache,
        CacheMetadataHolder? metaOut = null,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        // Belt-and-suspenders: the dispatch in CommandExecutor ensures this is never called for
        // multi-source plans, but guard here so a future misrouting fails loudly.
        System.Diagnostics.Debug.Assert(
            plan.Table is not null,
            "QueryWithCache must only be called for single-table plans; join plans bypass the cache.");

        string fingerprint = ResultFingerprintBuilder.Build(
            database.Id, hint.CacheName, plan.QueryShapeId,
            plan.Ticket.Parameters, plan.SchemaDeps, hint,
            database.Schema.CallableStamp);

        // Tracks that a strict entry was found but evicted as stale; live re-execution follows.
        // Used to override the final status to StaleRevalidated rather than Miss.
        bool wasStaleRevalidated = false;

        // ── Cache probe ───────────────────────────────────────────────────────
        // Fetch entry plus its deps, validate them, and return the entry only if it is still
        // serveable. A stale entry is evicted here so the next probe skips re-validation, and the
        // caller falls through to live execution.
        //
        // This runs both on the initial probe and again for a single-flight waiter that the owner
        // woke: a waiter must reach a served entry through exactly this path — same eviction, same
        // strict/schema validation — never through a result object handed over by the owner, which
        // could already have been invalidated by a committed write.
        async ValueTask<CachedQueryResult?> ProbeCacheAsync()
        {
            (CachedQueryResult Result, QueryDependencySet Deps)? hitWithDeps =
                await cache.TryGetWithDepsAsync(database.Id, hint.CacheName, fingerprint, ct).ConfigureAwait(false);

            if (hitWithDeps is not { } hd)
                return null;

            // Strict: validate every dep against current KV state, failing closed when Kahuna is
            // unavailable or the probe limit is exceeded. Non-strict: validate schema deps in-memory,
            // a cheap lock-free check that closes the DDL publish window — an in-flight miss that
            // published after a DROP/ALTER invalidation is caught on the very next probe rather than
            // replayed until TTL.
            bool valid = hd.Result.HintIsStrict
                ? _kahuna is not null
                    && await StrictValidator.ValidateAsync(hd.Result, hd.Deps, database, _kahuna, ct).ConfigureAwait(false)
                : SchemaDepsCurrent(hd.Deps, database);

            if (valid)
                return hd.Result;

            cache.InvalidateEntry(database.Id, hd.Result.CacheName, fingerprint);
            wasStaleRevalidated = true;
            return null;
        }

        CachedQueryResult? hit = await ProbeCacheAsync().ConfigureAwait(false);
        if (hit is not null)
        {
            RecordHitMetadata(hit);
            foreach (QueryResultRow row in hit.Rows)
                yield return row;
            yield break;
        }

        // ── Strict-with-no-snapshot bypass ────────────────────────────────────
        // For strict entries, T_cache must be a real HLC snapshot so that
        // LastModified comparisons are meaningful. CreateReadOnly() uses
        // HLCTimestamp.Zero as the read timestamp — storing a strict entry at Zero
        // would make validation always fail (all rows have LastModified > Zero).
        // Serve live rows without populating the cache in this case.
        bool canPublishStrict = !hint.IsStrict
            || plan.Ticket.TxnState.ReadTimestamp != HLCTimestamp.Zero;

        if (!canPublishStrict)
        {
            if (metaOut is not null)
            {
                metaOut.Status = QueryCacheStatus.Bypass;
                metaOut.CacheName = hint.CacheName;
            }
            await foreach (QueryResultRow row in ExecuteQueryPlanInternal(plan).WithCancellation(ct).ConfigureAwait(false))
                yield return row;
            yield break;
        }

        // ── Single-flight gate ────────────────────────────────────────────────
        // If another concurrent request is already computing this fingerprint, block until it
        // finishes and then take its published entry from the cache — avoiding redundant plan
        // execution under a thundering-herd cold-cache burst. If the wait times out, the owner
        // fails, or the published entry is already gone, fall through and execute independently.
        //
        // The gate is entered BEFORE SnapshotGenerations so a waiter that ends up serving a cached
        // entry never needs to take a generation snapshot. The owner takes the snapshot and executes
        // normally in the code that follows.
        SingleFlightSlot sfSlot = cache.EnterSingleFlight(fingerprint);
        bool isSingleFlightOwner = sfSlot.IsOwner;

        if (!isSingleFlightOwner)
        {
            // We are a waiter. Block until the owner signals completion or the timeout elapses.
            bool ownerPublished = await sfSlot.WaitAsync(
                options.QueryResultCacheSingleFlightWaitMs, ct).ConfigureAwait(false);

            if (ownerPublished)
            {
                // The owner stored an entry — but between its store and this wakeup a write may have
                // committed and evicted it, and this query began after that invalidation. So re-probe
                // the cache rather than trusting the owner's materialized rows: serve only what the
                // probe still finds and validates, and execute live otherwise.
                CachedQueryResult? sfHit = await ProbeCacheAsync().ConfigureAwait(false);

                if (sfHit is not null)
                {
                    RecordHitMetadata(sfHit);
                    foreach (QueryResultRow row in sfHit.Rows)
                        yield return row;
                    yield break;
                }
            }

            // Timeout, owner failure, or an entry that no longer exists: execute independently. We
            // are not the single-flight owner, so we must NOT call ExitSingleFlight. The owner will
            // signal when done.
        }

        // ── Owner liveness guard ──────────────────────────────────────────────
        // The code from here to the inner try/finally (SnapshotGenerations, HasInFlightWrite,
        // runner setup) is in-memory and rarely throws, but if it does and we are the owner,
        // the TCS stays in _inFlight permanently — every future request for this fingerprint
        // becomes a waiter and blocks for SingleFlightWaitMs on a dead TCS. The outer
        // try/finally below is the safety net: ExitSingleFlight is idempotent (the second call
        // from the inner finally is a no-op because _inFlight.Remove returns false), so
        // composing both is always correct.
        try
        {

        // ── Generation snapshot ───────────────────────────────────────────────
        // Snapshots the row keyspace for the single table in the plan. Every INSERT/UPDATE/DELETE
        // on this table bumps this bucket's generation, so the fence catches any concurrent write
        // during the query's execution — including writes that go through a secondary index scan.
        string rowBucket = plan.Table.Store.RowKeySpace;
        string[] keyspaces = [rowBucket];

        CacheGenerationToken token = cache.PublishGate.SnapshotGenerations(keyspaces);
        if (cache.PublishGate.HasInFlightWrite(keyspaces))
        {
            // An in-flight write is detected: serve live rows without caching. If we are the
            // single-flight owner, wake waiters immediately with null so they execute
            // independently rather than blocking until our timeout.
            if (isSingleFlightOwner)
                cache.ExitSingleFlight(fingerprint, published: false);

            if (metaOut is not null)
            {
                metaOut.Status = QueryCacheStatus.Bypass;
                metaOut.BypassReason = QueryCacheBypassReason.InFlightWrite;
                metaOut.CacheName = hint.CacheName;
            }
            await foreach (QueryResultRow row in ExecuteQueryPlanInternal(plan).WithCancellation(ct).ConfigureAwait(false))
                yield return row;
            yield break;
        }

        var depCollector = new QueryDependencyCollector(options);
        plan.DepCollector = depCollector;

        CachedQueryResult pending = new(
            CacheName: hint.CacheName,
            DatabaseId: database.Id,
            Rows: [],
            ResultFingerprint: fingerprint,
            CachedAt: plan.Ticket.TxnState.ReadTimestamp,
            Status: QueryCacheStatus.Miss,
            HintTtlMs: hint.TtlMs,
            HintIsStrict: hint.IsStrict);

        CachedQueryRunner runner = new(cache, pending, token, options, ct);
        runner.DepCollector = depCollector;

        try
        {
            await foreach (QueryResultRow row in runner.DrainAsync(ExecuteQueryPlanInternal(plan)).WithCancellation(ct).ConfigureAwait(false))
                yield return row;
        }
        finally
        {
            (QueryCacheStatus finalStatus, QueryCacheBypassReason finalReason) = await runner.FinalizeAsync().ConfigureAwait(false);

            if (isSingleFlightOwner)
            {
                // Signal waiters: true when an entry was stored, so they re-probe the cache instead
                // of duplicating this execution; false on any failure (generation fence rejected,
                // byte cap exceeded, drain cancelled) so they execute independently. Only the flag
                // crosses over — the rows a waiter serves must come from its own validated probe.
                cache.ExitSingleFlight(fingerprint, published: finalStatus == QueryCacheStatus.Miss);
            }

            if (metaOut is not null)
            {
                // A stale strict hit that required live re-execution maps to StaleRevalidated
                // rather than Miss/EvictedBeforePublish so the caller can distinguish "fresh miss"
                // from "revalidation that could not re-publish". Bypass means the drain itself
                // failed, in which case rows were never served and the revalidation signal is moot.
                metaOut.Status = wasStaleRevalidated && finalStatus != QueryCacheStatus.Bypass
                    ? QueryCacheStatus.StaleRevalidated
                    : finalStatus;
                metaOut.BypassReason = finalReason;
                metaOut.CacheName = hint.CacheName;
            }
        }

        } // end outer try
        finally
        {
            // Safety net: if an exception escaped the inner finally without calling
            // ExitSingleFlight (e.g. a throw in SnapshotGenerations or runner setup), and
            // we are the owner, wake waiters with null so they execute independently.
            // No-op when ExitSingleFlight was already called (idempotent _inFlight.Remove).
            if (isSingleFlightOwner)
                cache.ExitSingleFlight(fingerprint, published: false);
        }

        yield break;

        void RecordHitMetadata(CachedQueryResult served)
        {
            if (metaOut is null)
                return;

            metaOut.Status = QueryCacheStatus.Hit;
            metaOut.CacheName = hint.CacheName;
            metaOut.CachedAtHlc = served.CachedAt;
            metaOut.AgeMs = served.CreatedAtMs == 0
                ? null : Environment.TickCount64 - served.CreatedAtMs;
        }
    }

    /// <summary>
    /// Executes a pre-built <see cref="QueryPlan"/> directly.
    /// Used by EXPLAIN ANALYZE to run a plan that already has <see cref="QueryPlan.CollectRuntimeStats"/> set.
    /// </summary>
    internal IAsyncEnumerable<QueryResultRow> ExecuteQueryPlan(QueryPlan plan)
        => ExecuteQueryPlanInternal(plan);

    /// <summary>
    /// Plans a single-table query without running it, for a caller that reads the plan before it
    /// decides to run it (see <see cref="RememberedRowLocate"/>). Run it with
    /// <see cref="ExecuteQueryPlan"/>, which is what <see cref="Query"/> does with its own plan for a
    /// ticket with no cache hint.
    /// </summary>
    internal QueryPlan PlanQuery(DatabaseDescriptor database, TableDescriptor table, QueryTicket ticket)
        => queryPlanner.GetPlan(database, table, ticket);

    /// <summary>
    /// Executes a pre-built join plan through the join executor. Used by EXPLAIN ANALYZE, which
    /// builds the plan itself (see <see cref="QueryJoinExecutor.ExecuteJoinPlan"/>).
    /// </summary>
    internal IAsyncEnumerable<QueryResultRow> ExecuteJoinPlan(QueryPlan plan)
        => queryJoinExecutor.ExecuteJoinPlan(plan);

    public IAsyncEnumerable<QueryResultRow> ExecuteJoinQuery(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket ticket) =>
        queryJoinExecutor.ExecuteJoinQuery(database, bound, ticket);

    /// <summary>
    /// Builds the plan of a join query before its cursor is opened (see
    /// <see cref="QueryJoinExecutor.PlanJoinQueryAsync"/>); run it with <see cref="ExecuteJoinPlan"/>.
    /// </summary>
    internal Task<QueryPlan> PlanJoinQueryAsync(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket ticket) =>
        queryJoinExecutor.PlanJoinQueryAsync(database, bound, ticket);

    private IAsyncEnumerable<QueryResultRow> ExecuteQueryPlanInternal(QueryPlan plan)
    {
        if (plan.Root is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Query plan root is null");

        bool collectStats = plan.CollectRuntimeStats;
        if (collectStats)
        {
            foreach (PhysicalPlanNode stepNode in plan.StepNodes)
                stepNode.Stats = new();
        }

        IAsyncEnumerable<QueryResultRow> cursor = ExecutePlanNode(plan, plan.Root, collectStats);
        plan.DataCursor = cursor;
        return cursor;
    }

    /// <summary>
    /// Recursively composes the execution cursor for a single-table physical plan subtree.
    /// This walks <see cref="QueryPlan.Root"/> directly (the same tree the join executor and
    /// EXPLAIN consume) instead of the flattened <see cref="QueryPlan.Steps"/> list, so operators
    /// that exist only as tree nodes (e.g. future exchange/gather operators) can execute without
    /// a step-list encoding. <see cref="FilterNode"/> produces no operator of its own: row
    /// filtering runs inside the scan via <see cref="QueryPlan.ExecutionFilter"/>. A
    /// <see cref="SubqueryFilterNode"/> is an operator, because its conjuncts run queries. Join node
    /// types never reach this method — multi-source plans execute through
    /// <see cref="QueryJoinExecutor"/>.
    /// </summary>
    /// <param name="kthThreshold">Set only for the aggregate directly below a bounded sort of a
    /// grouped COUNT top k: the k-th count the sort publishes, which lets the spill aggregation skip a
    /// partition (see <see cref="AggregateTopKThreshold"/>). Made new for each execution.</param>
    private IAsyncEnumerable<QueryResultRow> ExecutePlanNode(QueryPlan plan, PhysicalPlanNode node, bool collectStats, AggregateTopKThreshold? kthThreshold = null)
    {
        // Partial-merge aggregation replaces BOTH the aggregate and its gather input: every
        // span contributes one partial row and the merge projection produces the final answer.
        // Must be decided before the generic input execution below — running the gather here
        // would ship rows the partial path exists to avoid. Falls through to ordinary
        // aggregation when runtime conditions disallow partials: EXPLAIN ANALYZE (stats),
        // dependency collection (result-cache point deps need every scanned row), or a
        // residual filter that cannot be evaluated under the fragment's synthetic ticket.
        if (node is AggregateNode { PartialPlan: not null } partialAggregate
            && (partialAggregate.Input is GatherNode or FilterNode { Input: GatherNode })
            && !collectStats
            && plan.DepCollector is null
            && (plan.ExecutionFilter is null || FragmentFilterShippability.IsShippable(plan.ExecutionFilter)))
        {
            GatherNode partialGather = partialAggregate.Input as GatherNode
                ?? (GatherNode)partialAggregate.Input!.Input!;

            Trace(QueryPlanStepType.Aggregate);
            return ExecuteGatherPartialAggregate(plan, partialAggregate, partialGather, fragmentTransport);
        }

        // Row filtering is evaluated inside the scan leaf (QueryPlan.ExecutionFilter); the
        // filter node contributes no operator, matching the step list which emits no step for it.
        if (node is FilterNode)
        {
            if (node.Input is null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Filter node has no input");

            return ExecutePlanNode(plan, node.Input, collectStats);
        }

        // A bounded sort directly over a grouped COUNT DESC top k shares its k-th count with the
        // aggregate below it. The aggregate uses it only when it spills.
        AggregateTopKThreshold? childThreshold =
            node is SortNode { BoundedLimit: not null, Input: AggregateNode { IsStreamingGroupBy: false, TopK.Order: AggregateTopKOrder.CountDescending } }
                ? new AggregateTopKThreshold()
                : null;

        IAsyncEnumerable<QueryResultRow>? input = node.Input is null ? null : ExecutePlanNode(plan, node.Input, collectStats, childThreshold);

        IAsyncEnumerable<QueryResultRow> cursor;

        switch (node)
        {
            case GatherNode gatherNode:
                // Safe under EXPLAIN ANALYZE: all scan-stat and row-count bookkeeping in the
                // gather happens on the consumer thread (span workers only fetch and decode),
                // so the counters are as accurate as the sequential scan's. Partial
                // aggregation is the one gather mode ANALYZE disables (its branch above
                // requires !collectStats): it replaces instrumented scanning entirely, so
                // ANALYZE reports the row-gather strategy it actually executed.
                Trace(QueryPlanStepType.FullScanFromTableIndex);
                cursor = queryScanner.ScanTableSpansGather(plan, queryFilterer, gatherNode);
                break;

            case TableScanNode tableScan when tableScan.Source == TableScanSource.PrimaryRows:
                Trace(QueryPlanStepType.FullScanFromTableIndex);
                cursor = queryScanner.ScanUsingTableIndex(plan, queryFilterer);
                break;

            case TableScanNode tableScan when tableScan.Source == TableScanSource.ForcedIndex:
                Trace(QueryPlanStepType.FullScanFromIndex);
                cursor = queryScanner.ScanUsingIndex(plan, queryFilterer, tableScan.Index);
                break;

            case IndexLookupNode indexLookup:
                Trace(QueryPlanStepType.QueryFromIndex);
                cursor = QueryUsingIndex(plan, indexLookup.Index, indexLookup.LookupKey, columnValue: null);
                break;

            case IndexRangeScanNode rangeScan:
                Trace(QueryPlanStepType.RangeScanFromIndex);
                cursor = QueryUsingRangeIndex(plan, rangeScan.Index, rangeScan.FromBound, rangeScan.FromInclusive, rangeScan.ToBound, rangeScan.ToInclusive);
                break;

            case IndexInListScanNode inListScan:
                Trace(QueryPlanStepType.InListScanFromIndex);
                cursor = QueryUsingInListIndex(plan, inListScan);
                break;

            case GinIndexScanNode ginScan:
                Trace(QueryPlanStepType.GinScanFromIndex);
                cursor = QueryUsingGinIndex(plan, ginScan);
                break;

            case SortNode sortNode:
                Trace(QueryPlanStepType.SortBy);
                cursor = querySorter.SortResultset(
                    plan.Ticket, RequireInput(input), QueryExecutionContext.For(plan.Database, plan.Ticket), sortNode.BoundedLimit,
                    kthThreshold: childThreshold,
                    database: plan.Database);
                break;

            case AggregateNode aggregateNode:
                Trace(QueryPlanStepType.Aggregate);
                cursor = aggregateNode.IsStreamingGroupBy
                    ? queryAggregator.AggregateStreamingGrouped(plan.Ticket, RequireInput(input), QueryExecutionContext.For(plan.Database, plan.Ticket))
                    : queryAggregator.AggregateResultset(plan.Ticket, RequireInput(input), QueryExecutionContext.For(plan.Database, plan.Ticket),
                        kthThreshold is not null ? aggregateNode.TopK : null, kthThreshold);
                break;

            case HavingFilterNode:
                Trace(QueryPlanStepType.HavingFilter);
                cursor = queryFilterer.FilterHavingResultset(plan.Database, plan.Ticket, RequireInput(input));
                break;

            case DistinctNode distinctNode:
                Trace(QueryPlanStepType.Distinct);
                cursor = distinctNode.IsStreaming
                    ? queryDistincter.StreamingDistinctRows(RequireInput(input))
                    : queryDistincter.DistinctResultset(plan.Ticket, RequireInput(input), QueryExecutionContext.For(plan.Database, plan.Ticket));
                break;

            case ProjectNode:
                Trace(QueryPlanStepType.ReduceToProjections);
                cursor = queryProjector.ProjectResultset(plan.Ticket, RequireInput(input), plan.Database);
                break;

            case LimitNode:
                Trace(QueryPlanStepType.Limit);
                cursor = queryLimiter.LimitResultset(plan.Ticket, RequireInput(input));
                break;

            case LockRowsNode lockRows:
                Trace(QueryPlanStepType.LockRows);
                cursor = QueryRowLocker.LockRowsAsync(plan, this, RequireInput(input), lockRows);
                break;

            case SubqueryFilterNode subqueryFilter:
                Trace(QueryPlanStepType.SubqueryFilter);
                cursor = queryFilterer.FilterRows(plan, RequireInput(input), subqueryFilter.Predicate);
                break;

            case SemiJoinNode semiJoinNode:
                Trace(QueryPlanStepType.SemiJoinProbe);
                cursor = semiJoinExecutor.ExecuteAsync(RequireInput(input), semiJoinNode, plan);
                break;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "Unsupported plan node in single-table execution: " + node.GetType().Name);
        }

        // Stats are initialized only for nodes present in StepNodes, so nodes without a step
        // (filter) are never wrapped — same coverage as the retired step-list walk.
        if (collectStats && node.Stats is not null)
            cursor = PlanNodeCursor.CountAndTime(cursor, node.Stats);

        return cursor;

        void Trace(QueryPlanStepType stepType)
        {
            if (options.QueryTracingEnabled)
                Log.LogExecutingQueryStep(logger, stepType);
        }

        static IAsyncEnumerable<QueryResultRow> RequireInput(IAsyncEnumerable<QueryResultRow>? input)
        {
            if (input is null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Data cursor is null");

            return input;
        }
    }

    /// <summary>
    /// Executes the scan half of a peer's span fragment: a bounded primary-row scan at the
    /// fragment's snapshot timestamp with the residual filter evaluated here, yielding the raw
    /// bytes of surviving rows for the coordinator to re-decode. Runs as a zero-identity
    /// snapshot read — no Kahuna session, no locks (the coordinator holds the range lock for
    /// the whole keyspace) — so nothing here mutates transaction state. Borrowed decode is the
    /// right choice for once-through filter-and-discard rows; the shipped bytes are a copy.
    /// </summary>
    internal async IAsyncEnumerable<QueryFragmentRow> ExecuteFragmentScan(
        DatabaseDescriptor database,
        TableDescriptor table,
        NodeAst filter,
        ObjectIdValue? fromRowId,
        ObjectIdValue? untilRowId,
        long? maxRows,
        long? maxSurvivors,
        int schemaVersion,
        IReadOnlySet<string>? requiredColumns,
        KvTransaction snapshotTx,
        bool wantStats = false,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (maxSurvivors is <= 0)
            yield break;

        QueryTicket ticket = new(
            txnState: snapshotTx,
            databaseName: database.Name,
            tableName: table.Name,
            index: null,
            projection: null,
            where: null,
            filters: null,
            orderBy: null,
            limit: null,
            offset: null,
            parameters: null,
            cancellationToken: cancellationToken);

        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = true,
            BorrowedDecode = true,
        };

        long scanned = 0, survivors = 0;

        // The fragment decodes with requiredColumns and ships the surviving rows' bytes; the coordinator
        // decodes them with the same set, so cells outside it may stay unresolved on the wire.
        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
            snapshotTx,
            maxRows: maxRows,
            cancellationToken: cancellationToken,
            untilRowId: untilRowId,
            fromRowId: fromRowId,
            largeValues: LargeValueFetch.Columns(table.Schema, requiredColumns, schemaVersion)).ConfigureAwait(false))
        {
            if (data.Length == 0)
                continue;

            scanned++;

            QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                table.Schema,
                snapshotTx.TransactionId,
                rowId,
                data,
                database.Options,
                requiredColumns,
                schemaVersion,
                decodeState).ConfigureAwait(false);

            if (await queryFilterer.MeetWhereAsync(filter, row, ticket, database).ConfigureAwait(false))
            {
                yield return new QueryFragmentRow(rowId.ToString(), data.ToArray());

                survivors++;
                if (maxSurvivors is not null && survivors >= maxSurvivors.Value)
                    break;
            }
        }

        // Terminal stats frame, only on request (see QueryFragmentRequest.WantStats): the
        // coordinator's EXPLAIN (ANALYZE) attributes this span's remote scan work from it.
        if (wantStats)
            yield return new QueryFragmentRow(null, null, null, new QueryFragmentScanStats(scanned, survivors));
    }

    /// <summary>
    /// Computes one span's partial aggregates for a peer coordinator: scans the span at the
    /// fragment's snapshot timestamp, applies the (optional) residual filter, feeds the
    /// survivors through the engine's own aggregator with the shipped projections, and streams
    /// each result row (one per group; exactly one for global aggregates) as wire-encoded
    /// cells. Running the real aggregator — not a re-implementation — is what keeps NULL
    /// handling, COUNT-skips-NULLs, and empty-input semantics identical to sequential
    /// execution.
    /// </summary>
    /// <param name="rowNames">The binding of the statement when the coordinator computes one of its own
    /// spans: the expressions then have the names of the statement, and the binding holds their types.
    /// Null on a peer, where the request carried the row keys and the types
    /// (<see cref="NodeAstWireCodec"/>).</param>
    internal async IAsyncEnumerable<QueryFragmentRow> ExecuteFragmentAggregate(
        DatabaseDescriptor database,
        TableDescriptor table,
        IReadOnlyList<NodeAst> aggregateProjections,
        IReadOnlyList<NodeAst>? groupBy,
        NodeAst? filter,
        ObjectIdValue? fromRowId,
        ObjectIdValue? untilRowId,
        int schemaVersion,
        IReadOnlySet<string>? requiredColumns,
        KvTransaction snapshotTx,
        QueryRowNameResolver? rowNames,
        QueryFragmentTopK? topK,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        QueryTicket ticket = new(
            txnState: snapshotTx,
            databaseName: database.Name,
            tableName: table.Name,
            index: null,
            projection: aggregateProjections.ToList(),
            where: null,
            filters: null,
            orderBy: null,
            limit: null,
            offset: null,
            parameters: null,
            groupBy: groupBy?.ToList(),
            rowNameResolver: rowNames,
            cancellationToken: cancellationToken);

        IAsyncEnumerable<QueryResultRow> partialRows = queryAggregator.AggregateResultset(
            ticket,
            ScanSpanRows(database, table, filter, fromRowId, untilRowId, schemaVersion, requiredColumns, snapshotTx, ticket, cancellationToken),
            QueryExecutionContext.For(database, ticket));

        if (topK is null)
        {
            await foreach (QueryResultRow row in partialRows.ConfigureAwait(false))
                yield return new QueryFragmentRow(null, null, EncodeCells(row.Row));

            yield break;
        }

        // A hash aggregation holds every group before it yields the first one, so collecting the
        // partial rows here adds no memory beyond what the aggregation already used.
        List<QueryResultRow> all = [];
        await foreach (QueryResultRow row in partialRows.ConfigureAwait(false))
            all.Add(row);

        foreach (QueryResultRow row in SpanTopKSelector.Select(all, topK.OutputName, topK.Descending, topK.K))
            yield return new QueryFragmentRow(null, null, EncodeCells(row.Row));
    }

    /// <summary>Encodes one value row as the fragment wire cells object (name → wire value).</summary>
    internal static string EncodeCells(IReadOnlyDictionary<string, ColumnValue> row)
    {
        using MemoryStream stream = new();
        using (System.Text.Json.Utf8JsonWriter writer = new(stream))
        {
            writer.WriteStartObject();
            foreach (KeyValuePair<string, ColumnValue> cell in row)
            {
                writer.WritePropertyName(cell.Key);
                ColumnValueWireCodec.Write(writer, cell.Value);
            }
            writer.WriteEndObject();
        }

        return System.Text.Encoding.UTF8.GetString(stream.ToArray());
    }

    /// <summary>
    /// The shared span cursor for fragment execution: bounded snapshot scan, decode, optional
    /// residual filter. Borrowed decode is correct here — rows are consumed once by the filter
    /// and aggregator and never retained beyond the values the aggregate extracts.
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> ScanSpanRows(
        DatabaseDescriptor database,
        TableDescriptor table,
        NodeAst? filter,
        ObjectIdValue? fromRowId,
        ObjectIdValue? untilRowId,
        int schemaVersion,
        IReadOnlySet<string>? requiredColumns,
        KvTransaction snapshotTx,
        QueryTicket ticket,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = true,
            BorrowedDecode = filter is not null,
        };

        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
            snapshotTx,
            cancellationToken: cancellationToken,
            untilRowId: untilRowId,
            fromRowId: fromRowId,
            largeValues: LargeValueFetch.Columns(table.Schema, requiredColumns, schemaVersion)).ConfigureAwait(false))
        {
            if (data.Length == 0)
                continue;

            QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                table.Schema,
                snapshotTx.TransactionId,
                rowId,
                data,
                database.Options,
                requiredColumns,
                schemaVersion,
                decodeState).ConfigureAwait(false);

            if (filter is null || await queryFilterer.MeetWhereAsync(filter, row, ticket, database).ConfigureAwait(false))
                yield return new QueryResultRow(rowId, row);
        }
    }

    /// <summary>
    /// Executes a partial-merge aggregate over a gather: every span contributes its partial
    /// rows (one per group; exactly one for global aggregates) — remote-eligible spans compute
    /// theirs on the span's leader, remaining spans compute locally and sequentially on this
    /// thread — and the final answer is the engine's own aggregator run over all partial rows
    /// with the plan's merge projections, followed by AVG finalization (a typed Float64
    /// division, never a SQL divide — integer division would corrupt integer averages). A
    /// remote failure recomputes that span's partials locally (partials ship atomically at
    /// completion, so there is no mid-stream resume to reconcile).
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ExecuteGatherPartialAggregate(
        QueryPlan plan,
        AggregateNode aggregateNode,
        GatherNode gather,
        IQueryFragmentTransport? fragmentTransport)
    {
        TableDescriptor table = plan.Table;
        DatabaseDescriptor database = plan.Database;
        // The timestamp of the statement, so a remote span reads the view a local span reads.
        HLCTimestamp readTs = plan.Ticket.TxnState.RemoteReadTimestamp;
        PartialAggregatePlan partialPlan = aggregateNode.PartialPlan!;
        NodeAst? filter = plan.ExecutionFilter;

        await table.Store.AcquireRowRangeLockAsync(plan.Ticket.TxnState,
            exclusive: plan.Ticket.ExclusivePredicateLocks,
            cancellationToken: plan.Ticket.CancellationToken).ConfigureAwait(false);

        await plan.Ticket.TxnState.EnsureSessionStartedAsync(CancellationToken.None, table.Store.PlacementGroup).ConfigureAwait(false);

        Interlocked.Increment(ref DistributedMetrics.PartialAggregateGathers);

        QueryRowNameResolver? rowNames = plan.Ticket.RowNameResolver;
        string? filterJson = filter is not null ? NodeAstWireCodec.Serialize(filter, rowNames) : null;
        string[] aggregatesJson = partialPlan.ShipProjections.Select(projection => NodeAstWireCodec.Serialize(projection, rowNames)).ToArray();

        // For MAX DESC, or MIN ASC on a NOT NULL column, with no other aggregate, each span may send
        // only its local top k: the union still holds every group of the global top k with its exact
        // value (AggregateTopK.SpanLocalTopKIsExact has the proof). The SortNode above the merge then
        // keeps the k groups. Every other shape sends every group of every span.
        QueryFragmentTopK? spanTopK = aggregateNode.TopK is { SpanLocalTopKIsExact: true } topK
            ? new QueryFragmentTopK { OutputName = topK.OutputName, Descending = topK.Descending, K = topK.K }
            : null;
        string[]? groupByJson = partialPlan.ShipGroupBy?.Select(key => NodeAstWireCodec.Serialize(key, rowNames)).ToArray();
        string? zoneDataVersion = Functions.TimeZoneRules.DataVersionIfUsedBy(
            [filter, .. partialPlan.ShipProjections, .. partialPlan.ShipGroupBy ?? []]);

        IReadOnlyList<PlacementSpan> spans = gather.Placement.Spans;
        var partialTasks = new Task<List<Dictionary<string, ColumnValue>>>[spans.Count];
        bool readsShared = Catalogs.Editions.EditionScope.ViewFor(database) is null;
        List<(ObjectIdValue? from, ObjectIdValue? until, int index)> localSpans = [];

        // Linked to the request: the workers below already read through this token, so the link
        // stops every span's scan when the client disconnects.
        using CancellationTokenSource cts =
            CancellationTokenSource.CreateLinkedTokenSource(plan.Ticket.CancellationToken);

        for (int i = 0; i < spans.Count; i++)
        {
            PlacementSpan span = spans[i];

            if (!GatherNode.TryParseRowIdBound(span.StartKey, out ObjectIdValue? fromRowId)
                || !GatherNode.TryParseRowIdBound(span.EndKey, out ObjectIdValue? untilRowId))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "Placement span boundary is not a row-id key: " + (span.StartKey ?? span.EndKey));

            // A statement that reads the view of a schema edition computes every span here: the node of a
            // remote span reads its shared schema, where a column of the view can have another name.
            bool remote = fragmentTransport is not null
                && readsShared
                && !span.LeaderIsLocal
                && span.LeaderEndpoint is not null;

            if (remote)
                partialTasks[i] = ComputeRemotePartialsAsync(span, fromRowId, untilRowId);
            else
                localSpans.Add((fromRowId, untilRowId, i));
        }

        try
        {
            // Local spans run sequentially on this thread: filter evaluation shares one
            // filterer, which is not safe to run concurrently.
            foreach ((ObjectIdValue? fromRowId, ObjectIdValue? untilRowId, int index) in localSpans)
                partialTasks[index] = Task.FromResult(await ComputeLocalPartialsAsync(fromRowId, untilRowId).ConfigureAwait(false));

            List<QueryResultRow> partialRows = [];
            for (int i = 0; i < spans.Count; i++)
            {
                foreach (Dictionary<string, ColumnValue> cells in await partialTasks[i].ConfigureAwait(false))
                    partialRows.Add(new QueryResultRow(default, cells));
            }

            QueryTicket mergeTicket = new(
                txnState: plan.Ticket.TxnState,
                databaseName: database.Name,
                tableName: table.Name,
                index: null,
                projection: partialPlan.MergeProjections.ToList(),
                where: null,
                filters: null,
                orderBy: null,
                limit: null,
                offset: null,
                parameters: null,
                groupBy: partialPlan.MergeGroupBy,
                cancellationToken: plan.Ticket.CancellationToken);

            await foreach (QueryResultRow merged in queryAggregator.AggregateResultset(
                mergeTicket, partialRows.ToAsyncEnumerable(), QueryExecutionContext.For(database, plan.Ticket)).ConfigureAwait(false))
            {
                yield return partialPlan.NeedsFinalization ? FinalizePartials(merged, partialPlan) : merged;
            }
        }
        finally
        {
            cts.Cancel();

            foreach (Task<List<Dictionary<string, ColumnValue>>>? task in partialTasks)
            {
                if (task is null || task.IsCompletedSuccessfully)
                    continue;

                try
                {
                    await task.ConfigureAwait(false);
                }
                catch
                {
                    // Abandoned or already-handled span partial.
                }
            }
        }

        async Task<List<Dictionary<string, ColumnValue>>> ComputeRemotePartialsAsync(
            PlacementSpan span, ObjectIdValue? fromRowId, ObjectIdValue? untilRowId)
        {
            Interlocked.Increment(ref DistributedMetrics.FragmentsDispatched);

            try
            {
                QueryFragmentRequest request = new()
                {
                    FormatVersion = QueryFragmentRequest.FormatVersionFor(rowNames),
                    FragmentId = Guid.NewGuid().ToString("n"),
                    DatabaseName = database.Name,
                    DatabaseId = database.Id,
                    TableName = table.Name,
                    TableId = table.Id,
                    SchemaVersion = plan.TableSchemaVersion,
                    FromRowIdHex = fromRowId?.ToString(),
                    UntilRowIdHex = untilRowId?.ToString(),
                    ReadTsNode = readTs.N,
                    ReadTsPhysical = readTs.L,
                    ReadTsCounter = readTs.C,
                    FilterJson = filterJson ?? "",
                    AggregatesJson = aggregatesJson,
                    GroupByJson = groupByJson,
                    TopK = spanTopK,
                    RequiredColumns = plan.ScanRequiredColumns?.ToArray(),
                    StatementTimeoutRemainingMs = StatementDeadline.Current?.RemainingMs,
                    TimeZoneDataVersion = zoneDataVersion,
                };

                List<Dictionary<string, ColumnValue>> partials = [];

                await foreach (QueryFragmentRow row in fragmentTransport!
                    .ExecuteFragmentAsync(span.LeaderEndpoint!, request, cts.Token).ConfigureAwait(false))
                {
                    if (row.CellsJson is null)
                        throw new CamusDBException(
                            CamusDBErrorCodes.InvalidInternalOperation,
                            "Aggregate fragment returned a non-cells frame");

                    partials.Add(ParseCells(row.CellsJson));
                }

                if (partials.Count > 0)
                    Interlocked.Add(ref DistributedMetrics.RowsShippedIn, partials.Count);

                return partials;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                // Partials ship atomically at completion, so a failed remote span simply
                // recomputes locally from scratch — nothing partial was consumed.
                Log.LogRemoteFragmentFellBackToLocal(logger, span.LeaderEndpoint ?? "?", ex.Message);
                database.Kahuna.InvalidatePlacement(table.Store.RowKeySpace);

                Interlocked.Increment(ref DistributedMetrics.FragmentFallbacks);

                return await ComputeLocalPartialsAsync(fromRowId, untilRowId).ConfigureAwait(false);
            }
        }

        async Task<List<Dictionary<string, ColumnValue>>> ComputeLocalPartialsAsync(
            ObjectIdValue? fromRowId, ObjectIdValue? untilRowId)
        {
            List<Dictionary<string, ColumnValue>> partials = [];

            await foreach (QueryFragmentRow partial in ExecuteFragmentAggregate(
                database, table, partialPlan.ShipProjections, partialPlan.ShipGroupBy, filter,
                fromRowId, untilRowId, plan.TableSchemaVersion, plan.ScanRequiredColumns,
                plan.Ticket.TxnState, rowNames, spanTopK, cts.Token).ConfigureAwait(false))
            {
                partials.Add(ParseCells(partial.CellsJson!));
            }

            return partials;
        }

    }

    /// <summary>Decodes a fragment wire cells object (name → wire value) back into a value row.</summary>
    internal static Dictionary<string, ColumnValue> ParseCells(string cellsJson)
    {
        using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(cellsJson);

        Dictionary<string, ColumnValue> cells = new(StringComparer.OrdinalIgnoreCase);
        foreach (System.Text.Json.JsonProperty property in doc.RootElement.EnumerateObject())
            cells[property.Name] = ColumnValueWireCodec.Read(property.Value);

        return cells;
    }

    /// <summary>
    /// Converts each Integer64 SUM's exact NUMERIC total back to Integer64 (see
    /// <see cref="PartialAggregatePlan.IntegerSumOutputs"/>), and replaces each AVG's internal
    /// sum/count pair with the final average (NULL when the count is zero — the aggregator's own
    /// empty-input answer), leaving every other column untouched. The
    /// average has the type the sequential aggregator gives: Float64 for an Integer64 column (its
    /// span sums ship as exact NUMERIC totals, see <see cref="PartialAvgFinalizer.IntegerArgument"/>),
    /// otherwise NUMERIC when the merged sum is NUMERIC (exact division, half away from zero), and
    /// Float64 for the rest. A NUMERIC sum read as a double
    /// would be zero (<see cref="ColumnValue.FloatValue"/> is unused for NUMERIC), so it must never
    /// reach the Float64 arm. Internal so tests can drive it with a merged row: no standalone test
    /// reaches the gather partial-aggregation path that calls it.
    /// </summary>
    internal static QueryResultRow FinalizePartials(QueryResultRow merged, PartialAggregatePlan partialPlan)
    {
        Dictionary<string, ColumnValue> finalized = new(StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, ColumnValue> cell in merged.Row)
            finalized[cell.Key] = cell.Value;

        foreach (string output in partialPlan.IntegerSumOutputs)
        {
            ColumnValue total = finalized[output];

            if (total.Type == ColumnType.Numeric)
                finalized[output] = new ColumnValue(ColumnType.Integer64, IntegerTotalOf(total, "SUM"));
        }

        foreach (PartialAvgFinalizer finalizer in partialPlan.AvgFinalizers)
        {
            ColumnValue sum = finalized[finalizer.SumName];
            ColumnValue count = finalized[finalizer.CountName];

            finalized.Remove(finalizer.SumName);
            finalized.Remove(finalizer.CountName);

            long countValue = count.Type == ColumnType.Integer64 ? count.LongValue : 0;

            finalized[finalizer.OutputName] = countValue == 0 || sum.Type == ColumnType.Null
                ? ColumnValue.Null
                : finalizer.IntegerArgument && sum.Type == ColumnType.Numeric
                    // An exact total of Integer64 values has no fraction, so the division by the
                    // scale is exact, and the result is the single-node (double)total / count.
                    ? new ColumnValue(ColumnType.Float64, (double)(sum.NumericUnscaled / NumericMath.ScaleFactor) / countValue)
                : sum.Type == ColumnType.Numeric
                    ? ColumnValue.FromNumeric(NumericMath.Divide(sum.NumericUnscaled, NumericMath.FromInt64(countValue)))
                    : new ColumnValue(
                        ColumnType.Float64,
                        (sum.Type == ColumnType.Integer64 ? sum.LongValue : sum.FloatValue) / (double)countValue);
        }

        return new QueryResultRow(merged.RowId, finalized);
    }

    /// <summary>
    /// The merged exact total of an Integer64 SUM, shipped as NUMERIC, as an Integer64. The total of
    /// Integer64 values has no fraction, so the division by the scale is exact. A total outside the
    /// int64 range is <see cref="CamusDBErrorCodes.IntegerValueOutOfRange"/>, the error the single-node
    /// SUM gives for the same rows.
    /// </summary>
    private static long IntegerTotalOf(ColumnValue total, string operation)
    {
        Int128 whole = total.NumericUnscaled / NumericMath.ScaleFactor;

        if (whole < long.MinValue || whole > long.MaxValue)
            throw Int64Math.OutOfRange(
                $"{operation} integer overflow: the total {whole.ToString(System.Globalization.CultureInfo.InvariantCulture)} is outside the int64 range");

        return (long)whole;
    }

    private IAsyncEnumerable<QueryResultRow> QueryUsingIndex(
        QueryPlan plan,
        TableIndexSchema? index,
        CompositeColumnValue? lookupKey,
        ColumnValue? columnValue
    )
    {
        if (index is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Couldn't access table's unique index");

        CompositeColumnValue key = lookupKey ?? new CompositeColumnValue(new[] { columnValue! });

        if (columnValue is null && lookupKey is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Invalid lookup key");

        if (index.Type == IndexType.Unique)
            return QueryUsingUniqueIndex(plan, index, key);

        (CompositeColumnValue upperBound, bool toInclusive) = IndexScanSelector.EqualitySeekUpperBound(plan.Table, index, key);

        return QueryUsingRangeIndex(plan, index, key, fromInclusive: true, upperBound, toInclusive);
    }

    private async IAsyncEnumerable<QueryResultRow> QueryUsingUniqueIndex(
        QueryPlan plan,
        TableIndexSchema index,
        CompositeColumnValue lookupKey
    )
    {
        TableDescriptor table = plan.Table;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        QueryDependencyCollector? deps = plan.DepCollector;

        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, plan.TableSchemaVersion, table.Schema.ContentsGeneration);

        // One index read per lookup, whether the row id then comes from the index or from the
        // remembered-row-id cache: the plan chose this index either way.
        CamusDB.Core.Diagnostics.IndexUsageCounters? usage = table.Store.IndexUsage?.BeginRead(index.KvId);

        if (plan.IndexOnly)
        {
            // Covering path: fetch the rowId together with the entry's stored/payload (INCLUDE) tuple
            // in one probe. Key columns come from the lookup key; included columns from the tuple.
            (ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple)? covering =
                await table.Store.LookupUniqueCovering(ticket.TxnState, index.KvId, lookupKey).ConfigureAwait(false);

            if (scanStats is not null)
                scanStats.KvPointLookups++;

            if (covering is null)
                yield break;

            usage?.AddEntriesRead(1);

            QueryScanner.IndexOnlyLayout coveredLayout = QueryScanner.BuildIndexOnlyLayout(plan.TableLayout, plan.ScanRequiredColumns, index);
            ColumnValue[] values = QueryScanner.SynthesizeCoveredValues(coveredLayout, lookupKey, covering.Value.includeTuple.Span);
            QueryRow coveredRow = new(covering.Value.rowId, coveredLayout.Layout, values);
            if (await queryFilterer.MeetPlanFilterAsync(plan, coveredRow).ConfigureAwait(false))
                yield return new(covering.Value.rowId, coveredRow);
            yield break;
        }

        CancellationToken cancellationToken = ticket.CancellationToken;
        IReadOnlySet<string>? requiredColumns = IndexEntryCheck.RequiredColumns(plan.ScanRequiredColumns, index);
        LargeValueFetch? largeValues = LargeValueFetch.Columns(table.Schema, requiredColumns, plan.TableSchemaVersion);

        // A primary-key lookup may remember the row id the key resolved to last time and read the row
        // directly. Only the primary key qualifies: its value cannot change for the life of the row and
        // a row id is never reused, so a remembered id is wrong only when its row is gone, which the row
        // read reports as no row. That answer is never trusted on its own: the lookup then forgets the
        // id and takes the index path, which is authoritative (the key may since have been re-inserted
        // under a new id). Index entries of other unique indexes can move to another row, so they keep
        // the two reads. See UniqueRowIdCache.
        ObjectIdValue? rowId = null;
        string? rememberedKey = null;
        bool rememberable = index.Name == CamusDBConstants.PrimaryKeyInternalName && table.Store.RemembersUniqueRowIds;
        if (rememberable)
        {
            using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.IndexLookup))
            {
                if (table.Store.TryGetCachedUniqueRowId(index.KvId, lookupKey, out ObjectIdValue remembered, out rememberedKey))
                    rowId = remembered;
            }
        }

        if (rowId is null)
        {
            using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.IndexLookup))
                rowId = await table.Store.LookupUnique(ticket.TxnState, index.KvId, lookupKey, cancellationToken).ConfigureAwait(false);

            if (scanStats is not null)
                scanStats.KvPointLookups++;
            if (rememberable)
                CamusDB.Core.Diagnostics.ServerDiagnostics.RecordRowIdCache("miss");
            rememberedKey = null;

            if (rowId is null)
                yield break;
        }

        // A row read Kahuna aborts under contention is recorded on the ticket's sink when the consumer
        // opted in; the scan then ends, and the consumer reports the abort instead of an empty result.
        ReadOnlyMemory<byte>? data;
        using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.RowGet))
            data = await table.Store.GetRow(ticket.TxnState, rowId.Value, cancellationToken, largeValues, ticket.RetryableAborts).ConfigureAwait(false);
        if (ticket.RetryableAborts is { HasAbort: true })
            yield break;

        if (rememberedKey is not null)
        {
            if (data is null || data.Value.Length == 0)
            {
                // The remembered row is gone (deleted here or on another node, or not yet present at this
                // transaction's snapshot). Forget it and resolve the key through the index as usual.
                table.Store.EvictCachedUniqueRowId(rememberedKey);
                CamusDB.Core.Diagnostics.ServerDiagnostics.RecordRowIdCache("stale");

                using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.IndexLookup))
                    rowId = await table.Store.LookupUnique(ticket.TxnState, index.KvId, lookupKey, cancellationToken).ConfigureAwait(false);

                if (scanStats is not null)
                    scanStats.KvPointLookups++;

                if (rowId is null)
                    yield break;

                using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.RowGet))
                    data = await table.Store.GetRow(ticket.TxnState, rowId.Value, cancellationToken, largeValues, ticket.RetryableAborts).ConfigureAwait(false);
                if (ticket.RetryableAborts is { HasAbort: true })
                    yield break;
            }
            else
            {
                CamusDB.Core.Diagnostics.ServerDiagnostics.RecordRowIdCache("hit");
            }
        }

        usage?.AddEntriesRead(1);

        if (data is null || data.Value.Length == 0)
            yield break;

        probe?.AddRowRead();
        if (scanStats is not null)
            scanStats.RowsRead++;

        ObjectIdValue resolvedRowId = rowId.Value;
        deps?.RecordPoint(table.Store.RowPointKey(resolvedRowId));

        // Layout-backed decode (same policy as QueryScanner's scans): the filterer takes the
        // ordinal fast path over a QueryRow, and slot/borrowed backing avoids materializing
        // cells the filter rejects or the projection never reads.
        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = options.SlotBackedDecode || plan.FiltersRows,
            BorrowedDecode = QueryScanner.ShouldUseBorrowedDecode(plan),
        };

        QueryRow row;
        bool meets;
        using (CamusDB.Core.Diagnostics.QueryStageProfile.Measure(CamusDB.Core.Diagnostics.QueryStage.Decode))
        {
            row = await RowEncoder.DecodeToQueryRowAsync(
                table.Schema,
                txId,
                resolvedRowId,
                data.Value,
                options,
                requiredColumns,
                plan.TableSchemaVersion,
                decodeState).ConfigureAwait(false);

            // The entry answered the lookup; the row must still hold the key (see IndexEntryCheck).
            meets = IndexEntryCheck.Confirms(table, index, lookupKey, row, logger)
                && await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false);
        }

        if (meets)
            yield return new(resolvedRowId, row);
    }

    private IAsyncEnumerable<QueryResultRow> QueryUsingRangeIndex(
        QueryPlan plan,
        TableIndexSchema? index,
        CompositeColumnValue? fromBound,
        bool fromInclusive,
        CompositeColumnValue? toBound,
        bool toInclusive)
    {
        if (index is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Couldn't access table's index for range scan");

        bool unique = index.Type == IndexType.Unique;
        return QueryUsingRangeIndexInternal(plan, index, fromBound, fromInclusive, toBound, toInclusive, unique);
    }

    private async IAsyncEnumerable<QueryResultRow> QueryUsingRangeIndexInternal(
        QueryPlan plan,
        TableIndexSchema index,
        CompositeColumnValue? fromBound,
        bool fromInclusive,
        CompositeColumnValue? toBound,
        bool toInclusive,
        bool unique)
    {
        TableDescriptor table = plan.Table;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        ColumnType[] keyTypes = JoinAliasMetadata.GetIndexColumnTypes(table, index, plan.TableLayout);
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        QueryDependencyCollector? deps = plan.DepCollector;
        CancellationToken cancellationToken = ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, plan.TableSchemaVersion, table.Schema.ContentsGeneration);

        // Acquire a range lock scoped to [fromBound, toBound]. Shared for SELECT; Exclusive for
        // UPDATE/DELETE so concurrent Serializable+RW readers cannot enter the mutated sub-range.
        await table.Store.AcquireBoundedIndexRangeLockAsync(
            ticket.TxnState, index.KvId,
            fromBound, fromInclusive, toBound, toInclusive,
            unique, exclusive: plan.Ticket.ExclusivePredicateLocks,
            cancellationToken: cancellationToken,
            keyColumnCount: index.Columns.Length).ConfigureAwait(false);

        if (plan.IndexOnly)
        {
            // Covering path: every needed column is present in the decoded index key or is the
            // primary-key column. Synthesize rows directly from the scan entry; no GetRow call.
            QueryScanner.IndexOnlyLayout covered = QueryScanner.BuildIndexOnlyLayout(plan.TableLayout, plan.ScanRequiredColumns, index);

            await foreach ((CompositeColumnValue decodedKey, ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple) in CamusDB.Core.Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, index.KvId, table.Store.ScanIndex(
                ticket.TxnState,
                index.KvId,
                keyTypes,
                fromBound,
                toBound,
                unique,
                fromInclusive,
                toInclusive,
                maxRows: plan.ScanRowLimit,
                cancellationToken: cancellationToken,
                boundsInIndexOrder: true)))
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                if (scanStats is not null)
                    scanStats.KvScanEntries++;

                ColumnValue[] values = QueryScanner.SynthesizeCoveredValues(covered, decodedKey, includeTuple.Span);
                QueryRow queryRow = new(rowId, covered.Layout, values);

                if (await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                    yield return new(rowId, queryRow);
            }
            yield break;
        }

        // Non-covering path: buffer row ids per page and fetch in one batch call per page.
        // Index order is preserved: the page is filled in scan order and batch results are
        // indexed positionally, so rows are decoded and yielded in scan order. A missing row
        // (null from the batch) is silently skipped — the same contract as the per-entry path.
        // Layout-backed decode with a per-scan plan cache (same policy as QueryScanner's scans):
        // every row at the same stored schema version shares one decode plan, the filterer takes
        // the ordinal fast path over a QueryRow, and slot/borrowed backing avoids materializing
        // cells the filter rejects or the projection never reads.
        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = options.SlotBackedDecode || plan.FiltersRows,
            BorrowedDecode = QueryScanner.ShouldUseBorrowedDecode(plan),
        };
        int batchSize = options.IndexScanFetchBatchSize;
        List<ObjectIdValue> pageBuf = new(batchSize);
        // The entry keys of the page, positionally, so each fetched row is checked against its entry.
        List<CompositeColumnValue> pageKeys = new(batchSize);
        IReadOnlySet<string>? requiredColumns = IndexEntryCheck.RequiredColumns(plan.ScanRequiredColumns, index);
        LargeValueFetch? largeValues = LargeValueFetch.Columns(table.Schema, requiredColumns, plan.TableSchemaVersion);

        async IAsyncEnumerable<QueryResultRow> flushPageAsync(List<ObjectIdValue> page, List<CompositeColumnValue> keys)
        {
            ReadOnlyMemory<byte>?[] batchResult = await table.Store.GetRowsBatchForRead(
                ticket.TxnState, page, cancellationToken, largeValues).ConfigureAwait(false);
            for (int i = 0; i < page.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                ObjectIdValue batchRowId = page[i];
                ReadOnlyMemory<byte>? data = batchResult[i];
                if (data is null || data.Value.Length == 0)
                    continue;
                deps?.RecordPoint(table.Store.RowPointKey(batchRowId));
                probe?.AddRowRead();
                if (scanStats is not null) scanStats.RowsRead++;
                QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                    table.Schema, txId, batchRowId, data.Value,
                    options,
                    requiredColumns, plan.TableSchemaVersion, decodeState).ConfigureAwait(false);
                if (IndexEntryCheck.Confirms(table, index, keys[i], row, logger)
                    && await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false))
                    yield return new(batchRowId, row);
            }
        }

        await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in CamusDB.Core.Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, index.KvId, table.Store.ScanIndex(
            ticket.TxnState,
            index.KvId,
            keyTypes,
            fromBound,
            toBound,
            unique,
            fromInclusive,
            toInclusive,
            maxRows: plan.ScanRowLimit,
            cancellationToken: cancellationToken,
            boundsInIndexOrder: true)))
        {
            cancellationToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            if (scanStats is not null)
                scanStats.KvScanEntries++;

            pageBuf.Add(rowId);
            pageKeys.Add(entryKey);

            if (pageBuf.Count < batchSize)
                continue;

            await foreach (QueryResultRow r in flushPageAsync(pageBuf, pageKeys))
                yield return r;
            pageBuf.Clear();
            pageKeys.Clear();
        }

        if (pageBuf.Count > 0)
            await foreach (QueryResultRow r in flushPageAsync(pageBuf, pageKeys))
                yield return r;
    }

    private IAsyncEnumerable<QueryResultRow> QueryUsingInListIndex(QueryPlan plan, IndexInListScanNode inListNode)
        => QueryUsingInListIndexInternal(plan, inListNode);

    /// <summary>
    /// Executes an IN-list scan by performing one index seek per distinct value and unioning
    /// the results. Duplicate row IDs (repeated values or overlapping non-unique entries)
    /// are suppressed so each matched row is emitted at most once.
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> QueryUsingInListIndexInternal(
        QueryPlan plan,
        IndexInListScanNode inListNode)
    {
        TableDescriptor table = plan.Table;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        TableIndexSchema index = inListNode.Index;
        // isUnique selects the point-lookup arm: the seek key (prefix, value) is the whole key of a
        // unique index. A unique index with key columns after the list column takes the range arm:
        // a point lookup of a partial key finds nothing.
        bool isUnique = inListNode.IsPointLookup;
        bool uniqueEntries = index.Type == IndexType.Unique;
        ColumnType[] keyTypes = JoinAliasMetadata.GetIndexColumnTypes(table, index, plan.TableLayout);
        QueryDependencyCollector? deps = plan.DepCollector;
        CancellationToken cancellationToken = ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, plan.TableSchemaVersion, table.Schema.ContentsGeneration);

        HashSet<ObjectIdValue> seen = new();
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;

        // One index read for the whole IN list; each seek adds the entries it returns.
        CamusDB.Core.Diagnostics.IndexUsageCounters? usage = table.Store.IndexUsage?.BeginRead(index.KvId);
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;

        // Layout-backed decode with a per-scan plan cache shared by every seek in the IN list
        // (same policy as QueryScanner's scans): rows at the same stored schema version share one
        // decode plan, the filterer takes the ordinal fast path over a QueryRow, and slot/borrowed
        // backing avoids materializing cells the filter rejects or the projection never reads.
        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = options.SlotBackedDecode || plan.FiltersRows,
            BorrowedDecode = QueryScanner.ShouldUseBorrowedDecode(plan),
        };
        IReadOnlySet<string>? requiredColumns = IndexEntryCheck.RequiredColumns(plan.ScanRequiredColumns, index);
        LargeValueFetch? largeValues = LargeValueFetch.Columns(table.Schema, requiredColumns, plan.TableSchemaVersion);

        // Predicate locks. A point lookup locks its own key in LookupUnique, present or absent. A
        // range seek locks the range of each value, or one span over all the values when the list
        // is too long for one lock each (see InListSeekLocks). Shared for SELECT; Exclusive for
        // UPDATE/DELETE.
        bool lockEachValue = !isUnique && await InListSeekLocks.BeginAsync(
            table, inListNode, ticket.TxnState,
            plan.Ticket.ExclusivePredicateLocks, cancellationToken).ConfigureAwait(false);

        // One seek per IN value: the check belongs here as well as in the inner loops, so a list
        // of many values whose seeks each return nothing still stops on a cancel.
        foreach (ColumnValue value in inListNode.Values)
        {
            cancellationToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            CompositeColumnValue lookupKey = inListNode.SeekKey(value);

            if (isUnique)
            {
                ObjectIdValue? rowId = await table.Store.LookupUnique(ticket.TxnState, index.KvId, lookupKey, cancellationToken).ConfigureAwait(false);

                if (scanStats is not null)
                    scanStats.KvPointLookups++;

                if (rowId is not null)
                    usage?.AddEntriesRead(1);

                if (rowId is null || !seen.Add(rowId.Value))
                    continue;

                ReadOnlyMemory<byte>? data = await table.Store.GetRow(ticket.TxnState, rowId.Value, cancellationToken, largeValues).ConfigureAwait(false);
                if (data is null || data.Value.Length == 0)
                    continue;

                deps?.RecordPoint(table.Store.RowPointKey(rowId.Value));

                probe?.AddRowRead();
                if (scanStats is not null)
                    scanStats.RowsRead++;

                QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                    table.Schema, txId, rowId.Value, data.Value,
                    options,
                    requiredColumns, plan.TableSchemaVersion, decodeState).ConfigureAwait(false);

                if (IndexEntryCheck.Confirms(table, index, lookupKey, row, logger)
                    && await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false))
                    yield return new(rowId.Value, row);
            }
            else
            {
                // Equality scan over one IN value: every entry whose leading key columns hold the
                // seek key. The helper picks a range that is non-empty in the index's own key order,
                // which a descending column reverses. When key columns follow the list column, the
                // key is a prefix bound, and ScanIndex extends it over those columns.
                (CompositeColumnValue toBound, bool toInclusive) = IndexScanSelector.EqualitySeekUpperBound(table, index, lookupKey);

                if (lockEachValue)
                    await InListSeekLocks.AcquireValueAsync(
                        table, index, lookupKey, toBound, toInclusive, ticket.TxnState,
                        plan.Ticket.ExclusivePredicateLocks, cancellationToken).ConfigureAwait(false);

                await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in CamusDB.Core.Diagnostics.TableIndexUsage.CountInto(usage, table.Store.ScanIndex(
                    ticket.TxnState, index.KvId, keyTypes,
                    lookupKey, toBound, unique: uniqueEntries,
                    fromInclusive: true, toInclusive: toInclusive,
                    maxRows: null, cancellationToken: cancellationToken)).ConfigureAwait(false))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    statementDeadline?.ThrowIfExpired();

                    if (scanStats is not null)
                        scanStats.KvScanEntries++;

                    if (!seen.Add(rowId))
                        continue;

                    ReadOnlyMemory<byte>? data = await table.Store.GetRow(ticket.TxnState, rowId, cancellationToken, largeValues).ConfigureAwait(false);
                    if (data is null || data.Value.Length == 0)
                        continue;

                    deps?.RecordPoint(table.Store.RowPointKey(rowId));

                    probe?.AddRowRead();
                    if (scanStats is not null)
                        scanStats.RowsRead++;

                    QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                        table.Schema, txId, rowId, data.Value,
                        options,
                        requiredColumns, plan.TableSchemaVersion, decodeState).ConfigureAwait(false);

                    if (IndexEntryCheck.Confirms(table, index, entryKey, row, logger)
                        && await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false))
                        yield return new(rowId, row);
                }
            }
        }
    }

    /// <summary>
    /// Executes a GIN scan (<see cref="GinIndexScanNode"/>). Each requirement is one entry scan: an
    /// exact entry reads <c>[entry]</c> inclusive, a prefix reads <c>[prefix, prefix + U+007F)</c>. The row
    /// ids of one group are united; the groups are intersected, so a later group keeps only the ids
    /// the earlier ones kept, and an empty set ends the entry scans. The candidates are then fetched in
    /// row-id order, in batches, and each one is checked against the plan's execution filter, which
    /// holds the full predicate: the entries give a superset.
    ///
    /// <para>Every scanned entry range takes a range lock first (shared for a read, exclusive for a
    /// write's locate phase), as the IN-list scan does. A row that starts to match the predicate later
    /// writes an entry into each group's ranges, so the lock of the first group covers it, even when
    /// the scan stops early on an empty set. The range lock does not cover a change to a row that
    /// keeps its entries, so the candidate rows are fetched with
    /// <see cref="KvTableStore.GetRowsBatchForRead"/>: a Serializable read-write transaction holds a
    /// shared lock on every row it examined, also on a row the recheck drops.</para>
    ///
    /// <para><b>Memory bound.</b> The candidates must all be known before the first row is fetched,
    /// because they are deduplicated and fetched in row-id order. Their count and estimated bytes are
    /// checked against the operator caps (<see cref="CamusDBOptions.SpillEffectiveThreshold"/> and
    /// <see cref="CamusDBOptions.SpillEffectiveThresholdBytes"/>). When a predicate matches more rows
    /// than that, the GIN index does not help it, and the read continues as a table scan instead.
    /// The plan's execution filter holds the full predicate, so the table scan returns the same rows,
    /// and it holds one row in memory at a time. The bound applies also when spill is off, because
    /// this fallback needs no disk.</para>
    /// </summary>
    /// <summary>
    /// The estimated heap bytes of one GIN candidate: the row id and its hash-set entry. The final
    /// sorted array adds a few more bytes per candidate, which this estimate also covers.
    /// </summary>
    private const int GinCandidateBytes = 48;

    private async IAsyncEnumerable<QueryResultRow> QueryUsingGinIndex(QueryPlan plan, GinIndexScanNode ginNode)
    {
        TableDescriptor table = plan.Table;
        QueryTicket ticket = plan.Ticket;
        HLCTimestamp txId = ticket.TxnState.TransactionId;
        TableIndexSchema index = ginNode.Index;
        QueryDependencyCollector? deps = plan.DepCollector;
        CancellationToken cancellationToken = ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, plan.TableSchemaVersion, table.Schema.ContentsGeneration);

        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.IndexUsageCounters? usage = table.Store.IndexUsage?.BeginRead(index.KvId);
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;

        CamusDBOptions statementOptions = QueryExecutionContext.For(plan.Database, ticket).Options;
        long candidateCap = statementOptions.SpillEffectiveThreshold;
        long candidateByteCap = statementOptions.SpillEffectiveThresholdBytes;
        bool overBudget = false;

        HashSet<ObjectIdValue>? candidates = null;

        foreach (IReadOnlyList<JsonbGinEntries.Requirement> group in ginNode.Query.Groups)
        {
            HashSet<ObjectIdValue> groupRows = new();

            foreach (JsonbGinEntries.Requirement requirement in group)
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                CompositeColumnValue fromBound = JsonbGinIndexKeys.Bound(requirement.Text);
                (CompositeColumnValue toBound, bool toInclusive) = requirement.IsPrefix
                    ? (JsonbGinIndexKeys.Bound(requirement.Text + JsonbGinEntries.PrefixUpperBound), false)
                    : (fromBound, true);

                await table.Store.AcquireBoundedIndexRangeLockAsync(
                    ticket.TxnState, index.KvId,
                    fromBound, true,
                    toBound, toInclusive,
                    unique: false, exclusive: ticket.ExclusivePredicateLocks,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                await foreach ((CompositeColumnValue _, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in CamusDB.Core.Diagnostics.TableIndexUsage.CountInto(usage, table.Store.ScanIndex(
                    ticket.TxnState, index.KvId, JsonbGinIndexKeys.KeyTypes,
                    fromBound, toBound, unique: false,
                    fromInclusive: true, toInclusive: toInclusive,
                    maxRows: null, cancellationToken: cancellationToken)).ConfigureAwait(false))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    statementDeadline?.ThrowIfExpired();

                    if (scanStats is not null)
                        scanStats.KvScanEntries++;

                    if ((candidates is null || candidates.Contains(rowId)) && groupRows.Add(rowId))
                    {
                        // The previous group's set and this one are both alive here.
                        long held = groupRows.Count + (candidates?.Count ?? 0L);
                        if (held > candidateCap || held * GinCandidateBytes > candidateByteCap)
                        {
                            overBudget = true;
                            break;
                        }
                    }
                }

                if (overBudget)
                    break;
            }

            if (overBudget)
                break;

            candidates = groupRows;
            if (candidates.Count == 0)
                yield break;
        }

        if (overBudget)
        {
            if (logger.IsEnabled(LogLevel.Debug))
                logger.LogDebug(
                    "GIN scan of index {IndexName} on {TableName} passed the candidate cap; continuing as a table scan",
                    index.Name, table.Name);

            await foreach (QueryResultRow row in queryScanner.ScanUsingTableIndex(plan, queryFilterer).ConfigureAwait(false))
                yield return row;

            yield break;
        }

        if (candidates is null)
            yield break;

        ObjectIdValue[] rowIds = [.. candidates];
        Array.Sort(rowIds);

        RowEncoder.RowDecodeState decodeState = new()
        {
            SlotBackedDecode = options.SlotBackedDecode || plan.FiltersRows,
            BorrowedDecode = QueryScanner.ShouldUseBorrowedDecode(plan),
        };
        IReadOnlySet<string>? requiredColumns = IndexEntryCheck.RequiredColumns(plan.ScanRequiredColumns, index);
        LargeValueFetch? largeValues = LargeValueFetch.Columns(table.Schema, requiredColumns, plan.TableSchemaVersion);
        int batchSize = Math.Max(1, options.IndexScanFetchBatchSize);

        for (int start = 0; start < rowIds.Length; start += batchSize)
        {
            cancellationToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            ArraySegment<ObjectIdValue> page = new(rowIds, start, Math.Min(batchSize, rowIds.Length - start));
            ReadOnlyMemory<byte>?[] batchResult = await table.Store.GetRowsBatchForRead(
                ticket.TxnState, page, cancellationToken, largeValues).ConfigureAwait(false);

            for (int i = 0; i < page.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                ObjectIdValue rowId = page[i];
                ReadOnlyMemory<byte>? data = batchResult[i];
                if (data is null || data.Value.Length == 0)
                    continue;

                deps?.RecordPoint(table.Store.RowPointKey(rowId));
                probe?.AddRowRead();
                if (scanStats is not null)
                    scanStats.RowsRead++;

                QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                    table.Schema, txId, rowId, data.Value,
                    options,
                    requiredColumns, plan.TableSchemaVersion, decodeState).ConfigureAwait(false);

                if (await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false))
                    yield return new(rowId, row);
            }
        }
    }

    public async IAsyncEnumerable<Dictionary<string, ColumnValue>> QueryById(
        DatabaseDescriptor database,
        TableDescriptor table,
        QueryByIdTicket ticket
    )
    {
        if (table.ReadablePrimaryKey is not { } index)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "Table doesn't have a primary key index that a statement can read"
            );
        }

        HLCTimestamp txId = ticket.TxnState.TransactionId;
        ColumnValue columnId = new(ColumnType.Id, ticket.Id);

        CamusDB.Core.Diagnostics.IndexUsageCounters? usage = table.Store.IndexUsage?.BeginRead(index.KvId);

        ObjectIdValue? rowId = await table.Store.LookupUnique(ticket.TxnState, index.KvId, new CompositeColumnValue(new[] { columnId })).ConfigureAwait(false);
        if (rowId is null)
            yield break;

        usage?.AddEntriesRead(1);

        ReadOnlyMemory<byte>? data = await table.Store.GetRow(ticket.TxnState, rowId.Value).ConfigureAwait(false);
        if (data is null || data.Value.Length == 0)
            yield break;

        yield return await RowEncoder.DecodeAsync(
            table.Schema,
            txId,
            rowId.Value,
            data.Value,
            visibilitySchemaVersion: table.Schema.Version).ConfigureAwait(false);
    }

    /// <summary>
    /// Returns <c>true</c> when any projection, WHERE, HAVING, GROUP BY or ORDER BY expression in
    /// <paramref name="ticket"/> contains a call to a volatile scalar function. Such queries
    /// must not be served from or stored in the result cache because repeated executions are
    /// expected to return different rows.
    /// </summary>
    private static bool HasVolatileFunction(QueryTicket ticket)
    {
        if (ticket.Projection is { } projections)
        {
            foreach (NodeAst proj in projections)
            {
                if (ScalarFunctionEvaluator.ContainsVolatileFunction(proj))
                    return true;
            }
        }

        if (ScalarFunctionEvaluator.ContainsVolatileFunction(ticket.Where))
            return true;

        if (ScalarFunctionEvaluator.ContainsVolatileFunction(ticket.Having))
            return true;

        if (ticket.GroupBy is { } groupBy)
        {
            foreach (NodeAst expr in groupBy)
            {
                if (ScalarFunctionEvaluator.ContainsVolatileFunction(expr))
                    return true;
            }
        }

        // ORDER BY random() reorders the same rows on every execution, so serving it from the cache
        // would return one frozen permutation forever.
        if (ticket.OrderBy is { } orderBy)
        {
            foreach (QueryOrderBy clause in orderBy)
            {
                if (ScalarFunctionEvaluator.ContainsVolatileFunction(clause.Expression))
                    return true;
            }
        }

        return false;
    }

    /// <summary>
    /// Returns <c>true</c> if every schema dep in <paramref name="deps"/> still matches the
    /// current in-memory schema of <paramref name="database"/>: the table exists and its
    /// <see cref="TableSchema.Version"/> equals the version recorded at cache time.
    ///
    /// <para><b>This is a concurrency-only defense, not the primary schema fence.</b> The
    /// schema version is already folded into the result fingerprint (see
    /// <c>ResultFingerprintBuilder.Build</c>), and the planner always stamps the fingerprint
    /// from the current live schema version. So in a single-threaded sequence a schema change
    /// yields a different fingerprint — a natural miss — and this method is never reached; and
    /// a fingerprint hit implies the versions already match, so this returns <c>true</c>. It
    /// cannot evict on any non-concurrent path.</para>
    ///
    /// <para>It earns its keep as defense-in-depth for two states the fingerprint fence alone
    /// does not cover. First, a TOCTOU race: a committing DDL can bump the version and run its
    /// <c>InvalidateByTableId</c> in the window <em>after</em> the planner stamped the
    /// fingerprint at the old version and <em>after</em> this probe already fetched the entry,
    /// but before its rows are yielded — re-reading the live version here evicts rather than
    /// serving a snapshot a concurrent commit just invalidated. Second, an entry whose stored
    /// deps and fingerprint disagree (e.g. one that published after its <c>InvalidateByTableId</c>
    /// already fired, so it is absent from the dependency index and a later
    /// <c>InvalidateByTableId</c> cannot find it) — this re-check still catches it on the next
    /// probe. The eviction logic is covered deterministically by
    /// <c>TestQueryResultCacheSchemaFence.SchemaDepsCurrent_StaleDepVersion_EvictsEntryOnHit</c>
    /// (via a test injection seam), and the primary version/id fingerprint fence that makes this
    /// path almost never necessary is covered by the <c>Fingerprint_*</c> tests in the same
    /// fixture.</para>
    /// </summary>
    private static bool SchemaDepsCurrent(QueryDependencySet deps, DatabaseDescriptor database)
    {
        foreach ((string tableId, int expectedVersion, long expectedContents) in deps.SchemaDeps)
        {
            TableSchema? schema = null;
            
            foreach (TableSchema s in database.Schema.Tables.Values)
            {
                if (s.Id == tableId) { schema = s; break; }
            }
            
            if (schema is null)
                return false;  // table was dropped
            
            if (schema.Version != expectedVersion)
                return false;  // schema changed (column add/drop/rename, index add/drop)
            
            if (schema.ContentsGeneration != expectedContents)
                return false;  // a materialized-view refresh replaced the rows these were read from
        }
        return true;
    }
}
