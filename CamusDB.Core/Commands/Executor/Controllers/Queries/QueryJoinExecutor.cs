/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Entry point and dispatcher for multi-source (join) queries. It owns the join operators, routes
/// each physical plan node to the one that executes it, and applies the post-scan pipeline. The
/// strategies themselves live in their own classes: <see cref="NestedLoopJoinOperator"/>,
/// <see cref="IndexNestedLoopJoinOperator"/>, <see cref="HashJoinOperator"/>,
/// <see cref="GraceHashJoinOperator"/>, and <see cref="MergeJoinOperator"/>, all reading their
/// rows through <see cref="JoinLeafScanner"/>.
///
/// <para><b>Cache bypass:</b> join queries deliberately ignore any <c>{cache=name}</c> hint on
/// the ticket. Caching a multi-table result requires the generation fence to snapshot the row
/// keyspace for <em>every</em> table in the plan, not just one. Until that multi-keyspace fence
/// is implemented (deferred), routing join results through
/// <see cref="QueryExecutor.QueryWithCache"/> would silently under-fence the non-primary tables
/// and risk serving a stale result as if it were fresh. The dispatch in
/// <c>CommandExecutor.ExecuteSQLQuery</c> routes <c>IsMultiSource</c> queries here before
/// any cache probe is performed. The scaffolding that the deferred fence will need is kept alive
/// in <see cref="JoinLeafScanner"/>.</para>
/// </summary>
internal sealed class QueryJoinExecutor : IJoinNodeExecutor
{
    private readonly JoinExecutionServices services;

    private readonly PlanCache? planCache;

    private readonly DerivedTableExecutor derivedTableExecutor;

    private readonly JoinLeafScanner leafScanner;

    private readonly NestedLoopJoinOperator nestedLoopJoin;

    private readonly IndexNestedLoopJoinOperator indexNestedLoopJoin;

    private readonly HashJoinOperator hashJoin;

    private readonly MergeJoinOperator mergeJoin;

    private readonly JoinFragmentProbeExecutor fragmentProbe;

    private readonly SemiJoinExecutor semiJoin = new();

    private readonly QueryAggregator queryAggregator = new();

    private readonly QueryLimiter queryLimiter = new();

    private readonly QueryProjector queryProjector = new();

    private readonly QueryDistincter queryDistincter = new();

    /// <summary>
    /// Publishes a new configuration snapshot to every join operator at once. Reference assignment
    /// is atomic and the record itself stays immutable; readers pin the snapshot at the top of an
    /// operation, so an in-flight operation keeps the snapshot it started with and a change takes
    /// effect at the next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => services.Options = next;

    public QueryJoinExecutor(QueryExecutor queryExecutor, CamusDBOptions options, StatisticsManager? stats = null, PlanCache? planCache = null,
        ILogger<ICamusDB>? logger = null, IQueryFragmentTransport? fragmentTransport = null, DistributedQueryMetrics? distributedMetrics = null,
        JoinFallbackMetrics? joinFallbacks = null)
    {
        services = new JoinExecutionServices(options)
        {
            Filterer = new QueryFilterer(),
            Sorter = new QuerySorter(),
            Statistics = stats,
            Logger = logger,
            FragmentTransport = fragmentTransport,
            DistributedMetrics = distributedMetrics,
            JoinFallbacks = joinFallbacks ?? new JoinFallbackMetrics(),
        };

        this.planCache = planCache;

        // Every operator is built once, here. None is allocated per query or per row, and none
        // holds a reference to this facade beyond the IJoinNodeExecutor seam it recurses through.
        derivedTableExecutor = new DerivedTableExecutor(queryExecutor, this);
        leafScanner = new JoinLeafScanner(services, derivedTableExecutor);
        nestedLoopJoin = new NestedLoopJoinOperator(services, this, leafScanner);
        indexNestedLoopJoin = new IndexNestedLoopJoinOperator(services, this);
        mergeJoin = new MergeJoinOperator(services, this, leafScanner);
        fragmentProbe = new JoinFragmentProbeExecutor(services);

        GraceHashJoinOperator graceHashJoin = new(services, this, leafScanner);
        BroadcastJoinPlanner broadcastPlanner = new(services);
        BroadcastHashProbeExecutor broadcastProbe = new(services);

        hashJoin = new HashJoinOperator(
            services, this, leafScanner, nestedLoopJoin, graceHashJoin, broadcastPlanner, broadcastProbe);
    }

    /// <summary>
    /// Executes one node of the join plan. This is the seam the operators recurse through; the
    /// dispatch itself is <see cref="ExecuteJoinTree"/>.
    /// </summary>
    public IAsyncEnumerable<QueryResultRow> ExecuteNode(PhysicalPlanNode node, QueryPlan plan) =>
        ExecuteJoinTree(node, plan);

    /// <summary>
    /// Serves a peer coordinator's broadcast-join probe fragment. Forwards to
    /// <see cref="JoinFragmentProbeExecutor"/>, which is reached through this facade because the
    /// SELECT fragment controller already holds the join executor.
    /// </summary>
    internal IAsyncEnumerable<QueryFragmentRow> ExecuteFragmentJoinProbe(
        DatabaseDescriptor database,
        TableDescriptor table,
        QueryFragmentJoinSpec join,
        ObjectIdValue? fromRowId,
        ObjectIdValue? untilRowId,
        int schemaVersion,
        IReadOnlySet<string>? requiredColumns,
        KvTransaction snapshotTx,
        bool wantStats = false,
        CancellationToken cancellationToken = default) =>
        fragmentProbe.ExecuteFragmentJoinProbe(
            database, table, join, fromRowId, untilRowId, schemaVersion, requiredColumns, snapshotTx, wantStats, cancellationToken);

    /// <summary>
    /// Entry point for multi-source (join) queries. Any <c>{cache=name}</c> hint on
    /// <paramref name="ticket"/> is intentionally not consulted here — see the class summary
    /// for the reason. Cache bypass is enforced at the call site in
    /// <c>CommandExecutor.ExecuteSQLQuery</c> by routing <c>IsMultiSource</c> queries here
    /// rather than through <c>QueryExecutor.Query</c>.
    /// </summary>
    public async IAsyncEnumerable<QueryResultRow> ExecuteJoinQuery(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket ticket)
    {
        QueryPlan plan = await PlanJoinQueryAsync(database, bound, ticket).ConfigureAwait(false);

        await foreach (QueryResultRow row in ExecuteJoinPlan(plan).ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// Builds the plan of a join query: the plan-time lookup of the small dimension leaves first
    /// (<see cref="ResolvePlanTimeLeafKeysAsync"/>), then the planner. The top-level SELECT path
    /// awaits this before it hands out its cursor, so a planning error surfaces where it did before
    /// the lookup existed; <see cref="ExecuteJoinQuery"/> plans on the first read instead, for the
    /// consumers that open the cursor and read it at once.
    /// </summary>
    internal async Task<QueryPlan> PlanJoinQueryAsync(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket ticket)
    {
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys = await ResolvePlanTimeLeafKeysAsync(database, bound, ticket).ConfigureAwait(false);
        JoinQueryPlanner planner = new(services.Statistics, planCache, services.Options);
        return planner.GetPlan(database, bound, ticket, leafKeys);
    }

    /// <summary>
    /// The rows that the filters of small dimension leaves keep, read under the query's own
    /// transaction (<see cref="PlanTimeLeafLookup"/>), for the planner; null when no leaf
    /// qualifies. EXPLAIN calls this too, so the plan it shows is the plan the statement runs.
    /// </summary>
    internal Task<IReadOnlyDictionary<string, PlanTimeLeafKeys>?> ResolvePlanTimeLeafKeysAsync(
        DatabaseDescriptor database,
        BoundSelectQuery bound,
        QueryTicket ticket)
    {
        if (!bound.IsMultiSource || services.Statistics is null || services.Options.StatsPlanTimeLookupMaxRows <= 0)
            return Task.FromResult<IReadOnlyDictionary<string, PlanTimeLeafKeys>?>(null);

        JoinPredicatePushdown.Result pushdown = JoinPredicatePushdown.Analyze(bound, ticket.Where);
        return PlanTimeLeafLookup.ResolveAsync(database, bound, ticket, pushdown, services.Statistics, services.Filterer, services.Options);
    }

    /// <summary>
    /// Runs a join plan that is already built: the join tree, the filter that runs after the last
    /// join, and the post-scan pipeline (grouping, ordering, projection, limit).
    ///
    /// <para>EXPLAIN (ANALYZE) enters here rather than through <see cref="ExecuteJoinQuery"/>, for two
    /// reasons. It must build the plan before it returns its cursor, because resolving the tables
    /// is where the caller's privileges are checked (see <c>ExplainExecutor.ExplainQueryAsync</c>);
    /// and the counters it reads afterward live on the nodes of that one plan. When
    /// <see cref="QueryPlan.CollectRuntimeStats"/> is set, the caller has already put a
    /// <see cref="PlanNodeStats"/> on each node it will read; nothing here allocates them.</para>
    /// </summary>
    internal IAsyncEnumerable<QueryResultRow> ExecuteJoinPlan(QueryPlan plan)
    {
        // The semi and anti join nodes sit above the join tree. The filter after the last join runs
        // below them, so a row it drops is never probed.
        PhysicalPlanNode joinRoot = plan.Root;
        while (joinRoot is SemiJoinNode { Input: { } below })
            joinRoot = below;

        IAsyncEnumerable<QueryResultRow> cursor = ExecuteJoinTree(joinRoot, plan);

        if (plan.ExecutionFilter is not null)
            cursor = ApplyWhere(cursor, plan.ExecutionFilter, plan);

        cursor = ApplySemiJoins(plan.Root, joinRoot, cursor, plan);

        cursor = QueryPostScanPipeline.Apply(
            plan.Database,
            plan.Ticket,
            cursor,
            services.Filterer,
            services.Sorter,
            queryAggregator,
            queryProjector,
            queryDistincter,
            queryLimiter
    );

        return WithDerivedMaterializationCleanup(cursor, plan);
    }

    /// <summary>
    /// Wraps <paramref name="cursor"/> so that derived-table <see cref="SpillableRowList"/>
    /// instances stored in the plan are disposed after the cursor is fully consumed,
    /// cancelled, or throws. The try/finally guarantees cleanup under all exit paths including
    /// early-cancel — derived-table spill files are never leaked regardless of how the caller
    /// terminates the enumeration.
    /// </summary>
    private static async IAsyncEnumerable<QueryResultRow> WithDerivedMaterializationCleanup(
        IAsyncEnumerable<QueryResultRow> cursor,
        QueryPlan plan,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        try
        {
            await foreach (QueryResultRow row in cursor.WithCancellation(ct).ConfigureAwait(false))
                yield return row;
        }
        finally
        {
            await plan.DisposeMaterializationsAsync().ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Opens the cursor of one node of the join tree. Under EXPLAIN (ANALYZE) the node carries a
    /// <see cref="PlanNodeStats"/>, and the cursor is wrapped to count the rows the node produced and
    /// time its requests (<see cref="PlanNodeCursor.CountAndTime"/>); otherwise the node's stats are
    /// null and the cursor is returned as is.
    /// </summary>
    /// <summary>
    /// Runs the semi and anti join nodes from <paramref name="node"/> down to <paramref name="joinRoot"/>
    /// over <paramref name="cursor"/>, the lowest first, each counted on its own stats as
    /// <see cref="ExecuteJoinTree"/> counts a node.
    /// </summary>
    private IAsyncEnumerable<QueryResultRow> ApplySemiJoins(
        PhysicalPlanNode? node,
        PhysicalPlanNode joinRoot,
        IAsyncEnumerable<QueryResultRow> cursor,
        QueryPlan plan)
    {
        if (node is not SemiJoinNode semiJoinNode || ReferenceEquals(node, joinRoot))
            return cursor;

        cursor = ApplySemiJoins(semiJoinNode.Input, joinRoot, cursor, plan);
        IAsyncEnumerable<QueryResultRow> result = semiJoin.ExecuteAsync(cursor, semiJoinNode, plan);

        return plan.CollectRuntimeStats && semiJoinNode.Stats is { } stats
            ? PlanNodeCursor.CountAndTime(result, stats)
            : result;
    }

    private IAsyncEnumerable<QueryResultRow> ExecuteJoinTree(
        PhysicalPlanNode node,
        QueryPlan plan)
    {
        IAsyncEnumerable<QueryResultRow> cursor = ExecuteJoinNode(node, plan);

        return plan.CollectRuntimeStats && node.Stats is { } stats
            ? PlanNodeCursor.CountAndTime(cursor, stats)
            : cursor;
    }

    private async IAsyncEnumerable<QueryResultRow> ExecuteJoinNode(
        PhysicalPlanNode node,
        QueryPlan plan)
    {
        switch (node)
        {
            case IndexNestedLoopJoinNode indexJoinNode:
            {
                await foreach (QueryResultRow row in indexNestedLoopJoin.ExecuteIndexNestedLoopJoin(indexJoinNode, plan).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case HashJoinNode hashJoinNode:
            {
                await foreach (QueryResultRow row in hashJoin.ExecuteHashJoin(hashJoinNode, plan).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case MergeJoinNode mergeJoinNode:
            {
                await foreach (QueryResultRow row in mergeJoin.ExecuteMergeJoin(mergeJoinNode, plan).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case NestedLoopJoinNode joinNode:
            {
                await foreach (QueryResultRow row in nestedLoopJoin.ExecuteNestedLoopJoin(joinNode, plan).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case SemiJoinNode semiJoinNode:
            {
                await foreach (QueryResultRow row in semiJoin.ExecuteAsync(ExecuteJoinTree(semiJoinNode.Input!, plan), semiJoinNode, plan).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case SortNode { Input: not null } sortNode when sortNode.OrderBy is { Count: > 0 }:
            {
                IAsyncEnumerable<QueryResultRow> sorted = services.Sorter.SortByKeys(ExecuteJoinTree(sortNode.Input!, plan), sortNode.OrderBy, QueryExecutionContext.For(plan.Database, plan.Ticket));
                
                await foreach (QueryResultRow row in sorted.ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case IndexRangeScanNode { BoundSource: not null } rangeLeaf:
            {
                await foreach (QueryResultRow row in leafScanner.ScanBoundTableByIndexRange(rangeLeaf, plan, rangeLeaf.Stats).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case IndexInListScanNode { BoundSource: not null } inListLeaf:
            {
                await foreach (QueryResultRow row in leafScanner.ScanBoundTableByInList(inListLeaf, plan, inListLeaf.Stats).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case TableScanNode { BoundSource: not null, Source: TableScanSource.ForcedIndex, Index: not null } indexScanNode:
            {
                await foreach (QueryResultRow row in leafScanner.ScanBoundTableByIndex(
                    indexScanNode.BoundSource, indexScanNode.Index, indexScanNode.ExecutionFilter, plan, indexScanNode.Stats).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case TableScanNode { BoundSource: not null } scanNode:
            {
                await foreach (QueryResultRow row in leafScanner.ScanBoundTable(
                    scanNode.BoundSource,
                    scanNode.ExecutionFilter,
                    plan,
                    scanNode.RequiredColumns,
                    scanNode.Stats).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            case DerivedTableScanNode { BoundSource: not null } derivedScanNode:
            {
                // The root of the plan runs once, so a set operation there streams. A windowed SELECT's
                // derived table is the one source of its outer query, which has no join to read it
                // again, so it always streams.
                await foreach (QueryResultRow row in leafScanner.ScanDerivedTable(
                    derivedScanNode.BoundSource,
                    derivedScanNode.ExecutionFilter,
                    plan,
                    readOnce: ReferenceEquals(derivedScanNode, plan.Root) || derivedScanNode.BoundSource.Source.Windows is not null,
                    setOperationStats: derivedScanNode.SetOperationStats,
                    windowStats: derivedScanNode.WindowStats).ConfigureAwait(false))
                    yield return row;

                yield break;
            }

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Unsupported join plan node: {node.GetType().Name}");
        }
    }

    private async IAsyncEnumerable<QueryResultRow> ApplyWhere(
        IAsyncEnumerable<QueryResultRow> cursor,
        NodeAst where,
        QueryPlan plan)
    {
        await foreach (QueryResultRow row in cursor.ConfigureAwait(false))
        {
            if (await services.Filterer.MeetWhereAsync(where, row.Row, plan.Ticket, plan.Database).ConfigureAwait(false))
                yield return row;
        }
    }
}
