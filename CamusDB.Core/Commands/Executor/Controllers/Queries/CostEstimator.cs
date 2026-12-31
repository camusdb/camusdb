
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Statistics.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Assigns <see cref="PlanCost"/> and <see cref="PhysicalPlanNode.EstimatedCardinality"/> to every
/// node in a physical plan tree.
///
/// Selectivity assumptions (fixed defaults; per-column stats not yet available):
/// <list type="bullet">
///   <item>Unique index lookup → 1 row.</item>
///   <item>Range scan with both bounds → <see cref="BothBoundsSelectivity"/> (10 %) of table rows.</item>
///   <item>Range scan with one bound  → <see cref="OneBoundSelectivity"/>   (40 %) of table rows.</item>
///   <item>Range scan with no bounds  → 100 % of table rows (full index scan).</item>
///   <item>Filter node                → <see cref="FilterSelectivity"/>      (10 %) of input rows.</item>
///   <item>Aggregate (group by)       → 20 % of input rows (rough group-count estimate).</item>
///   <item>Aggregate (no group by)    → 1 row.</item>
///   <item>Distinct                   → 70 % of input rows (assumes 30 % duplicates).</item>
///   <item>Sort, Project              → same as input.</item>
///   <item>Limit                      → min(limit, input).</item>
/// </list>
///
/// Cost weights (see <see cref="PlanCost"/>):
///   Point lookup = range entry = row fetch after index = 1.0 unit each.
///   In-memory row = 0.1 unit.
///
/// Breakeven rule (used by <see cref="ShouldPreferFullScan"/>):
///   A non-covering secondary index scan plus the required primary-store row fetch costs
///   <c>2 × estimated_index_entries</c>. A full primary table scan costs <c>tableRowCount × 1</c>.
///   Prefer full scan when <c>estimated_index_entries ≥ tableRowCount × BreakevenFraction</c>.
///
/// Join cost accuracy:
///   For single-table plans, the primary table's row count is resolved once and threaded
///   through the tree. For join plans (called with <paramref name="table"/> = null), each
///   <see cref="TableScanNode"/> resolves its own table's stats via
///   <see cref="TableScanNode.BoundSource"/>, and each <see cref="NestedLoopJoinNode"/> /
///   <see cref="IndexNestedLoopJoinNode"/> resolves the right-side table's stats via its
///   <see cref="NestedLoopJoinNode.RightSource"/>. This avoids the previous fallback to a
///   single global default, giving each join source a meaningful cardinality estimate.
///
/// Cost-driven decisions (scope note):
///   Only <see cref="ShouldPreferFullScan"/> drives an actual plan change (low-selectivity
///   index range → full table scan). All other annotated costs are computed and surfaced in
///   EXPLAIN output but do not yet alter plan shape — unique-index lookup vs. multi-index,
///   NLJ vs. INLJ, and sort placement remain rule-based. Cost-based selection will extend
///   to those choices once per-column histograms make the estimates reliable enough.
/// </summary>
internal static class CostEstimator
{
    // Fallback selectivities used when min/max is unavailable for the column.
    private const double BothBoundsSelectivity = 0.10;

    // When column min/max is available, real selectivity replaces this constant.
    // Deliberately equal to BreakevenFraction: without stats a half-open range's estimated
    // rows (computed with Math.Ceiling in the fallback) meet the breakeven exactly, so the
    // scan flips to a full table scan — safe (a non-covering index scan of half the table
    // costs ~2× a full scan) but sub-optimal. If the two constants ever diverge again, that
    // safety property silently disappears.
    private const double OneBoundSelectivity   = BreakevenFraction;
    private const double FilterSelectivity     = 0.10;
    private const double AggregateSelectivity  = 0.20;
    private const double DistinctSelectivity   = 0.70;

    // Index scan breaks even with a full table scan when it touches this fraction of rows.
    // A non-covering secondary index scan costs 2 × estimated_entries (index read + row fetch);
    // a full scan costs tableRowCount × 1. Prefer full scan when entries / N ≥ 0.5, i.e.
    // BreakevenFraction = 0.50. With real selectivities the false-positive flip rate drops
    // significantly compared to the previous value of 0.40.
    internal const double BreakevenFraction = 0.50;

    internal const long DefaultTableRowCount = 10_000;

    // ─────────────────────────────────────────────────────────────────────────
    // Public API
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Walks <paramref name="root"/> top-down, assigning <see cref="PhysicalPlanNode.EstimatedCardinality"/>
    /// and <see cref="PhysicalPlanNode.Cost"/> to every node using row-count statistics.
    ///
    /// <para>
    /// For single-table plans pass <paramref name="table"/> as the primary table; the planner has
    /// already resolved it. For join plans pass <c>null</c> — each <see cref="TableScanNode"/>
    /// will independently resolve its own per-table row count via its
    /// <see cref="TableScanNode.BoundSource"/>.
    /// </para>
    ///
    /// Safe to call with a null <paramref name="stats"/> manager — all estimates degrade to the
    /// fixed <c>DefaultTableRowCount</c> default.
    ///
    /// <para>With <paramref name="traceEstimates"/> every node that has no
    /// <see cref="PhysicalPlanNode.EstimateTrace"/> yet gets one that records how its estimate was
    /// made; a join the join-order search estimated keeps the search's trace. Only the
    /// <c>EXPLAIN (ANALYZE)</c> path asks for traces.</para>
    ///
    /// <para><paramref name="parameters"/> are the parameter values of the statement, which the
    /// filters of the plan are estimated with (see
    /// <see cref="CardinalityEstimator.EstimateFilterSelectivity"/>).</para>
    /// </summary>
    public static void AnnotatePlan(
        PhysicalPlanNode root,
        DatabaseDescriptor database,
        TableDescriptor? table,
        StatisticsManager? stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? parameters,
        bool traceEstimates = false)
    {
        // Pre-resolve the single-table row count; null for join plans (resolved per-node below).
        long? singleTableRowCount = table is not null
            ? stats?.GetRowCountEstimate(database, table)
            : null;

        AnnotateNode(root, database, stats, singleTableRowCount, options, parameters, table, traceEstimates);
    }

    /// <summary>
    /// Estimates the isolated scan cost of a single leaf node, used by the access-path enumerator
    /// to compare candidates before committing to one.
    ///
    /// Equivalent to one <see cref="EstimateNodeCost"/> call where the input cardinality equals
    /// the table row count (leaf nodes have no children). The result is used only for candidate
    /// comparison; nodes are annotated with full costs later via <see cref="AnnotatePlan"/>.
    ///
    /// <para><paramref name="coversProjection"/>: pass <c>true</c> when the index behind
    /// <paramref name="scanNode"/> supplies every column the query needs, so the scan fetches
    /// zero primary rows. The per-node cost model prices every secondary-index scan with a
    /// primary-row fetch per matched entry (<see cref="PlanCost.RowFetchesAfterIndex"/>);
    /// without this correction a covered scan is charged double its real cost and loses to a
    /// full table scan on small tables, defeating the covering-index optimization.</para>
    /// </summary>
    public static double EstimateScanLeafCost(
        PhysicalPlanNode scanNode,
        long tableRowCount,
        StatisticsManager? stats,
        DatabaseDescriptor database,
        TableDescriptor table,
        CamusDBOptions options,
        bool coversProjection = false)
        => EstimateScanLeaf(scanNode, tableRowCount, stats, database, table, options, coversProjection).Cost;

    /// <summary>
    /// <see cref="EstimateScanLeafCost"/> plus the rows the scan returns when it reads its whole
    /// range. The access-path enumerator needs both to price an index scan that a LIMIT stops early:
    /// the cost is linear in the entries read, so the share of the rows the scan reads scales it.
    /// </summary>
    public static (long Rows, double Cost) EstimateScanLeaf(
        PhysicalPlanNode scanNode,
        long tableRowCount,
        StatisticsManager? stats,
        DatabaseDescriptor database,
        TableDescriptor table,
        CamusDBOptions options,
        bool coversProjection = false)
    {
        (long rows, PlanCost cost) = EstimateNodeCost(
            scanNode,
            inputCardinality: tableRowCount,
            tableRowCount: tableRowCount,
            database: database,
            stats: stats,
            options: options,
            parameters: null, // a candidate leaf carries no filter yet
            primaryTable: table,
            resolvedTable: table);

        // Row fetches carry weight 1.0 in PlanCost.Total; a covering scan performs none of them.
        return (rows, coversProjection
            ? cost.Total - cost.RowFetchesAfterIndex
            : cost.Total);
    }

    /// <summary>
    /// Returns true when replacing a predicate-driven <see cref="IndexRangeScanNode"/> with a full
    /// primary table scan would be cheaper under the cost model.
    ///
    /// <para>
    /// When <paramref name="stats"/> and <paramref name="table"/> are supplied, uses real
    /// column min/max to compute selectivity (replacing the fixed fallback constants).
    /// Without stats, falls back to <see cref="OneBoundSelectivity"/> / <see cref="BothBoundsSelectivity"/>.
    /// </para>
    ///
    /// Returns <c>false</c> whenever table stats are unavailable (preserves existing heuristic).
    /// </summary>
    public static bool ShouldPreferFullScan(
        IndexRangeScanNode indexNode,
        long tableRowCount,
        CamusDBOptions options,
        StatisticsManager? stats = null,
        DatabaseDescriptor? database = null,
        TableDescriptor? table = null)
        => ShouldPreferFullScan(EstimateRangeScanRows(indexNode, tableRowCount, options, stats, database, table), tableRowCount);

    /// <summary>
    /// True when an index scan that reads <paramref name="estimatedEntries"/> entries, with a row
    /// fetch for each, costs at least as much as a full table scan. The caller passes fewer entries
    /// than the range holds when a LIMIT stops the scan early.
    /// </summary>
    internal static bool ShouldPreferFullScan(long estimatedEntries, long tableRowCount)
    {
        // Use ceiling so tiny tables don't mis-trigger on rounding (e.g. ceil(3 × 0.50) = 2,
        // so 1 estimated entry < 2 breakeven → index wins).
        long breakeven = (long)Math.Ceiling(tableRowCount * BreakevenFraction);
        return estimatedEntries >= breakeven;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Tree annotation
    // ─────────────────────────────────────────────────────────────────────────

    private static long AnnotateNode(
        PhysicalPlanNode node,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        long? rowCountHint,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? parameters,
        TableDescriptor? primaryTable = null,
        bool traceEstimates = false)
    {
        // Resolve the effective table row count for this specific node.
        // In join plans (rowCountHint == null) each TableScanNode looks up its own table's stats.
        long? effectiveRowCount = ResolveNodeRowCount(node, database, stats, rowCountHint);

        long inputCardinality = node.Input is not null
            ? AnnotateNode(node.Input, database, stats, rowCountHint, options, parameters, primaryTable, traceEstimates)
            : effectiveRowCount ?? DefaultTableRowCount;

        TableDescriptor? resolvedTable = ResolveNodeTable(node, primaryTable);
        // A join the join-order search estimated already carries the search's trace; the
        // annotation's own estimate of it is a second model and is not recorded over it.
        EstimateTrace? trace = traceEstimates && node.EstimateTrace is null ? new EstimateTrace() : null;
        (long cardinality, PlanCost cost) = EstimateNodeCost(node, inputCardinality, effectiveRowCount, database, stats, options, parameters, primaryTable, resolvedTable, trace);

        node.EstimatedCardinality = cardinality;
        node.Cost = cost;
        if (trace is not null)
            node.EstimateTrace = trace;
        return cardinality;
    }

    /// <summary>
    /// Returns the per-node row count: uses <paramref name="rowCountHint"/> when available
    /// (single-table plans), otherwise resolves per-table stats from the node's bound source.
    /// </summary>
    private static long? ResolveNodeRowCount(
        PhysicalPlanNode node,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        long? rowCountHint)
    {
        if (rowCountHint.HasValue)
            return rowCountHint;

        // Join-plan leaf: scan nodes carry BoundSource with a TableDescriptor.
        if (node is TableScanNode { BoundSource: { } boundSource })
            return stats?.GetRowCountEstimate(database, boundSource.Table);

        if (node is IndexRangeScanNode { BoundSource: { } rangeBoundSource })
            return stats?.GetRowCountEstimate(database, rangeBoundSource.Table);

        if (node is IndexInListScanNode { BoundSource: { } inListBoundSource })
            return stats?.GetRowCountEstimate(database, inListBoundSource.Table);

        // A function in FROM: the exact count when its arguments are constants. A derived table with a
        // query: the estimate of its plan (DerivedTableRowEstimator).
        if (node is DerivedTableScanNode { BoundSource: { } derivedSource })
            return DerivedTableRowEstimator.RowsOf(derivedSource);

        return null;
    }

    /// <summary>
    /// The row count of a join's right side: the statistics of a table, or the estimate of a derived table
    /// (<see cref="DerivedTableRowEstimator.RowsOf"/>). Returns null when neither has one (the caller then
    /// uses <see cref="DefaultTableRowCount"/>).
    /// </summary>
    private static long? ResolveRightTableRowCount(
        BoundJoinRightSource rightSource,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (rightSource.Table is { } rightTable)
            return stats?.GetRowCountEstimate(database, rightTable.Table);

        return rightSource.Derived is { Lateral: null } derived ? DerivedTableRowEstimator.RowsOf(derived) : null;
    }

    /// <summary>
    /// The rows the right side of a join gives to the join, and whether an index leaf reads them.
    /// <paramref name="tableRows"/> is the row count of the right table. A hash, merge or nested-loop
    /// join reads its right table with the filter pushed to that side, so the join sees the rows that
    /// pass the filter. An estimate from the table rows printed 20,000 rows for a join of 898.
    ///
    /// <para>The count follows the read the plan makes, as the join-order search does for a leaf
    /// (<see cref="JoinEnumerator"/>), so that EXPLAIN and the search agree on the right side: the rows
    /// of the index leaf when the planner gave the side one (<paramref name="rightInput"/>), else the
    /// table rows times the selectivity of <paramref name="filter"/>. A derived table keeps the
    /// estimate of its plan, and without statistics the count is the table rows.</para>
    /// </summary>
    private static (long Rows, bool IndexLeaf) FilteredRightRows(
        BoundJoinRightSource rightSource,
        NodeAst? filter,
        PhysicalPlanNode? rightInput,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? parameters)
    {
        if (stats is null || rightSource.Table is not { } bound)
            return (tableRows, false);

        switch (rightInput)
        {
            case IndexRangeScanNode range:
                return (EstimateRangeScanRows(range, tableRows, options, stats, database, bound.Table), true);

            case IndexInListScanNode inList:
                return (EstimateInListScanRows(inList, tableRows, database, bound.Table, stats), true);
        }

        if (filter is null)
            return (tableRows, false);

        double selectivity = CardinalityEstimator.EstimateFilterSelectivity(filter, parameters, database, bound.Table, stats);
        return (Math.Max(1L, (long)(tableRows * selectivity)), false);
    }

    /// <summary>
    /// Resolves the table descriptor for a scan node.
    /// Single-table plans pass <paramref name="primaryTable"/> directly.
    /// Join plans pass null and each leaf resolves its own table from <c>BoundSource</c>.
    /// </summary>
    private static TableDescriptor? ResolveNodeTable(PhysicalPlanNode node, TableDescriptor? primaryTable)
    {
        if (primaryTable is not null)
            return primaryTable;

        // Join-plan leaf: scan nodes carry BoundSource → Table.
        if (node is TableScanNode { BoundSource: { } tsBound })
            return tsBound.Table;
        if (node is IndexRangeScanNode { BoundSource: { } irsBound })
            return irsBound.Table;
        if (node is IndexInListScanNode { BoundSource: { } ilsBound })
            return ilsBound.Table;
        return null;
    }

    /// <summary>
    /// Computes the network shipping cost for a scan leaf.
    ///
    /// <c>NetworkFactor ≈ remoteRows × rowWidthBytes × NetWeight</c>
    ///   where <c>remoteRows = rows × remoteFraction</c>
    ///   and   <c>remoteFraction = (N-1)/N</c> when key-range sharding is on with N > 1 partitions.
    ///
    /// Only <see cref="DataDistributionKind.Partitioned"/> nodes incur remote cost.
    /// Gathered (point lookups, coordinator-local) and Replicated nodes pay 0.
    /// </summary>
    private static double ComputeNetworkFactor(PhysicalPlanNode node, long rows, TableDescriptor? resolvedTable, DatabaseDescriptor database, CamusDBOptions options)
    {
        if (node.Distribution is not { Kind: DataDistributionKind.Partitioned })
            return 0.0;

        double remoteFraction = PlacementReader.GetRemoteFraction(database, resolvedTable, node, options);
        if (remoteFraction <= 0.0 || options.NetWeight <= 0.0)
            return 0.0;

        int rowWidth = RowWidthEstimator.Estimate(resolvedTable);
        return rows * remoteFraction * rowWidth * options.NetWeight;
    }

    /// <summary>
    /// The single source of truth for one node's estimate and cost. <paramref name="trace"/>, when
    /// given, is filled with the formula, the inputs and the factors of the row estimate; every arm
    /// completes it, so a traced node always says which rule made its number.
    /// </summary>
    private static (long Cardinality, PlanCost Cost) EstimateNodeCost(
        PhysicalPlanNode node,
        long inputCardinality,
        long? tableRowCount,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? parameters,
        TableDescriptor? primaryTable = null,
        TableDescriptor? resolvedTable = null,
        EstimateTrace? trace = null)
    {
        long trc = tableRowCount ?? DefaultTableRowCount;

        switch (node)
        {
            case IndexLookupNode:
            {
                long rows = 1;
                TraceFixed(trace, EstimateRule.IndexLookup, trc, rows);
                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvPointLookups       = 1,
                    RowFetchesAfterIndex = 1,
                    NetworkFactor        = ComputeNetworkFactor(node, rows, resolvedTable, database, options),
                });
            }

            case IndexInListScanNode inListNode:
            {
                // A point lookup finds at most one row per value: min(n, trc). A range seek (a
                // non-unique index, or a unique index with key columns after the list column)
                // uses NDV/histogram to estimate the fan-out, times the share its prefix keeps.
                bool isUnique = inListNode.IsPointLookup;
                long rows = EstimateInListScanRows(inListNode, trc, database, resolvedTable ?? primaryTable, stats, trace);
                int n = inListNode.Values.Count;
                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvPointLookups       = isUnique ? n : 0,
                    KvRangeScanEntries   = isUnique ? 0 : rows,  // range seek: entries scanned ≈ matched rows
                    RowFetchesAfterIndex = rows,
                    NetworkFactor        = ComputeNetworkFactor(node, rows, resolvedTable, database, options),
                });
            }

            case GinIndexScanNode ginNode:
            {
                // No statistics describe GIN entries, so the candidates are priced at the fallback
                // filter selectivity; the execution filter above the scan checks every candidate.
                long rows = Math.Max(1, (long)(trc * FilterSelectivity));
                TraceFixed(trace, EstimateRule.FilterFallback, trc, rows);
                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvRangeScanEntries   = rows * ginNode.RequirementCount,
                    RowFetchesAfterIndex = rows,
                    NetworkFactor        = ComputeNetworkFactor(node, rows, resolvedTable, database, options),
                });
            }

            case IndexRangeScanNode rangeNode:
            {
                // In join plans primaryTable is null; resolvedTable carries the leaf's own table
                // (resolved from BoundSource by ResolveNodeTable). Pass the non-null one so
                // EstimateRangeScanRows can use histogram/min-max/NDV stats rather than the
                // fixed 10%/40% fallback.
                long rows = EstimateRangeScanRows(rangeNode, trc, options, stats, database, resolvedTable ?? primaryTable, trace);
                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvRangeScanEntries   = rows,
                    RowFetchesAfterIndex = rows,
                    NetworkFactor        = ComputeNetworkFactor(node, rows, resolvedTable, database, options),
                });
            }

            case TableScanNode tsn:
            {
                long rows = trc;

                // Output cardinality reflects the pushed-down ExecutionFilter (if any).
                // The scan cost stays at the full table count — we still read every row;
                // the filter just reduces what flows to the parent node.
                long outputCard = rows;
                if (tsn.ExecutionFilter is not null && stats is not null && resolvedTable is not null)
                {
                    double sel = CardinalityEstimator.EstimateFilterSelectivity(
                        tsn.ExecutionFilter, parameters, database, resolvedTable, stats, trace);
                    outputCard = Math.Max(1L, (long)(rows * sel));
                    trace?.Complete(EstimateFormula.Product, rows, outputCard);
                }
                else
                {
                    TraceFixed(trace, EstimateRule.TableRows, rows, outputCard);
                }

                // A scan of a whole index reads the table row of each entry when the index does not
                // supply the columns of the statement.
                bool fetchesRows = tsn is { Source: TableScanSource.ForcedIndex, Index: { } orderedIndex }
                    && !IndexScanSelector.SuppliesColumns(orderedIndex, tsn.RequiredColumns);

                return (outputCard, new PlanCost
                {
                    EstimatedRows        = outputCard,
                    KvRangeScanEntries   = rows,
                    RowFetchesAfterIndex = fetchesRows ? rows : 0,
                    NetworkFactor        = ComputeNetworkFactor(node, rows, resolvedTable, database, options),
                });
            }

            case FilterNode or SubqueryFilterNode:
            {
                NodeAst predicate = node is SubqueryFilterNode subqueryFilter ? subqueryFilter.Predicate : ((FilterNode)node).Predicate;

                // Use histogram-based selectivity when stats and primary table are available.
                double filterSel;
                if (stats is not null && primaryTable is not null)
                {
                    filterSel = CardinalityEstimator.EstimateFilterSelectivity(predicate, parameters, database, primaryTable, stats, trace);
                }
                else
                {
                    filterSel = FilterSelectivity;
                    trace?.Factors.Add(new EstimateFactor { Rule = EstimateRule.FilterFallback, Stage = EstimateStage.Comparison, Selectivity = filterSel, Raw = filterSel });
                }

                long rows = Math.Max(1, (long)(inputCardinality * filterSel));
                trace?.Complete(EstimateFormula.Product, inputCardinality, rows);
                return (rows, new PlanCost { EstimatedRows = rows });
            }

            case AggregateNode agg:
            {
                long rows;
                if (agg.GroupByExpressions is { Count: > 0 })
                {
                    double sel = TracedConstant(trace, EstimateRule.Aggregate, AggregateSelectivity);
                    rows = Math.Max(1, (long)(inputCardinality * sel));
                    trace?.Complete(EstimateFormula.Product, inputCardinality, rows);
                }
                else
                {
                    rows = 1;
                    TraceFixed(trace, EstimateRule.AggregateSingle, inputCardinality, rows);
                }
                return (rows, new PlanCost { EstimatedRows = rows, InMemoryRows = inputCardinality });
            }

            case HavingFilterNode:
            {
                double sel = TracedConstant(trace, EstimateRule.HavingFilter, FilterSelectivity);
                long rows = Math.Max(1, (long)(inputCardinality * sel));
                trace?.Complete(EstimateFormula.Product, inputCardinality, rows);
                return (rows, new PlanCost { EstimatedRows = rows });
            }

            case SortNode sort:
            {
                // A bounded sort still reads every input row — the pass over the input is what it
                // costs — but it holds and emits only the rows the LIMIT above it can reach. Pricing
                // it as a full sort would keep charging for a materialization it no longer performs,
                // and would leave every node above it estimating from the wrong cardinality.
                long retained = sort.BoundedLimit is { } bound
                    ? Math.Min(bound, inputCardinality)
                    : inputCardinality;
                TraceFixed(trace, sort.BoundedLimit is not null ? EstimateRule.SortBounded : EstimateRule.PassThrough, inputCardinality, retained);

                return (retained, new PlanCost
                {
                    EstimatedRows = retained,
                    InMemoryRows  = retained,
                });
            }

            case LimitNode limit:
            {
                long rows = limit.LimitValue.HasValue
                    ? Math.Min(limit.LimitValue.Value, inputCardinality)
                    : inputCardinality;
                TraceFixed(trace, limit.LimitValue.HasValue ? EstimateRule.Limit : EstimateRule.PassThrough, inputCardinality, rows);
                return (rows, new PlanCost { EstimatedRows = rows });
            }

            case DistinctNode:
            {
                double sel = TracedConstant(trace, EstimateRule.Distinct, DistinctSelectivity);
                long rows = Math.Max(1, (long)(inputCardinality * sel));
                trace?.Complete(EstimateFormula.Product, inputCardinality, rows);
                return (rows, new PlanCost { EstimatedRows = rows, InMemoryRows = inputCardinality });
            }

            case ProjectNode:
                TraceFixed(trace, EstimateRule.PassThrough, inputCardinality, inputCardinality);
                return (inputCardinality, new PlanCost { EstimatedRows = inputCardinality });

            case NestedLoopJoinNode { RightSource.Derived.LateralExpressions: { } lateralBody } lateralJoin:
            {
                // A body of expressions of the left row gives a fixed number of rows for each left row, so
                // the join is no cross product. Its filters read the computed columns, which have no
                // statistics.
                double sel = CardinalityEstimator.DefaultPredicateSelectivity(lateralJoin.RightExecutionFilter, trace)
                           * CardinalityEstimator.DefaultPredicateSelectivity(lateralJoin.OnPredicate, trace);

                long evaluated = SaturatingMultiply(inputCardinality, lateralBody.RowCount);
                long rows = Math.Max(1, (long)(evaluated * sel));

                if (trace is not null)
                {
                    trace.Rule = EstimateRule.LateralRows;
                    trace.RightRows = lateralBody.RowCount;
                    trace.Complete(EstimateFormula.Product, inputCardinality, rows);
                }

                rows = ApplyOuterJoinFloor(lateralJoin.Kind, rows, inputCardinality, trace);

                return (rows, new PlanCost
                {
                    // Each left row evaluates the body; nothing is read from storage.
                    InMemoryRows  = evaluated,
                    EstimatedRows = rows,
                });
            }

            case NestedLoopJoinNode nlj:
            {
                long innerTableRows = ResolveRightTableRowCount(nlj.RightSource, database, stats)
                              ?? DefaultTableRowCount;
                (long innerRows, bool innerIndexLeaf) = FilteredRightRows(
                    nlj.RightSource, nlj.RightExecutionFilter, nlj.RightPhysicalNode, innerTableRows, database, stats, options, parameters);

                // Extract equi-key columns from the ON predicate so NDV/FK formula applies.
                (IReadOnlyList<string> nljLeftCols, IReadOnlyList<string> nljRightCols, IReadOnlyList<string> nljLeftKeys) =
                    ExtractNljEquiKeyColumns(nlj.OnPredicate, nlj.RightSource.Alias);

                TableDescriptor? nljLeftTable = TryResolveLeftTable(node.Input, nljLeftKeys, out bool nljLeftIsJoin);
                long rows = nljRightCols.Count == 0 && EstimateRangeJoin(nlj, inputCardinality, innerRows, trace) is { } rangeRows
                    ? rangeRows
                    : CardinalityEstimator.EstimateJoinCardinality(
                        inputCardinality, innerRows,
                        nljRightCols, nlj.RightSource.Table?.Table,
                        nljLeftCols, nljLeftTable,
                        database, stats, nljLeftIsJoin, trace);
                rows = ApplyOuterJoinFloor(nlj.Kind, rows, inputCardinality, trace);

                return (rows, new PlanCost
                {
                    // The right side is read once (NestedLoopInnerSpool): the whole table, or the
                    // entries and rows of its index leaf. Every left row is then compared in memory
                    // with each right row that passed the filter. Saturating multiply: deep join
                    // trees can each carry multi-billion-row estimates, and a raw long multiply wraps
                    // negative — poisoning the annotated cost (and any cost-driven join choice) silently.
                    KvRangeScanEntries   = innerIndexLeaf ? innerRows : innerTableRows,
                    RowFetchesAfterIndex = innerIndexLeaf ? innerRows : 0,
                    InMemoryRows         = SaturatingMultiply(inputCardinality, innerRows),
                    EstimatedRows        = rows,
                });
            }

            case IndexNestedLoopJoinNode inlj:
            {
                // Outer row drives one unique-index lookup on the inner side. A left outer join
                // emits at least one row per outer row, which this estimate already does.
                long rows = inputCardinality;
                TraceFixed(trace, EstimateRule.IndexNestedLoop, inputCardinality, rows);
                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvPointLookups       = inputCardinality,
                    RowFetchesAfterIndex = inputCardinality,
                });
            }

            case HashJoinNode hj:
            {
                // inputCardinality = left subtree cardinality (always the Input child).
                // Depending on BuildSide, left is either probe or build.
                //
                // Build side:  scan once + materialise into in-memory hash table.
                // Probe side:  scan once + O(1) hash lookup per row.
                //
                // Total KV cost ≈ left rows + right read   (vs NLJ's buildRows × probeRows)
                // In-memory cost = buildRows                (hash table)
                //
                // The right table is read with its pushed filter, whichever role it has, so the
                // join and the hash table see the rows that pass the filter.
                long rightTableRows = ResolveRightTableRowCount(hj.BuildSource, database, stats)
                                 ?? DefaultTableRowCount;
                (long rightRows, bool rightIndexLeaf) = FilteredRightRows(
                    hj.BuildSource, hj.BuildExecutionFilter, hj.RightPhysicalNode, rightTableRows, database, stats, options, parameters);

                long buildRows = hj.BuildSide == HashJoinBuildSide.Right ? rightRows : inputCardinality;

                // NDV/FK-aware cardinality — same formula as NLJ and merge join.
                // Use the LOGICAL join order (Input=left, BuildSource=right) for cardinality;
                // the formula is symmetric so the physical build/probe swap only affects cost.
                // Strip qualifiers from both sides: probe keys are qualified today; build keys
                // are bare today, but stripping a bare name is a no-op so both are defensive.
                IReadOnlyList<string> probeKeyCols = StripQualifiers(hj.ProbeKeyColumns);
                IReadOnlyList<string> buildKeyCols = StripQualifiers(hj.BuildKeyColumns);
                TableDescriptor? hjLeftTable = TryResolveLeftTable(node.Input, hj.ProbeKeyColumns, out bool hjLeftIsJoin);
                long rows = CardinalityEstimator.EstimateJoinCardinality(
                    inputCardinality, rightRows,           // logical left × right
                    buildKeyCols, hj.BuildSource.Table?.Table,
                    probeKeyCols, hjLeftTable,
                    database, stats, hjLeftIsJoin, trace);
                rows = ApplyOuterJoinFloor(hj.Kind, rows, inputCardinality, trace);

                return (rows, new PlanCost
                {
                    EstimatedRows        = rows,
                    KvRangeScanEntries   = inputCardinality + (rightIndexLeaf ? rightRows : rightTableRows),
                    RowFetchesAfterIndex = rightIndexLeaf ? rightRows : 0,
                    InMemoryRows         = buildRows,
                });
            }

            case MergeJoinNode mj:
            {
                // KV cost: scan both sides once (same scan cost as hash join).
                // No in-memory hash table → no build-side memory vs hash join.
                // Sort memory is charged when a side is not free-ordered (i.e. the planner
                // wrapped it in a SortNode); free-ordered sides (ForcedIndex scan) pay nothing.
                long rightTableRows = ResolveRightTableRowCount(mj.RightSource, database, stats)
                                 ?? DefaultTableRowCount;

                // The scan of the right table applies the pushed filter, so the join, and a sort of
                // the right side, see the rows that pass it.
                (long rightRows, bool _) = FilteredRightRows(
                    mj.RightSource, mj.RightExecutionFilter, rightInput: null, rightTableRows, database, stats, options, parameters);

                long sortMemory = 0;
                if (!mj.LeftIsOrdered)  sortMemory += inputCardinality;
                if (!mj.RightIsOrdered) sortMemory += rightRows;

                // NDV/FK-aware cardinality — same formula as NLJ and hash join.
                // Strip qualifiers from both sides defensively (right keys are bare today;
                // left keys are qualified; stripping a bare name is a no-op).
                IReadOnlyList<string> leftKeyCols  = StripQualifiers(mj.LeftKeyColumns);
                IReadOnlyList<string> rightKeyCols = StripQualifiers(mj.RightKeyColumns);
                TableDescriptor? mjLeftTable = TryResolveLeftTable(node.Input, mj.LeftKeyColumns, out bool mjLeftIsJoin);
                long rows = CardinalityEstimator.EstimateJoinCardinality(
                    inputCardinality, rightRows,
                    rightKeyCols, mj.RightSource.Table?.Table,
                    leftKeyCols, mjLeftTable,
                    database, stats, mjLeftIsJoin, trace);
                rows = ApplyOuterJoinFloor(mj.Kind, rows, inputCardinality, trace);

                return (rows, new PlanCost
                {
                    EstimatedRows      = rows,
                    KvRangeScanEntries = inputCardinality + rightTableRows,
                    InMemoryRows       = sortMemory,
                });
            }

            case DerivedTableScanNode derivedScan:
                // A function in FROM arrives with its exact count as the row-count hint, and a derived
                // table with a query with the estimate of its plan.
                TraceFixed(trace, DerivedTableRowEstimator.RuleOf(derivedScan.BoundSource), inputCardinality, inputCardinality);
                return (inputCardinality, new PlanCost { EstimatedRows = inputCardinality });

            case SemiJoinNode semiJoin:
            {
                // The share of outer rows with a match. With distinct counts on both sides of a single
                // key, the containment rule: the side with fewer distinct values has all of them on
                // the other side, so a share min(1, ndv(inner) / ndv(outer)) of the outer rows match.
                // Without them, a semi join prices like a generic filter and an anti join keeps the
                // rest.
                long outerRows = SemiJoinOuterRows(semiJoin, inputCardinality);
                double matchShare = SemiJoinMatchShare(semiJoin, parameters, database, stats) ?? FilterSelectivity;
                double sel = semiJoin.Mode == SemiJoinMode.Semi ? matchShare : 1.0 - matchShare;
                sel = TracedConstant(trace, EstimateRule.SemiJoin, sel);
                long rows = Math.Max(1, (long)(outerRows * sel));
                trace?.Complete(EstimateFormula.Product, outerRows, rows);
                return (rows, SemiJoinCost(semiJoin, outerRows, rows, parameters, database, stats));
            }

            default:
                TraceFixed(trace, EstimateRule.PassThrough, inputCardinality, inputCardinality);
                return (inputCardinality, new PlanCost { EstimatedRows = inputCardinality });
        }
    }

    /// <summary>
    /// The inner rows one index probe of a semi or anti join reads, averaged over its outer rows. A probe
    /// reads the rows of its key in index order until one passes the inner filter, and all of them when
    /// none does: with <c>r</c> rows for the key and a share <c>p</c> of rows that pass, that is
    /// <c>(1 − (1 − p)^r) / p</c>, from one row with no filter to <c>r</c> under a filter that passes
    /// nothing. A key the inner side does not hold reads no row. The residual condition is not priced.
    /// A point lookup (<paramref name="point"/>) has one row for its key. Without a distinct count for
    /// the inner key, one row.
    ///
    /// <para>Counting one row for each probe priced <c>NOT IN (SELECT store_id FROM orders WHERE total
    /// &gt; 4990)</c> at 150 reads for 150 stores, where each probe read the 40 orders of its store.</para>
    /// </summary>
    private static double SemiJoinRowsPerProbe(
        SemiJoinNode node,
        bool point,
        long innerRows,
        Dictionary<string, ColumnValue>? parameters,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (stats is null || node.Spec.Keys.Count != 1)
            return 1.0;

        SemiJoinKey key = node.Spec.Keys[0];
        long? innerNdv = stats.GetColumnNdv(database, node.InnerTable, key.InnerColumn);
        if (innerNdv is not > 0)
            return 1.0;

        long? outerNdv = stats.GetColumnNdv(database, key.OuterTable, key.Outer.Column);
        double keyShare = outerNdv is > 0 ? Math.Min(1.0, (double)innerNdv.Value / outerNdv.Value) : 1.0;

        double rowsPerKey = point ? 1.0 : Math.Max(1.0, (double)innerRows / innerNdv.Value);
        double pass = node.Spec.InnerFilter is { } filter
            ? CardinalityEstimator.EstimateFilterSelectivity(filter, parameters, database, node.InnerTable, stats)
            : 1.0;

        double read = pass >= 1.0 ? 1.0
            : pass <= 0.0 ? rowsPerKey
            : Math.Min(rowsPerKey, (1.0 - Math.Pow(1.0 - pass, rowsPerKey)) / pass);

        return keyShare * read;
    }

    /// <summary>
    /// The outer rows of a semi or anti join: the join-order search's estimate of its input when the
    /// input is a join the search costed, else the input's annotated count. The annotation of an index
    /// nested-loop join counts one row for each of its outer rows, which is the number of its probes and
    /// can be far below its output; the search estimates the output itself.
    /// </summary>
    internal static long SemiJoinOuterRows(SemiJoinNode node, long inputCardinality) =>
        node.Input?.JoinOrderEstimatedRows is { } searchRows && searchRows >= 1
            ? (long)Math.Round(searchRows)
            : inputCardinality;

    /// <summary>
    /// The share of outer rows a semi join keeps, from the statistics of its single key, or null when the
    /// join has more than one key or a side has no distinct count.
    ///
    /// <para>The inner side is the subquery, so its filter counts: the inner distinct count is the count
    /// of keys the filtered rows hold (<see cref="ExpectedDistinctKeys"/> of the rows the filter keeps).
    /// Without it, <c>NOT IN (SELECT store_id FROM orders WHERE total &gt; 4990)</c> takes every store as
    /// matched, because the whole table holds every store, and estimates one row where most stores stay.</para>
    ///
    /// <para>When both key columns have most common values, the share comes from the two lists
    /// (<see cref="JoinKeyDistribution.SemiJoinMatchShare"/>): an outer value that holds most of the outer
    /// rows counts by its own share, matched or not, where the distinct-count ratio gives every value the
    /// same weight. Otherwise it is the containment rule <c>min(1, ndv(inner) / ndv(outer))</c>.</para>
    /// </summary>
    private static double? SemiJoinMatchShare(SemiJoinNode node, Dictionary<string, ColumnValue>? parameters, DatabaseDescriptor database, StatisticsManager? stats)
    {
        if (stats is null || node.Spec.Keys.Count != 1)
            return null;

        SemiJoinKey key = node.Spec.Keys[0];
        long? innerNdv = stats.GetColumnNdv(database, node.InnerTable, key.InnerColumn);
        long? outerNdv = stats.GetColumnNdv(database, key.OuterTable, key.Outer.Column);

        if (innerNdv is not > 0 || outerNdv is not > 0)
            return null;

        double innerDistinct = innerNdv.Value;
        double innerKeep = 1.0;
        long innerRows = stats.GetRowCountEstimate(database, node.InnerTable) ?? 0;

        if (node.Spec.InnerFilter is { } filter && innerRows > 0)
        {
            innerKeep = CardinalityEstimator.EstimateFilterSelectivity(filter, parameters, database, node.InnerTable, stats);
            innerDistinct = ExpectedDistinctKeys(innerRows * innerKeep, innerNdv.Value, innerRows);
        }

        if (innerRows > 0
            && CardinalityEstimator.EstimateJoinKeyDistribution(key.OuterTable, key.Outer.Column,
                stats.GetRowCountEstimate(database, key.OuterTable) ?? 0, database, stats) is { } outerDistribution
            && CardinalityEstimator.EstimateJoinKeyDistribution(node.InnerTable, key.InnerColumn, innerRows, database, stats) is { } innerDistribution
            && JoinKeyDistribution.SemiJoinMatchShare(outerDistribution, outerNdv.Value, innerDistribution, innerDistinct, innerRows, innerKeep) is { } share)
            return share;

        return Math.Min(1.0, innerDistinct / outerNdv.Value);
    }

    /// <summary>
    /// The cost of a semi or anti join node by the method it runs: a hash join reads the inner table once
    /// and holds its keys in memory; an index lookup probes the inner index once for each outer row, and
    /// reads inner rows (<see cref="SemiJoinRowsPerProbe"/>) when the index cannot answer alone
    /// (<see cref="SemiJoinExecutor.ProbeReadsRow"/>). A probe that scans (<see cref="SemiJoinExecutor.IsPointProbe"/>
    /// is false: a non-unique index, or a unique index with more key columns) reads an index entry and
    /// then the row for each row it reads.
    /// </summary>
    internal static PlanCost SemiJoinCost(
        SemiJoinNode node,
        long outerRows,
        long outputRows,
        Dictionary<string, ColumnValue>? parameters,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        long innerRows = stats?.GetRowCountEstimate(database, node.InnerTable) ?? DefaultTableRowCount;

        if (node.Method == SemiJoinMethod.IndexLookup && node.InnerIndex is { } index)
        {
            bool point = SemiJoinExecutor.IsPointProbe(index);
            bool readsRow = SemiJoinExecutor.ProbeReadsRow(node);
            long rowsRead = readsRow
                ? (long)Math.Ceiling(outerRows * SemiJoinRowsPerProbe(node, point, innerRows, parameters, database, stats))
                : 0;

            // NOT IN over a nullable inner column first reads the inner side for a NULL key.
            bool searchesNull = node.Mode == SemiJoinMode.NullAwareAnti && !node.Spec.InnerKeyNotNull;

            return new PlanCost
            {
                EstimatedRows        = outputRows,
                KvPointLookups       = outerRows,
                RowFetchesAfterIndex = rowsRead,
                KvRangeScanEntries   = (point ? 0 : rowsRead) + (searchesNull ? innerRows : 0),
            };
        }

        return new PlanCost
        {
            EstimatedRows      = outputRows,
            KvRangeScanEntries = innerRows,
            InMemoryRows       = innerRows + outerRows,
        };
    }

    /// <summary>
    /// A fixed per-node constant (the group-by, distinct or filter selectivity), recorded as the
    /// one factor of the node when a trace is given.
    /// </summary>
    private static double TracedConstant(EstimateTrace? trace, EstimateRule rule, double constant)
    {
        trace?.Factors.Add(new EstimateFactor { Rule = rule, Stage = EstimateStage.Node, Selectivity = constant, Raw = constant });
        return constant;
    }

    /// <summary>Records an estimate that no factor explains: a pass-through, a bound, a count the node knows.</summary>
    private static void TraceFixed(EstimateTrace? trace, EstimateRule rule, double baseRows, long rows)
    {
        if (trace is null)
            return;

        trace.Rule = rule;
        trace.Complete(EstimateFormula.Fixed, baseRows, rows);
    }

    // ─────────────────────────────────────────────────────────────────────────
    /// <summary>
    /// A left outer join emits every left row at least once, so its output can never be smaller
    /// than its left input: the inner estimate is raised to that floor. Nothing else in the cost
    /// model changes for the kind. The trace, when given, records the floor and the floored result.
    /// </summary>
    private static long ApplyOuterJoinFloor(JoinKind kind, long innerEstimate, long leftRows, EstimateTrace? trace = null)
    {
        long rows = kind == JoinKind.LeftOuter ? Math.Max(innerEstimate, leftRows) : innerEstimate;
        if (trace is not null && kind == JoinKind.LeftOuter)
        {
            trace.Floor = leftRows;
            trace.Estimate = rows;
        }
        return rows;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Join step cost
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Weight of one hash-table row against one row read from KV. The in-memory build costs a
    /// tenth of a scan, the same ratio the plan annotation of <see cref="HashJoinNode"/> implies.
    /// </summary>
    internal const double HashTableRowWeight = 0.1;

    /// <summary>
    /// Weight of one row a sort keeps against one row read from KV: the in-memory weight of
    /// <see cref="PlanCost.Total"/>, the price the <see cref="SortNode"/> annotation charges.
    /// </summary>
    internal const double SortRowWeight = 0.1;

    /// <summary>
    /// Cost of one hash-join step: one scan of the right input, one probe for each left row, and a
    /// hash table on the smaller side. The <paramref name="leftRows"/> term is what makes the join
    /// order matter: the left input of a step is the intermediate result of the steps before it,
    /// so the total over a plan is the scan costs plus the size of each intermediate result.
    /// </summary>
    internal static double HashJoinStepCost(double leftRows, double rightRows, double rightScanCost) =>
        rightScanCost + leftRows + Math.Min(leftRows, rightRows) * HashTableRowWeight;

    /// <summary>
    /// Cost of one probe of a unique index, in rows read from storage, before the row it returns
    /// and beyond the unit every left row pays. Measured on the retail data set at
    /// scale 4, memory storage: a scanned row costs about 0.55 µs, and the join over
    /// customers (8,000 rows) timed equal to the hash join at 7,801 left rows with 2,180 distinct
    /// keys (27.9 ms against 26.6 ms) and 24 percent under it at 3,869 rows with 1,338 keys
    /// (10.3 ms against 13.6 ms). Both solve to three rows for the probe: the hash join costs
    /// 8,000 + 7,801 + 780 units, the lookup 7,801 + 2,180 · (3 + 1).
    /// </summary>
    internal const double UniqueProbeWeight = 3.0;

    /// <summary>
    /// Cost of one probe of a non-unique index, in rows read from storage, before the rows it
    /// returns and beyond the unit every left row pays. Measured as
    /// <see cref="UniqueProbeWeight"/>: a batched bounded scan costs about 10 µs for each distinct
    /// key with its 2.4 rows fetched, 16 rows for the probe alone. The break-even against a hash
    /// join solves to between 14 and 22: a probe into order_items (57,273 rows, 2.4 for each key)
    /// beat the hash join at 1,915 left rows (33 ms against 40 ms) and lost at 3,869 (55 ms against
    /// 46 ms); one into shipments (20,410 rows, 0.85 for each key) lost already at 1,915 (21 ms
    /// against 16 ms). Each row the probe returns costs one more unit, as the fetch of a unique
    /// probe's row does. The rows a bounded scan returns are not priced at the two reads the leaf
    /// model charges a range scan for each row (the index entry and the row fetch): measured on the
    /// Join Order Benchmark at scale 0.003, that price moved eight plans away from one probe of a
    /// popular key toward many probes of small keys and small hash builds, cut their rows read by
    /// up to a third, and made every one of them two to three times slower, because one bounded
    /// scan that returns a thousand rows costs far less time than a thousand units of this model
    /// say, while each extra probe pays its own round trip.
    /// </summary>
    internal const double RangeProbeWeight = 16.0;

    /// <summary>
    /// Cost of one left row of an index-lookup join, as a share of the unit a hash join pays for
    /// each left row (<see cref="HashJoinStepCost"/>): the price of a hit in the join's memo. A hit
    /// pairs the row with rows already in memory as a hash probe does, but finds them through a
    /// dictionary on the one key value instead of a hash table over extracted key arrays. Measured
    /// on the JOB data set at scale 0.003, memory storage: one join step over
    /// a unique index, forced as a lookup join and as a hash join, on five left inputs whose keys
    /// repeat 1 to 14 times, at five to seven sizes each, with the left scan timed alone and
    /// subtracted. The fit gives 0.32 µs for a memo hit with the pair it emits against 0.51 µs for
    /// a hash probe with its pair, a share of 0.62 (0.67 on the medians of the runs), and 4 to
    /// 9 µs for a unique probe with its row. A hit priced at 0.1 made a large join followed by
    /// memoized lookups look almost free, and the search moved selective tables to the end; at its
    /// measured share a left row of a lookup join still pays two thirds of a hash join's.
    /// </summary>
    internal const double MemoHitWeight = 0.65;

    /// <summary>
    /// Cost of one index-lookup join step: <see cref="MemoHitWeight"/> for each left row, the price
    /// of a hit in the join's memo, which pairs the row with rows already in memory as a hash probe
    /// does; plus, for each distinct key of the left input, one probe and the rows it returns. The
    /// probe is a point read (<see cref="UniqueProbeWeight"/>) or a bounded scan
    /// (<see cref="RangeProbeWeight"/>), and each row it returns costs one row fetch. The distinct
    /// keys are <see cref="ExpectedDistinctKeys"/> of the left rows that hold a key: the rows of the
    /// key's table in the left input (<see cref="IndexLookupProfile.LeftKeyRows"/>, which the
    /// join-order search bounds so that rows a later join multiplied do not probe again), times the
    /// column's non-NULL share (<see cref="IndexLookupProfile.LeftNonNullFraction"/>: a left row whose
    /// key is NULL probes nothing). The memo
    /// (<see cref="IndexNestedLoopJoinOperator.ProbeMemoMaxRows"/>) holds the rows of the probed
    /// keys; when they would not fit, a repeated key probes again, so every left row is a probe.
    ///
    /// <para>When a join equality stays outside the probe key
    /// (<see cref="IndexLookupProfile.ResidualEquality"/>), the join also pays for each pair past the
    /// first that a left row forms, at <see cref="NestedLoopPairWeight"/>: the pair is built in memory and
    /// the <c>ON</c> rejects it, where a hash join finds the matches through the whole key. Measured with
    /// 4,000 rows on each side, memory storage: a rejected pair costs 0.18 µs and a scanned row 1.77 µs,
    /// and with 1,000 rows for each probed key the probes took 714 ms against 7 ms for the hash join. With
    /// no such equality both joins form the same pairs, and neither price counts them. The rows that the
    /// right filter removes before the pairs are still counted.</para>
    /// </summary>
    internal static double IndexLookupJoinStepCost(double leftRows, IndexLookupProfile probe)
    {
        double matches = Math.Max(1.0, probe.MatchesPerProbe);
        double nonNull = Math.Clamp(probe.LeftNonNullFraction, 0.0, 1.0);
        double keyedRows = leftRows * nonNull;
        double keyRows = double.IsPositiveInfinity(probe.LeftKeyRows) ? keyedRows : Math.Min(keyedRows, probe.LeftKeyRows * nonNull);
        double probes = ExpectedDistinctKeys(keyRows, probe.LeftKeyDistinct, probe.LeftTableRows);

        if (probes * matches > IndexNestedLoopJoinOperator.ProbeMemoMaxRows)
            probes = keyedRows;

        double weight = probe.PointLookup ? UniqueProbeWeight : RangeProbeWeight;
        double rejectedPairs = probe.ResidualEquality ? keyedRows * (matches - 1.0) : 0.0;

        return leftRows * MemoHitWeight + probes * (weight + matches) + rejectedPairs * NestedLoopPairWeight;
    }

    /// <summary>
    /// The distinct keys expected among <paramref name="rows"/> rows of a table of
    /// <paramref name="tableRows"/> rows whose key column has <paramref name="distinct"/> values:
    /// <c>distinct · (1 − (1 − rows / tableRows)^(tableRows / distinct))</c>, the count of values
    /// that a sample of the rows reaches when the rows of one value are spread over the table
    /// (the same estimate PostgreSQL applies to a grouped column under a restriction). It is at
    /// most <c>min(rows, distinct)</c>, the bound the step cost used before: that bound counts
    /// every left row as a new key until the column runs out of them, so a cast table joined for
    /// a few hundred movies probed one person for each of its thousands of rows, while its people
    /// repeat and the memo answers the repeats. Without a table row count the bound stands, and
    /// without a distinct count every row is a key. The estimate still assumes that the rows of
    /// one key are spread evenly: a column whose popular keys concentrate in the rows a filter
    /// keeps repeats more than it says.
    /// </summary>
    internal static double ExpectedDistinctKeys(double rows, double distinct, double tableRows)
    {
        if (rows <= 0 || double.IsPositiveInfinity(distinct))
            return Math.Max(0.0, rows);

        if (!(tableRows > distinct) || double.IsPositiveInfinity(tableRows))
            return Math.Min(rows, distinct);

        if (rows >= tableRows)
            return distinct;

        return distinct * (1.0 - Math.Pow(1.0 - rows / tableRows, tableRows / distinct));
    }

    /// <summary>
    /// The <see cref="IndexLookupProfile"/> of a probe into <paramref name="rightTable"/> through the first
    /// <paramref name="boundColumns"/> key columns of <paramref name="index"/>, driven by
    /// <paramref name="leftKeys"/>, the left columns that bind them. A constant that binds a column is not
    /// a left key, because it is the same for every probe.
    ///
    /// <para><b>Rows of one probe.</b> A unique index with every key column bound returns one row. Any
    /// other probe returns the table's rows over the distinct count of the bound prefix
    /// (<see cref="KnownMatchesPerProbe"/>). Without that count a non-unique index is priced at one row.
    /// A prefix of a unique index is priced as if each key column had an equal part in the uniqueness: of
    /// <c>k</c> key columns with <c>b</c> bound, <c>rows^(1 − b / k)</c>. A unique key of two columns
    /// repeats its first one, so one row would be a guess the schema contradicts.</para>
    ///
    /// <para><b>Keys of the left input.</b> The distinct count of the left columns in their table (the
    /// table's rows when they are a unique key), and the table's row count, from which the step cost
    /// estimates the distinct keys among the rows a step has (<see cref="ExpectedDistinctKeys"/>); both
    /// are unbounded when the table or its count is unknown. The left table is the table of the column,
    /// not of the whole left input: a join before this step can only reduce the rows the column's table
    /// still has, and the join-order search applies that reduction when it prices the step
    /// (<see cref="JoinEnumerator"/>). Left columns from several tables multiply the counts of their
    /// tables, and there is then no one table to sample from.</para>
    ///
    /// <para><b>Known keys.</b> When the values of the one left column are known
    /// (<paramref name="knownKeys"/>, read at plan time by <see cref="PlanTimeLeafLookup"/>), the distinct
    /// keys are the known keys, and a range probe on that column alone returns the mean of those keys'
    /// shares of the right column, from its histogram.</para>
    /// </summary>
    internal static IndexLookupProfile EstimateIndexLookupProfile(
        TableDescriptor rightTable,
        TableIndexSchema index,
        int boundColumns,
        IReadOnlyList<JoinProbeLeftKey> leftKeys,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        IReadOnlyList<ColumnValue>? knownKeys = null)
    {
        bool pointLookup = index.Type == IndexType.Unique && boundColumns == index.Columns.Length;
        bool keysKnown = knownKeys is { Count: > 0 } && leftKeys.Count == 1;

        double matches = 1.0;
        if (!pointLookup)
        {
            long rightRows = stats?.GetRowCountEstimate(database, rightTable) ?? DefaultTableRowCount;

            if (KnownMatchesPerProbe(rightTable, index, boundColumns, database, stats) is { } known)
                matches = known;
            else if (index.Type == IndexType.Unique)
                matches = Math.Max(1.0, Math.Pow(rightRows, 1.0 - (double)boundColumns / index.Columns.Length));

            if (keysKnown
                && boundColumns == 1
                && stats?.GetColumnHistogram(database, rightTable, index.Columns[0]) is { } histogram
                && CardinalityEstimator.KeyShareSelectivity(histogram, knownKeys!) is { } share)
            {
                matches = Math.Max(1.0, rightRows * share);
            }
        }

        // The keys are known one by one, so the distinct count is exact and needs no sampling estimate.
        if (keysKnown)
            return new IndexLookupProfile(pointLookup, matches, knownKeys!.Count);

        double leftDistinct = 1.0;
        double leftTableRows = double.PositiveInfinity;
        double leftNonNull = 1.0;
        int leftSources = 0;

        for (int i = 0; i < leftKeys.Count; i++)
        {
            string alias = leftKeys[i].Alias;
            if (IsRepeatedAlias(leftKeys, i))
                continue;

            leftSources++;

            if (leftKeys[i].Table is not { } leftTable)
            {
                leftDistinct = double.PositiveInfinity;
                continue;
            }

            List<string> columns = [];
            for (int j = i; j < leftKeys.Count; j++)
            {
                if (string.Equals(leftKeys[j].Alias, alias, StringComparison.OrdinalIgnoreCase))
                    columns.Add(leftKeys[j].Column);
            }

            long leftRows = stats?.GetRowCountEstimate(database, leftTable) ?? DefaultTableRowCount;
            leftNonNull *= CardinalityEstimator.NonNullFraction(leftTable, columns, database, stats);

            if (CardinalityEstimator.EstimateTupleDistinctCount(leftTable, columns, leftRows, database, stats) is not ({ } distinct and > 0))
            {
                leftDistinct = double.PositiveInfinity;
                continue;
            }

            leftDistinct *= distinct;
            leftTableRows = Math.Max(leftRows, distinct);
        }

        if (leftSources != 1 || double.IsPositiveInfinity(leftDistinct))
            leftTableRows = double.PositiveInfinity;

        return new IndexLookupProfile(pointLookup, matches, leftDistinct, leftNonNull, leftTableRows);
    }

    private static bool IsRepeatedAlias(IReadOnlyList<JoinProbeLeftKey> leftKeys, int position)
    {
        for (int i = 0; i < position; i++)
        {
            if (string.Equals(leftKeys[i].Alias, leftKeys[position].Alias, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>
    /// The rows that one probe through the first <paramref name="boundColumns"/> key columns of
    /// <paramref name="index"/> returns on average: the table's rows over the distinct count of the prefix
    /// (<see cref="CardinalityEstimator.EstimatePrefixDistinctCount"/>). Null when no statistic gives that
    /// count, so that <see cref="JoinIndexProbeSelector"/> compares two indexes by statistics only.
    /// </summary>
    internal static double? KnownMatchesPerProbe(
        TableDescriptor rightTable,
        TableIndexSchema index,
        int boundColumns,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        long rightRows = stats?.GetRowCountEstimate(database, rightTable) ?? DefaultTableRowCount;
        long? distinct = CardinalityEstimator.EstimatePrefixDistinctCount(rightTable, index, boundColumns, rightRows, database, stats);

        return distinct is > 0 ? Math.Max(1.0, (double)rightRows / distinct.Value) : null;
    }

    /// <summary>
    /// Weight of one left × right pair a nested-loop join compares in memory against one row read
    /// from KV: the same in-memory weight as a hash-table row (<see cref="HashTableRowWeight"/>).
    /// </summary>
    internal const double NestedLoopPairWeight = 0.1;

    /// <summary>
    /// Cost of one nested-loop join step: one read of the right input, then one in-memory
    /// comparison for each left × right pair. The operator reads a base-table right side from
    /// storage once and replays it for the other left rows (<see cref="NestedLoopInnerSpool"/>),
    /// so the right read is not multiplied by the left rows. <paramref name="rightRows"/> is the
    /// right input after its pushed filter, which is what the spool holds. The builder uses this
    /// step when no conjunct of the <c>ON</c> is an equi-key, so it decides the join order, not the
    /// operator. A right filter with a volatile function still re-reads per left row; that case
    /// is rare and is not priced separately.
    /// </summary>
    internal static double NestedLoopJoinStepCost(double leftRows, double rightRows, double rightScanCost) =>
        rightScanCost + Math.Max(1.0, leftRows) * Math.Max(1.0, rightRows) * NestedLoopPairWeight;

    /// <summary>
    /// The rule that selects a hash join over an index-lookup join. <see cref="JoinEnumerator"/>
    /// and <see cref="JoinQueryPlanner"/> both call it, so the join order is costed with the
    /// operator that the builder then builds. Hash wins only when it is strictly cheaper.
    /// </summary>
    internal static bool PrefersHashOverIndexLookup(double leftRows, double rightRows, double rightScanCost, IndexLookupProfile probe) =>
        HashJoinStepCost(leftRows, rightRows, rightScanCost) < IndexLookupJoinStepCost(leftRows, probe);

    /// <summary>
    /// The operator that the builder selects for one join step: an index-lookup join when the right
    /// table has an index on a key column (<paramref name="indexLookup"/> is its profile) and hash
    /// is not strictly cheaper (<see cref="PrefersHashOverIndexLookup"/>), else a hash join when a
    /// conjunct is an equi-key, else a nested loop. This is the order of the checks in
    /// <see cref="JoinQueryPlanner"/>, so with the same inputs the enumerator and the builder select
    /// the same operator.
    /// </summary>
    internal static JoinStepOperator SelectJoinStepOperator(
        double leftRows,
        double rightRows,
        double rightScanCost,
        bool hasEquiKey,
        IndexLookupProfile? indexLookup)
    {
        if (indexLookup is { } probe && !(hasEquiKey && PrefersHashOverIndexLookup(leftRows, rightRows, rightScanCost, probe)))
            return JoinStepOperator.IndexLookup;

        return hasEquiKey ? JoinStepOperator.Hash : JoinStepOperator.NestedLoop;
    }

    /// <summary>
    /// Cost of joining a right input to a left input of <paramref name="leftRows"/> rows, with the
    /// operator that <see cref="SelectJoinStepOperator"/> selects.
    /// </summary>
    internal static double JoinStepCost(
        double leftRows,
        double rightRows,
        double rightScanCost,
        bool hasEquiKey,
        IndexLookupProfile? indexLookup) =>
        SelectJoinStepOperator(leftRows, rightRows, rightScanCost, hasEquiKey, indexLookup) switch
        {
            JoinStepOperator.IndexLookup => IndexLookupJoinStepCost(leftRows, indexLookup!.Value),
            JoinStepOperator.Hash => HashJoinStepCost(leftRows, rightRows, rightScanCost),
            _ => NestedLoopJoinStepCost(leftRows, rightRows, rightScanCost),
        };

    // ─────────────────────────────────────────────────────────────────────────
    // Join-key helpers
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Strips "alias." qualifiers from a list of qualified column names (e.g. "a.id" → "id").
    /// Returns a new list; input is not modified.
    /// </summary>
    private static IReadOnlyList<string> StripQualifiers(IReadOnlyList<string> qualifiedColumns)
    {
        string[] result = new string[qualifiedColumns.Count];
        for (int i = 0; i < qualifiedColumns.Count; i++)
        {
            int dot = qualifiedColumns[i].IndexOf('.');
            result[i] = dot < 0 ? qualifiedColumns[i] : qualifiedColumns[i][(dot + 1)..];
        }
        return result;
    }

    /// <summary>
    /// Resolves the table of the left join key, for the unique-key and NDV rules of
    /// <see cref="CardinalityEstimator.EstimateJoinCardinality"/>.
    ///
    /// <para>A scan input (through Filter, Project, Limit and Sort) has one table, and that is the
    /// answer. A join input holds several tables; there the qualifier of the left key names the
    /// one it comes from, when every key names the same alias, and <paramref name="isJoinResult"/>
    /// is true. Such a table gives the key's distinct count, never the unique-key shortcut: an
    /// earlier join can repeat each row of the table, so a key that is unique in the table is not
    /// unique in the join input. Without the alias rule a join over a join had no left table at
    /// all and fell back to the fixed selectivity. The join-order enumerator estimates each set of
    /// tables from the tables alone (<see cref="JoinEnumerator.EstimateSubsetRows"/>); this
    /// annotation still comes from different code, so the two estimates can differ.</para>
    /// </summary>
    internal static TableDescriptor? TryResolveLeftTable(
        PhysicalPlanNode? input,
        IReadOnlyList<string> leftKeys,
        out bool isJoinResult)
    {
        isJoinResult = false;
        PhysicalPlanNode? current = input;

        while (current is not null)
        {
            if (current is TableScanNode { BoundSource: { } tsSrc })
                return tsSrc.Table;
            if (current is IndexRangeScanNode { BoundSource: { } irsSrc })
                return irsSrc.Table;
            if (current is IndexInListScanNode { BoundSource: { } ilsSrc })
                return ilsSrc.Table;
            if (current is FilterNode or SubqueryFilterNode or ProjectNode or LimitNode or SortNode)
            {
                current = current.Input;
                continue;
            }
            break;
        }

        string? alias = CommonQualifier(leftKeys);
        TableDescriptor? table = alias is null ? null : FindTableByAlias(input, alias);
        isJoinResult = table is not null;
        return table;
    }

    /// <summary>The alias that qualifies every key, or null when a key is bare or the keys name two aliases.</summary>
    private static string? CommonQualifier(IReadOnlyList<string> keys)
    {
        string? alias = null;

        foreach (string key in keys)
        {
            int dot = key.IndexOf('.');
            if (dot <= 0 || dot >= key.Length - 1)
                return null;

            string qualifier = key[..dot];

            if (alias is null)
                alias = qualifier;
            else if (!string.Equals(alias, qualifier, StringComparison.OrdinalIgnoreCase))
                return null;
        }

        return alias;
    }

    /// <summary>
    /// Finds the table that <paramref name="alias"/> names inside a left-deep join input: a scan
    /// leaf on the left spine, or the right input of a join on it. Null for a derived source.
    /// </summary>
    private static TableDescriptor? FindTableByAlias(PhysicalPlanNode? input, string alias)
    {
        PhysicalPlanNode? current = input;

        while (current is not null)
        {
            BoundTableSource? candidate = current switch
            {
                TableScanNode { BoundSource: { } source } => source,
                IndexRangeScanNode { BoundSource: { } source } => source,
                IndexInListScanNode { BoundSource: { } source } => source,
                NestedLoopJoinNode nlj => nlj.RightSource.Table,
                IndexNestedLoopJoinNode inlj => inlj.RightSource,
                HashJoinNode hj => hj.BuildSource.Table,
                MergeJoinNode mj => mj.RightSource.Table,
                _ => null,
            };

            if (candidate is not null && string.Equals(candidate.Alias, alias, StringComparison.OrdinalIgnoreCase))
                return candidate.Table;

            current = current.Input;
        }

        return null;
    }

    /// <summary>
    /// The rows of a nested-loop join with no equality whose <c>ON</c> bounds a column of the right side from
    /// both ends, such as <c>JOIN numbers n ON n.n &gt;= s.lo AND n.n &lt;= s.hi</c>: left × right × one
    /// <see cref="CardinalityEstimator.RangeJoinSelectivity"/> for each range, times one
    /// <see cref="CardinalityEstimator.FallbackSelectivity"/> when other conjuncts remain (see
    /// <see cref="CardinalityEstimator.CountJoinRanges"/>). Null when the <c>ON</c> holds no range; the caller then
    /// keeps the general join estimate, whose fallback prices the whole predicate at a tenth of the cross product.
    /// </summary>
    private static long? EstimateRangeJoin(NestedLoopJoinNode nlj, long leftRows, long rightRows, EstimateTrace? trace)
    {
        List<NodeAst> conjuncts = [];
        PredicateAnalyzer.CollectAndConjuncts(nlj.OnPredicate, conjuncts);

        (int ranges, int others) = CardinalityEstimator.CountJoinRanges(conjuncts, [nlj.RightSource.Alias]);
        if (ranges == 0)
            return null;

        double sel = Math.Pow(CardinalityEstimator.RangeJoinSelectivity, ranges)
                   * (others > 0 ? CardinalityEstimator.FallbackSelectivity : 1.0);

        long rows = Math.Max(1, (long)((double)leftRows * rightRows * sel));

        if (trace is not null)
        {
            for (int i = 0; i < ranges; i++)
                trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.JoinRange, Stage = EstimateStage.Join, Selectivity = CardinalityEstimator.RangeJoinSelectivity, Raw = CardinalityEstimator.RangeJoinSelectivity });

            if (others > 0)
                trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.JoinFallback, Stage = EstimateStage.Join, Selectivity = CardinalityEstimator.FallbackSelectivity, Raw = CardinalityEstimator.FallbackSelectivity });

            trace.RightRows = rightRows;
            trace.Complete(EstimateFormula.JoinProduct, leftRows, rows);
        }

        return rows;
    }

    /// <summary>
    /// Extracts unqualified column names on both sides of equi-conjuncts in an NLJ ON predicate,
    /// and the left keys as written (with their qualifier, which names the left table).
    /// Only top-level AND conjuncts of the form "X.col = rightAlias.col" (or reversed) are extracted.
    /// Returns empty lists when the predicate contains no recognizable equi-keys.
    /// Non-Identifier operands (expressions, subqueries) are skipped, so a complex ON predicate
    /// yields empty lists → NLJ falls back to <see cref="CardinalityEstimator.FallbackSelectivity"/>
    /// while hash/merge join (which use explicit node key columns) do not. Spec invariant
    /// "identical cardinality across hash/merge/NLJ" holds for simple Identifier=Identifier equi-joins.
    /// </summary>
    private static (IReadOnlyList<string> LeftCols, IReadOnlyList<string> RightCols, IReadOnlyList<string> LeftKeys)
        ExtractNljEquiKeyColumns(NodeAst onPredicate, string rightAlias)
    {
        var conjuncts = new List<NodeAst>();
        PredicateAnalyzer.CollectAndConjuncts(onPredicate, conjuncts);

        var leftCols  = new List<string>();
        var rightCols = new List<string>();
        var leftKeys  = new List<string>();
        string prefix = rightAlias + ".";

        foreach (NodeAst c in conjuncts)
        {
            if (c.nodeType != NodeType.ExprEquals) continue;
            if (c.leftAst?.nodeType  != NodeType.Identifier) continue;
            if (c.rightAst?.nodeType != NodeType.Identifier) continue;
            string? leftText  = c.leftAst.yytext;
            string? rightText = c.rightAst.yytext;
            if (leftText is null || rightText is null) continue;

            if (rightText.StartsWith(prefix, StringComparison.Ordinal))
            {
                // "leftAlias.col = rightAlias.col" — the common orientation
                rightCols.Add(rightText[prefix.Length..]);
                int dot = leftText.IndexOf('.');
                leftCols.Add(dot < 0 ? leftText : leftText[(dot + 1)..]);
                leftKeys.Add(leftText);
            }
            else if (leftText.StartsWith(prefix, StringComparison.Ordinal))
            {
                // "rightAlias.col = leftAlias.col" — reversed
                rightCols.Add(leftText[prefix.Length..]);
                int dot = rightText.IndexOf('.');
                leftCols.Add(dot < 0 ? rightText : rightText[(dot + 1)..]);
                leftKeys.Add(rightText);
            }
        }
        return (leftCols, rightCols, leftKeys);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Helpers
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// The rows an IN-list scan returns: <see cref="CardinalityEstimator.EstimateInListRows"/> for
    /// its values, times the share of the table its equality prefix keeps when each value is a range
    /// seek. The prefix is priced by <see cref="PrefixEqualitySelectivity"/>, the rule that prices
    /// the prefix of a range step, so an IN list and a range scan on the same prefix weigh it the
    /// same and the comparison between them turns on the list alone. Without statistics the prefix
    /// takes <see cref="CardinalityEstimator.FallbackSelectivity"/>, as an unpriced prefix of a range
    /// step does. Every planner site that prices an IN list calls this, so a site cannot price a
    /// list without its prefix.
    /// </summary>
    internal static long EstimateInListScanRows(
        IndexInListScanNode node,
        long tableRowCount,
        DatabaseDescriptor database,
        TableDescriptor? table,
        StatisticsManager? stats,
        EstimateTrace? trace = null)
    {
        bool pointLookup = node.IsPointLookup;
        double prefixSelectivity = 1.0;

        if (!pointLookup && node.Prefix.Count > 0)
        {
            if (stats is not null && table is not null)
            {
                ColumnValue[] prefixValues = new ColumnValue[node.Prefix.Count];
                for (int i = 0; i < prefixValues.Length; i++)
                    prefixValues[i] = node.Prefix[i];

                prefixSelectivity = PrefixEqualitySelectivity(
                    node.Index.Columns[..prefixValues.Length], prefixValues, stats, database, table, trace);
            }
            else
            {
                prefixSelectivity = CardinalityEstimator.FallbackSelectivity;
            }
        }

        return CardinalityEstimator.EstimateInListRows(
            node.ColumnName, node.Values, pointLookup, tableRowCount, database, table, stats, trace, prefixSelectivity);
    }

    /// <summary>
    /// The rows an index range scan returns: an equality prefix through the key or column
    /// distinct counts, a range column through its histogram or its min/max, fixed constants
    /// without statistics. <paramref name="trace"/>, when given, receives each of those factors
    /// and the formula. The equality forms divide the table rows by the distinct count, and the
    /// trace marks those factors as divided, because the product by the inverse differs in the
    /// last bit and the truncation to whole rows can see it.
    ///
    /// <para>The equalities are priced as the filter estimate prices the same predicate. An equality
    /// on one key column with heavy values (a most-common-value list, or values that fill whole
    /// histogram buckets) takes the share of its value
    /// (<see cref="CardinalityEstimator.IndexKeyEqualitySelectivity"/>), so a common value and a rare
    /// one get different estimates through an index too. Equalities on several key columns take
    /// <c>1 / KeyNdv</c>, else the product over the columns
    /// (<see cref="IndependentKeyEqualitySelectivity"/>). A column without heavy values keeps the
    /// distinct-count form.</para>
    /// </summary>
    internal static long EstimateRangeScanRows(
        IndexRangeScanNode node,
        long tableRowCount,
        CamusDBOptions options,
        StatisticsManager? stats = null,
        DatabaseDescriptor? database = null,
        TableDescriptor? table = null,
        EstimateTrace? trace = null)
    {
        long rows = EstimateRangeScanRowsCore(node, tableRowCount, stats, database, table, trace, out EstimateFormula formula);
        trace?.Complete(formula, tableRowCount, rows);
        return rows;
    }

    private static long EstimateRangeScanRowsCore(
        IndexRangeScanNode node,
        long tableRowCount,
        StatisticsManager? stats,
        DatabaseDescriptor? database,
        TableDescriptor? table,
        EstimateTrace? trace,
        out EstimateFormula formula)
    {
        formula = EstimateFormula.Product;
        bool hasFrom = node.FromBound is not null;
        bool hasTo   = node.ToBound   is not null;

        if (stats is not null && database is not null && table is not null
            && node.Index.Columns is { Length: > 0 })
        {
            int fromLen = node.FromBound?.Values.Length ?? 0;
            int toLen   = node.ToBound?.Values.Length   ?? 0;

            // A degenerate equality range is one where every bound position has from==to and both
            // sides are inclusive — e.g. a single-column String/Id equality or a composite equality
            // such as (tenant, status) = (v1, v2). RangeFraction(v, v) ≈ 0 → 1 row for numeric
            // types, and the histogram/min-max paths both collapse to 0 for any type, so all such
            // lookups must be priced via NDV rather than the range path.
            //
            // Detect: same bound length, both inclusive, and every value pair compares equal.
            bool isFullEquality = fromLen > 0 && fromLen == toLen
                && node.FromInclusive && node.ToInclusive;
            if (isFullEquality)
            {
                for (int i = 0; i < fromLen; i++)
                {
                    if (node.FromBound!.Values[i].CompareTo(node.ToBound!.Values[i]) != 0)
                    {
                        isFullEquality = false;
                        break;
                    }
                }
            }

            if (isFullEquality)
            {
                // Price via composite KeyNdv for the full prefix, then single-column NDV, then
                // NDV product as successive fallbacks. A column with heavy values prices its value
                // by the share the filter estimate gives it, in the one-column form and in the
                // product, as the filter does for the same equalities.
                string[] eqCols = node.Index.Columns[..Math.Min(fromLen, node.Index.Columns.Length)];
                ColumnValue[] eqValues = node.FromBound!.Values;

                if (eqCols.Length > 1)
                {
                    long? keyNdv = HoldsNull(eqValues, eqCols.Length) ? null : stats.GetKeyNdv(database, table, eqCols);
                    if (keyNdv is { } kn && kn > 0)
                        return DividedRows(tableRowCount, kn, EstimateRule.IndexEqualityKeyNdv, string.Join(",", eqCols), eqCols.Length, trace);

                    if (IndependentKeyEqualitySelectivity(eqCols, eqValues, EstimateRule.IndexEqualityNdvProduct, stats, database, table, trace) is { } productSel)
                        return Math.Max(1, (long)(tableRowCount * productSel));
                }
                else
                {
                    if (CardinalityEstimator.IndexKeyEqualitySelectivity(eqValues[0], eqCols[0], database, table, stats, trace) is { } share)
                        return Math.Max(1, (long)(tableRowCount * share));

                    long? colNdv = stats.GetColumnNdv(database, table, eqCols[0]);
                    if (colNdv is { } cn && cn > 0)
                        return DividedRows(tableRowCount, cn, EstimateRule.IndexEqualityNdv, eqCols[0], 1, trace);
                }
                // Fall through to general path when no NDV stats are available.
            }

            // The range column is the first key column after the equality prefix. The planner's
            // count locates it exactly: the prefix-only step [v, next(v)) has the shape of a range on
            // its last prefix column, and a prefix plus a range carries the range value in only one
            // of the two bounds. A node built without the matcher (no count) infers the prefix from
            // the bound shape: every bound column but the last.
            int boundLen = Math.Max(fromLen, toLen);
            int keyColumnCount = node.Index.Columns.Length;
            int plannerPrefix = node.EqualityPrefixLength > 0 && node.EqualityPrefixLength <= boundLen && node.EqualityPrefixLength <= keyColumnCount
                ? node.EqualityPrefixLength
                : 0;

            int rangeColIdx = plannerPrefix > 0
                ? (plannerPrefix == boundLen ? plannerPrefix - 1 : plannerPrefix)
                : Math.Max(0, boundLen - 1);
            int equalityPrefixLen = rangeColIdx; // number of columns BEFORE the range column

            // True when the bounds on the range column pin one value: the last column of a
            // prefix-only step, or an inclusive [v, v] on an inferred node. Without a histogram or
            // min/max for that column, its distinct count prices it, as an equality in the filter
            // is priced; the fixed range constant would price every such seek alike, and a step
            // that binds one more column, priced by its histogram, would then lose to it.
            bool rangeColumnIsEquality = plannerPrefix > 0 ? rangeColIdx < plannerPrefix : isFullEquality;

            double prefixSel = 1.0;
            if (equalityPrefixLen > 0 && rangeColIdx < keyColumnCount)
            {
                string[] prefixCols = node.Index.Columns[..equalityPrefixLen];

                // The prefix columns hold the same values in both bounds; a bound shorter than the
                // prefix (an inferred node with one side) does not hold them all.
                ColumnValue[] prefixValues = fromLen >= equalityPrefixLen ? node.FromBound!.Values : node.ToBound!.Values;
                prefixSel = PrefixEqualitySelectivity(prefixCols, prefixValues, stats, database, table, trace);
            }

            // Range column bounds (null = open on that side), in value order: the scan bounds are in
            // the key order of the index, so a descending range column holds its high value in the
            // start bound and its low value in the end bound.
            ColumnValue? rangeFrom = (hasFrom && rangeColIdx < fromLen) ? node.FromBound!.Values[rangeColIdx] : null;
            ColumnValue? rangeTo   = (hasTo   && rangeColIdx < toLen)   ? node.ToBound!.Values[rangeColIdx]   : null;
            bool rangeFromInclusive = node.FromInclusive;
            bool rangeToInclusive = node.ToInclusive;
            if (rangeColIdx < keyColumnCount && node.Index.DirectionAt(rangeColIdx) == OrderType.Descending)
            {
                (rangeFrom, rangeTo) = (rangeTo, rangeFrom);
                (rangeFromInclusive, rangeToInclusive) = (rangeToInclusive, rangeFromInclusive);
            }

            if (rangeColIdx < keyColumnCount)
            {
                string rangeCol = node.Index.Columns[rangeColIdx];

                // Histogram-based (most accurate).
                ColumnHistogram? hist = stats.GetColumnHistogram(database, table, rangeCol);
                if (hist is not null && hist.TotalRows > 0)
                {
                    ScalarBound? fb = rangeFrom is not null ? ScalarBound.FromColumnValue(rangeFrom) : null;
                    ScalarBound? tb = rangeTo   is not null ? ScalarBound.FromColumnValue(rangeTo)   : null;
                    // The range column is the terminal component of its bound, so the scan's
                    // composite inclusivity flags apply to it directly; an inclusive lower
                    // bound keeps the equality mass at the bound value.
                    double histSel = CardinalityEstimator.EstimateRangeFraction(
                        fb, rangeFromInclusive, tb, rangeToInclusive, rangeCol, database, table, stats, trace, EstimateStage.Index);
                    return Math.Max(1, (long)(tableRowCount * prefixSel * histSel));
                }

                // Min/max linear interpolation.
                ColumnMinMax? mm = stats.GetColumnMinMax(database, table, rangeCol);
                if (mm?.Min is not null && mm.Max is not null)
                {
                    double? realSel = ComputeSelectivityFromMinMax(mm.Min, mm.Max, rangeFrom, rangeTo);
                    if (realSel.HasValue)
                    {
                        trace?.Factors.Add(new EstimateFactor
                        {
                            Rule = EstimateRule.IndexRangeMinMax,
                            Stage = EstimateStage.Index,
                            Column = rangeCol,
                            Selectivity = realSel.Value,
                            Raw = realSel.Value,
                        });
                        return Math.Max(1, (long)(tableRowCount * prefixSel * realSel.Value));
                    }
                }

                // One value of a column with no histogram and no usable min/max (a uuid column has
                // neither): its distinct count.
                if (rangeColumnIsEquality)
                {
                    long? rangeNdv = stats.GetColumnNdv(database, table, rangeCol);
                    if (rangeNdv is { } rn && rn > 0)
                    {
                        trace?.Factors.Add(new EstimateFactor
                        {
                            Rule = EstimateRule.IndexEqualityNdv,
                            Stage = EstimateStage.Index,
                            Column = rangeCol,
                            Selectivity = 1.0 / rn,
                            Raw = 1.0 / rn,
                            Ndv = rn,
                            Values = 1,
                        });
                        return Math.Max(1, (long)(tableRowCount * prefixSel / rn));
                    }
                }
            }

            // A priced prefix and no statistics for the range column: the fixed constant for the
            // bounds the range column itself has. The composite bounds do not say: a = 1 AND b >= 5
            // has two composite bounds, the upper one being the end of the prefix, and one bound on b.
            if (equalityPrefixLen > 0)
            {
                double fallbackRangeSel = (rangeFrom is not null && rangeTo is not null) ? BothBoundsSelectivity
                                        : (rangeFrom is not null || rangeTo is not null) ? OneBoundSelectivity
                                        : 1.0;
                trace?.Factors.Add(new EstimateFactor
                {
                    Rule = EstimateRule.IndexRangeFixed,
                    Stage = EstimateStage.Index,
                    Selectivity = fallbackRangeSel,
                    Raw = fallbackRangeSel,
                });
                return Math.Max(1, (long)(tableRowCount * prefixSel * fallbackRangeSel));
            }
        }

        // Fallback: fixed heuristic selectivities. Ceiling so that a stats-free half-open
        // range (OneBoundSelectivity == BreakevenFraction) meets ShouldPreferFullScan's
        // ceiling-based breakeven on every table size, including odd row counts — truncation
        // would land one row short and keep the index.
        double selectivity = (hasFrom && hasTo) ? BothBoundsSelectivity
                           : (hasFrom || hasTo) ? OneBoundSelectivity
                           : 1.0;

        formula = EstimateFormula.CeilingProduct;
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.IndexRangeFixed,
            Stage = EstimateStage.Index,
            Selectivity = selectivity,
            Raw = selectivity,
        });
        return Math.Max(1, (long)Math.Ceiling(tableRowCount * selectivity));
    }

    /// <summary>
    /// The selectivity of the equality prefix <paramref name="prefixCols"/> of a range step, by the
    /// rules the filter estimate uses for the same equalities. One column: the share of its value
    /// when the column has heavy values (<see cref="CardinalityEstimator.IndexKeyEqualitySelectivity"/>),
    /// else <c>1 / NDV</c>. Several columns: <c>1 / KeyNdv</c>, else the product over the columns
    /// (<see cref="IndependentKeyEqualitySelectivity"/>). A prefix with no statistics takes
    /// <see cref="CardinalityEstimator.FallbackSelectivity"/>, the equality fallback of the filter
    /// estimate.
    ///
    /// <para>The prefix must weigh the same in every step that binds it. If not, the step that binds
    /// the prefix alone, priced by its last column's histogram, beats the step that also binds the
    /// range column, or the reverse.</para>
    /// </summary>
    private static double PrefixEqualitySelectivity(
        string[] prefixCols,
        ColumnValue[] prefixValues,
        StatisticsManager stats,
        DatabaseDescriptor database,
        TableDescriptor table,
        EstimateTrace? trace)
    {
        if (prefixCols.Length == 1)
        {
            if (CardinalityEstimator.IndexKeyEqualitySelectivity(prefixValues[0], prefixCols[0], database, table, stats, trace) is { } share)
                return share;

            long? colNdv = stats.GetColumnNdv(database, table, prefixCols[0]);
            if (colNdv is { } ndv && ndv > 0)
                return PrefixNdvFactor(prefixCols, 1.0 / ndv, ndv, trace);
        }
        else
        {
            long? keyNdv = HoldsNull(prefixValues, prefixCols.Length) ? null : stats.GetKeyNdv(database, table, prefixCols);
            if (keyNdv is { } kn && kn > 0)
                return PrefixNdvFactor(prefixCols, 1.0 / kn, kn, trace);

            if (IndependentKeyEqualitySelectivity(prefixCols, prefixValues, EstimateRule.IndexPrefixNdv, stats, database, table, trace) is { } productSel)
                return productSel;
        }

        // No distinct count for the prefix (a bool column, a column ANALYZE did not reach).
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.EqualityFallback,
            Stage = EstimateStage.Index,
            Column = string.Join(",", prefixCols),
            Selectivity = CardinalityEstimator.FallbackSelectivity,
            Raw = CardinalityEstimator.FallbackSelectivity,
            Values = prefixCols.Length,
        });
        return CardinalityEstimator.FallbackSelectivity;
    }

    /// <summary>
    /// True when one of the first <paramref name="length"/> key values is the NULL key of an
    /// <c>IS NULL</c>. A key distinct count gives every key the same share, and the NULL rows of a column
    /// are often most of the table or almost none, so such a key is priced column by column.
    /// </summary>
    private static bool HoldsNull(ColumnValue[] values, int length)
    {
        for (int i = 0; i < length; i++)
        {
            if (values[i].Type == ColumnType.Null)
                return true;
        }

        return false;
    }

    /// <summary>Records the distinct-count factor of an equality prefix and returns its selectivity.</summary>
    private static double PrefixNdvFactor(string[] prefixCols, double selectivity, long ndv, EstimateTrace? trace)
    {
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.IndexPrefixNdv,
            Stage = EstimateStage.Index,
            Column = string.Join(",", prefixCols),
            Selectivity = selectivity,
            Raw = selectivity,
            Ndv = ndv,
            Values = prefixCols.Length,
        });
        return selectivity;
    }

    /// <summary>
    /// The selectivity of equalities on the key columns <paramref name="columns"/> when no key
    /// distinct count covers them: the product over the columns, as the filter estimate multiplies
    /// the same equalities. A column with heavy values gives the share of its value
    /// (<see cref="CardinalityEstimator.IndexKeyEqualitySelectivity"/>), recorded as a factor of
    /// its own. The other columns give <c>1 / NDV</c>, recorded together as one factor under
    /// <paramref name="ndvRule"/>; with no skewed column that factor is the whole product. A column
    /// with no distinct count adds nothing. Returns null when no column is priced, and the trace
    /// then holds no factor from this call.
    ///
    /// <para>A key distinct count, when there is one, is used in place of this product and is not
    /// scaled by the frequency of the first value. A common first value often has more distinct
    /// values of the next column than a rare one (a large city has more postcodes), so its keys
    /// are not larger in proportion. The filter estimate makes the same choice.</para>
    /// </summary>
    private static double? IndependentKeyEqualitySelectivity(
        string[] columns,
        ColumnValue[] values,
        EstimateRule ndvRule,
        StatisticsManager stats,
        DatabaseDescriptor database,
        TableDescriptor table,
        EstimateTrace? trace)
    {
        double skewedSel = 1.0;
        double ndvSel = 1.0;
        bool skewedPriced = false;
        bool ndvPriced = false;
        List<string>? ndvColumns = null;

        for (int i = 0; i < columns.Length; i++)
        {
            if (CardinalityEstimator.IndexKeyEqualitySelectivity(values[i], columns[i], database, table, stats, trace) is { } share)
            {
                skewedSel *= share;
                skewedPriced = true;
                continue;
            }

            ndvColumns ??= new List<string>(columns.Length);
            ndvColumns.Add(columns[i]);

            long? ndv = stats.GetColumnNdv(database, table, columns[i]);
            if (ndv is { } n && n > 0)
            {
                ndvSel /= n;
                ndvPriced = true;
            }
        }

        if (ndvPriced)
        {
            trace?.Factors.Add(new EstimateFactor
            {
                Rule = ndvRule,
                Stage = EstimateStage.Index,
                Column = string.Join(",", ndvColumns!),
                Selectivity = ndvSel,
                Raw = ndvSel,
                Values = ndvColumns!.Count,
            });
        }

        if (!skewedPriced && !ndvPriced)
            return null;

        return skewedSel * ndvSel;
    }

    /// <summary>
    /// <c>max(1, trunc(rows / ndv))</c>, the index equality estimate, which divides by the count
    /// rather than multiplying by its inverse: the two differ in the last bit and the truncation
    /// can see it. The trace marks the factor as divided for that reason.
    /// </summary>
    private static long DividedRows(long tableRowCount, long ndv, EstimateRule rule, string column, int columns, EstimateTrace? trace)
    {
        long rows = Math.Max(1, (long)(tableRowCount / (double)ndv));

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = rule,
            Stage = EstimateStage.Index,
            Column = column,
            Selectivity = 1.0 / ndv,
            Raw = 1.0 / ndv,
            Divided = true,
            Ndv = ndv,
            Values = columns,
        });
        return rows;
    }

    // Multiplies two non-negative row counts, saturating at long.MaxValue instead of wrapping.
    private static long SaturatingMultiply(long a, long b)
    {
        double product = (double)a * b;
        return product >= long.MaxValue ? long.MaxValue : (long)product;
    }

    // Computes the fraction of values in [columnMin, columnMax] that satisfy the predicate
    // fromBound <= value <= toBound (null bound = open on that side).
    // Returns null when the computation is not possible (type mismatch, zero range, etc.).
    private static double? ComputeSelectivityFromMinMax(
        ScalarBound colMin,
        ScalarBound colMax,
        ColumnValue? fromBound,
        ColumnValue? toBound)
    {
        // Only numeric types support range arithmetic.
        if (colMin.Type != colMax.Type)
            return null;

        if (colMin.Type == CamusDB.Core.Catalogs.Models.ColumnType.Integer64)
        {
            long min = colMin.LongValue;
            long max = colMax.LongValue;
            if (max <= min) return null; // degenerate range

            long lo = fromBound?.Type == CamusDB.Core.Catalogs.Models.ColumnType.Integer64
                ? Math.Max(min, fromBound.LongValue)
                : min;

            long hi = toBound?.Type == CamusDB.Core.Catalogs.Models.ColumnType.Integer64
                ? Math.Min(max, toBound.LongValue)
                : max;

            if (hi < lo) return 0.0;
            // Inclusive integer ranges span (hi − lo + 1) of (max − min + 1) values — without
            // the +1 a single-value range on a 10-value domain estimates 0 instead of 0.1.
            // Compute in double so extreme values near long.Min/MaxValue cannot overflow the
            // subtraction into a negative selectivity.
            return Math.Min(1.0, ((double)hi - lo + 1) / ((double)max - min + 1));
        }

        if (colMin.Type == CamusDB.Core.Catalogs.Models.ColumnType.Float64)
        {
            double min = colMin.FloatValue;
            double max = colMax.FloatValue;

            // A column that holds ±infinity or NaN has no finite width to interpolate over: the
            // fraction below would be NaN or 0 for every range. No estimate makes the caller use its
            // default selectivity instead.
            if (!double.IsFinite(min) || !double.IsFinite(max)) return null;
            if (max <= min) return null;

            double lo = fromBound?.Type == CamusDB.Core.Catalogs.Models.ColumnType.Float64
                ? Math.Max(min, fromBound.FloatValue)
                : min;

            double hi = toBound?.Type == CamusDB.Core.Catalogs.Models.ColumnType.Float64
                ? Math.Min(max, toBound.FloatValue)
                : max;

            // A NaN bound (WHERE f < 'NaN') has no place on the finite axis.
            if (double.IsNaN(lo) || double.IsNaN(hi)) return null;
            if (hi < lo) return 0.0;

            // Halved first: max - min overflows to infinity when the column spans most of the range
            // (-1e308 to 1e308), and the fraction would then be 0 for every range.
            return Math.Min(1.0, (hi / 2 - lo / 2) / (max / 2 - min / 2));
        }

        // NUMERIC (and FLOAT32) interpolate as doubles; a bound of another numeric type converts.
        if (colMin.TryToDouble(out double dMin) && colMax.TryToDouble(out double dMax))
        {
            if (dMax <= dMin) return null;

            double lo = fromBound is not null && ScalarBound.FromColumnValue(fromBound).TryToDouble(out double f)
                ? Math.Max(dMin, f)
                : dMin;

            double hi = toBound is not null && ScalarBound.FromColumnValue(toBound).TryToDouble(out double t)
                ? Math.Min(dMax, t)
                : dMax;

            if (hi < lo) return 0.0;
            return Math.Min(1.0, (hi - lo) / (dMax - dMin));
        }

        return null; // strings, IDs, bools: fall back to fixed heuristics
    }
}
