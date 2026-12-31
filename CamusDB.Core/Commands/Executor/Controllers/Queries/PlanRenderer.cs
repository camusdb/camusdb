
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;
using System.Text;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Renders a physical plan tree as a deterministic, indented, multi-line string.
/// Canonical node names are stable across EXPLAIN output (R1 keystone).
/// </summary>
public static class PlanRenderer
{
    private const string Indent = "  ";

    /// <summary>
    /// Renders the plan tree rooted at <paramref name="plan"/>.Root using full ticket context.
    /// </summary>
    /// <param name="plan">The query plan to render.</param>
    /// <param name="includeRequiredColumns">Append <c>cols=[...]</c> from column pushdown.</param>
    /// <param name="includeDistributedProperties">
    /// Append distributed-plan metadata: <c>order=[...]</c> when <see cref="PhysicalPlanNode.OutputOrdering"/>
    /// is set, and <c>decomposable=true/false</c> from <see cref="PhysicalPlanNode.CanDecomposeToLocalPlusMerge"/>.
    /// </param>
    /// <param name="includeShapeMetadata">
    /// Prepend R10 plan-cache metadata: <c>shape=&lt;id&gt;</c> and <c>schema-deps=[table@v, ...]</c>
    /// when <see cref="QueryPlan.QueryShapeId"/> is set.
    /// </param>
    public static string Render(
        QueryPlan plan,
        bool includeRequiredColumns = false,
        bool includeDistributedProperties = false,
        bool includeShapeMetadata = false)
    {
        var sb = new StringBuilder();

        if (includeShapeMetadata && plan.QueryShapeId is not null)
        {
            sb.Append("-- shape=").Append(plan.QueryShapeId);
            if (plan.SchemaDeps is { Count: > 0 })
            {
                string deps = string.Join(", ", plan.SchemaDeps.Select(d => $"{d.TableId}@{d.SchemaVersion}"));
                sb.Append(" schema-deps=[").Append(deps).Append(']');
            }
            sb.Append('\n');
        }

        RenderNode(plan.Root, plan, sb, 0, includeRequiredColumns, includeDistributedProperties);
        return sb.ToString().TrimEnd('\n');
    }

    /// <summary>
    /// Walks the plan tree depth-first (parent before children), yielding (name, detail, depth) per node.
    /// The root has depth 0, and each child is one level deeper than its parent: the extra children of a
    /// node (see <see cref="ExtraChildren"/>) and its <see cref="PhysicalPlanNode.Input"/> alike. The rows
    /// alone do not show where the subtree of an extra child ends, so EXPLAIN emits the depth as a column.
    /// Used by the EXPLAIN result-set executor.
    /// </summary>
    public static IEnumerable<(string Name, string Detail, int Depth)> WalkNodes(PhysicalPlanNode root, QueryPlan plan)
    {
        return WalkNodesInner(root, plan, 0);
    }

    private static IEnumerable<(string Name, string Detail, int Depth)> WalkNodesInner(PhysicalPlanNode node, QueryPlan plan, int depth)
    {
        (string name, string detail) = SplitNodeLine(GetRenderLine(node, plan));
        yield return (name, detail, depth);

        foreach ((PhysicalPlanNode child, QueryPlan childPlan) in ExtraChildren(node, plan))
            foreach (var item in WalkNodesInner(child, childPlan, depth + 1))
                yield return item;

        if (node.Input is not null)
            foreach (var item in WalkNodesInner(node.Input, plan, depth + 1))
                yield return item;
    }

    /// <summary>
    /// The children of <paramref name="node"/> that EXPLAIN shows besides its <see cref="PhysicalPlanNode.Input"/>,
    /// each with the plan its nodes belong to, in the order they come right after the node:
    /// <list type="bullet">
    /// <item>the operands of a set operation, when EXPLAIN planned them (<see cref="SetOperationOperandNode"/>);</item>
    /// <item>the derived table on the right side of a join (<see cref="PhysicalPlanNode.ExplainedRightScan"/>);</item>
    /// <item>the plan of a derived table's query, under the reader that shows it
    /// (<see cref="ExplainedDerivedTable.RenderedAt"/>).</item>
    /// </list>
    /// Every walk of a plan for EXPLAIN uses this, so the rendered lines and the nodes they come from stay in
    /// one order (see <c>ExplainExecutor.WalkNodesOrdered</c>).
    /// </summary>
    internal static IEnumerable<(PhysicalPlanNode Node, QueryPlan Plan)> ExtraChildren(PhysicalPlanNode node, QueryPlan plan)
    {
        if (node is DerivedTableScanNode { SetOperationOperands: { } operands })
            foreach (SetOperationOperandNode operand in operands)
                yield return (operand, operand.Plan);

        if (node.ExplainedRightScan is { } rightScan)
            yield return (rightScan, plan);

        if (node is DerivedTableScanNode { Explained: { } explained } scan
            && ReferenceEquals(explained.RenderedAt, scan.BoundSource))
            yield return (explained.Plan.Root, explained.Plan);
    }

    private static (string Name, string Detail) SplitNodeLine(string line)
    {
        int paren = line.IndexOf('(');
        if (paren < 0) return (line, "");
        return (line[..paren], line[(paren + 1)..^1]);
    }

    private static string GetRenderLine(PhysicalPlanNode node, QueryPlan plan) =>
        node switch
        {
            TableScanNode n => RenderTableScan(n, plan),
            IndexLookupNode n => RenderIndexLookup(n, plan),
            IndexRangeScanNode n => RenderIndexRangeScan(n, plan),
            IndexInListScanNode n => RenderIndexInListScan(n),
            GinIndexScanNode n => $"gin-scan(index={n.Index.Name}, groups={n.Query.Groups.Count}, entries={n.RequirementCount})",
            FilterNode n => RenderFilter(n),
            SubqueryFilterNode n => $"subquery-filter({RenderExpr(n.Predicate)})",
            HavingFilterNode n => RenderHavingFilter(n),
            AggregateNode n => RenderAggregate(n),
            SortNode n => RenderSort(n),
            LimitNode n => RenderLimit(n),
            LockRowsNode n => RenderLockRows(n),
            ProjectNode => "project",
            DistinctNode n => n.IsStreaming ? "distinct(streaming: true)" : "distinct(hash)",
            NestedLoopJoinNode n => RenderNestedLoopJoin(n),
            IndexNestedLoopJoinNode n => RenderIndexNestedLoopJoin(n),
            HashJoinNode n => RenderHashJoin(n),
            MergeJoinNode n => RenderMergeJoin(n),
            DerivedTableScanNode n => RenderDerivedTableScan(n, plan),
            SetOperationOperandNode n => $"operand({n.Side})",
            SemiJoinNode n => RenderSemiJoin(n),
            GatherNode n => $"gather(spans: {n.Placement.Spans.Count}, remote_leader_fraction: {n.Placement.RemoteLeaderFraction.ToString("0.##", System.Globalization.CultureInfo.InvariantCulture)})",
            _ => node.GetType().Name,
        };

    private static void RenderNode(
        PhysicalPlanNode node,
        QueryPlan plan,
        StringBuilder sb,
        int depth,
        bool includeRequiredColumns,
        bool includeDistributedProperties)
    {
        string prefix = string.Concat(Enumerable.Repeat(Indent, depth));

        string line = GetRenderLine(node, plan);

        if (includeRequiredColumns && node.RequiredColumns is { Count: > 0 })
        {
            string cols = string.Join(",", node.RequiredColumns.OrderBy(c => c, StringComparer.Ordinal));
            line += $" cols=[{cols}]";
        }

        if (includeDistributedProperties)
        {
            if (node.OutputOrdering is { Count: > 0 })
            {
                string order = string.Join(", ", node.OutputOrdering.Select(RenderOrderKey));
                line += $" order=[{order}]";
            }
            line += $" decomposable={node.CanDecomposeToLocalPlusMerge.ToString().ToLowerInvariant()}";
            if (node.Distribution is { } dist)
                line += $" dist={dist}";
        }

        sb.Append(prefix + line).Append('\n');

        foreach ((PhysicalPlanNode child, QueryPlan childPlan) in ExtraChildren(node, plan))
            RenderNode(child, childPlan, sb, depth + 1, includeRequiredColumns, includeDistributedProperties);

        if (node.Input is not null)
            RenderNode(node.Input, plan, sb, depth + 1, includeRequiredColumns, includeDistributedProperties);
    }

    // ── leaf / scan nodes ──────────────────────────────────────────────────

    private static string RenderTableScan(TableScanNode node, QueryPlan plan)
    {
        // Join scans: BoundSource carries the table reference.
        // Single-table scans: fall back to plan.Table.Name.
        string tableName = node.BoundSource?.Table.Name ?? plan.Table.Name;

        return node.Source switch
        {
            TableScanSource.ForcedIndex => $"table-scan(table={tableName}, forced-index={node.Index!.Name}{(plan.IndexOnly ? ", index-only=true" : "")})",
            _ => $"table-scan(table={tableName})",
        };
    }

    private static string RenderIndexLookup(IndexLookupNode node, QueryPlan plan)
    {
        string key = RenderCompositeKey(node.LookupKey);
        string indexOnly = plan.IndexOnly ? ", index-only=true" : "";
        return $"index-lookup(index={node.Index.Name}{RenderIndexExpressions(node.Index)}, key={key}{indexOnly})";
    }

    /// <summary>
    /// <c>index-in-list(index=…, values=N)</c>; with an equality prefix also <c>prefix=K</c>, the
    /// number of leading key columns each seek fixes before the list value. For a subquery that a plain
    /// EXPLAIN did not run, <c>values=~N, subquery=not-run</c> with the estimated number of values.
    /// </summary>
    private static string RenderIndexInListScan(IndexInListScanNode node)
    {
        string prefix = node.Prefix.Count > 0 ? $", prefix={node.Prefix.Count}" : "";
        string values = node.Values is UnknownValueList ? $"values=~{node.Values.Count}, subquery=not-run" : $"values={node.Values.Count}";
        return $"index-in-list(index={node.Index.Name}{RenderIndexExpressions(node.Index)}{prefix}, {values})";
    }

    /// <summary>
    /// <c>, expressions=[...]</c> with the key expressions of an expression index, in key order, or an
    /// empty string for an index whose key holds only columns, so a plain index renders as before.
    /// </summary>
    private static string RenderIndexExpressions(TableIndexSchema index)
    {
        if (index.Expressions is not { } expressions)
            return "";

        List<string> rendered = new(expressions.Length);
        foreach (BoundIndexExpression? expression in expressions)
        {
            if (expression is not null)
                rendered.Add(expression.Sql);
        }

        return $", expressions=[{string.Join(", ", rendered)}]";
    }

    private static string RenderIndexRangeScan(IndexRangeScanNode node, QueryPlan plan)
    {
        var parts = new List<string> { $"index={node.Index.Name}{RenderIndexExpressions(node.Index)}" };

        if (node.FromBound is not null)
        {
            string from = RenderCompositeKey(node.FromBound);
            string op = node.FromInclusive ? ">=" : ">";
            parts.Add($"from{op}{from}");
        }

        if (node.ToBound is not null)
        {
            string to = RenderCompositeKey(node.ToBound);
            string op = node.ToInclusive ? "<=" : "<";
            parts.Add($"to{op}{to}");
        }

        if (plan.IndexOnly)
            parts.Add("index-only=true");

        return $"index-range-scan({string.Join(", ", parts)})";
    }

    // ── filter nodes ───────────────────────────────────────────────────────

    private static string RenderFilter(FilterNode node) =>
        $"filter({RenderExpr(node.Predicate)})";

    private static string RenderHavingFilter(HavingFilterNode node) =>
        $"having-filter({RenderExpr(node.Predicate)})";

    // ── pipeline nodes: read from node properties (self-describing) ───────────

    private static string RenderAggregate(AggregateNode node)
    {
        var parts = new List<string>();

        if (node.GroupByExpressions is { Count: > 0 })
            parts.Add($"group=[{string.Join(", ", node.GroupByExpressions.Select(RenderExpr))}]");

        if (node.AggregateProjections is { Count: > 0 })
            parts.Add($"aggs=[{string.Join(", ", node.AggregateProjections.Select(RenderAggregateCall))}]");

        if (node.IsStreamingGroupBy)
            parts.Add("streaming: true");

        if (node.TopK is { } topK)
            parts.Add($"top_k=[{topK.OutputName} {(topK.Descending ? "DESC" : "ASC")}, k: {topK.K.ToString(System.Globalization.CultureInfo.InvariantCulture)}]");

        return parts.Count > 0 ? $"aggregate({string.Join(", ", parts)})" : "aggregate";
    }

    /// <summary>
    /// Renders one sort key with its direction. An expression key prints the expression itself, the
    /// same text the filter step prints, because its <see cref="QueryOrderBy.ColumnName"/> is only a
    /// short label: the node type name for an operator, such as <c>ExprAdd</c>, and <c>name(…)</c>
    /// for a call. A column key prints its column name.
    /// </summary>
    private static string RenderOrderKey(QueryOrderBy key) =>
        $"{(key.Expression is { } expression ? RenderExpr(expression) : key.ColumnName)} {(key.Type == OrderType.Ascending ? "ASC" : "DESC")}";

    private static string RenderSort(SortNode node)
    {
        // The name distinguishes the two operators, because "no spill file appeared" is not evidence
        // that the bounded path ran — a small input never spills either way.
        string name = node.BoundedLimit is null ? "sort" : "topk";

        if (node.OrderBy is not { Count: > 0 })
            return name;

        string cols = string.Join(", ", node.OrderBy.Select(RenderOrderKey));

        return node.BoundedLimit is { } k
            ? $"topk(k: {k}, {cols})"
            : $"sort({cols})";
    }

    private static string RenderLockRows(LockRowsNode node) => node.WaitPolicy switch
    {
        Storage.Kv.RowLockWaitPolicy.NoWait => "lock_rows(for update, nowait)",
        Storage.Kv.RowLockWaitPolicy.SkipLocked => "lock_rows(for update, skip locked)",
        _ => "lock_rows(for update)",
    };

    private static string RenderLimit(LimitNode node)
    {
        if (node.LimitValue is null)
            return "limit";

        string detail = node.LimitValue.Value.ToString(CultureInfo.InvariantCulture);

        if (node.OffsetValue is not null)
            detail += $" offset {node.OffsetValue.Value.ToString(CultureInfo.InvariantCulture)}";

        return $"limit({detail})";
    }

    // ── join nodes ─────────────────────────────────────────────────────────

    /// <summary>
    /// The kind suffix of a join node. An inner node renders nothing, so every existing EXPLAIN
    /// line stays byte-identical; a left outer node appends <c>kind=left-outer</c>.
    /// </summary>
    private static string RenderJoinKind(JoinKind kind) => kind switch
    {
        JoinKind.Inner => "",
        JoinKind.LeftOuter => ", kind=left-outer",
        _ => $", kind={kind}",
    };

    private static string RenderNestedLoopJoin(NestedLoopJoinNode node)
    {
        string detail = $"on={RenderExpr(node.OnPredicate)}, right={node.RightSource.Alias}";

        // A LATERAL right side runs once for each left row. A body of expressions only is evaluated for
        // each left row with no subquery run; EXPLAIN names its columns.
        if (node.RightSource.Derived is { Lateral: not null } lateral)
        {
            detail += lateral.LateralExpressions is { } expressions
                ? $", lateral=expressions({string.Join(", ", expressions.ColumnNames)})"
                : ", lateral";
        }

        // A range seek reads, for each left row, only the index range its bounds give.
        if (node.RangeSeek is { } seek)
            detail += $", range-seek={seek.Index.Name}({RenderSeekBounds(seek)})";

        if (node.RightExecutionFilter is not null)
            detail += $", right-filter={RenderExpr(node.RightExecutionFilter)}";
        detail += RenderRightInput(node.RightPhysicalNode);
        detail += RenderJoinKind(node.Kind);
        return $"nested-loop-join({detail})";
    }

    private static string RenderSeekBounds(JoinRangeSeek seek)
    {
        System.Text.StringBuilder text = new();

        foreach (JoinRangeSeekBound seekBound in seek.Bounds)
        {
            if (text.Length > 0)
                text.Append(" AND ");

            text.Append(seek.KeyColumn).Append(' ').Append(seekBound.Operator).Append(' ').Append(RenderExpr(seekBound.Expression));
        }

        return text.ToString();
    }

    /// <summary>
    /// <c>left=</c> and <c>right=</c> give the probe key: the value of each bound key column and the
    /// column, in key order. A probe of one column prints the two names. A probe of more columns prints
    /// two lists of equal length, such as <c>left=(1, ol.ol_i_id), right=(s_w_id, s_i_id)</c>, where a
    /// constant prints as its value.
    /// </summary>
    private static string RenderIndexNestedLoopJoin(IndexNestedLoopJoinNode node)
    {
        string left = node.LeftLookupColumn;
        string right = node.RightIndexColumn;

        if (node.KeyParts.Count > 1)
        {
            left = "(" + string.Join(", ", node.KeyParts.Select(p => p.Constant is { } constant ? RenderColumnValue(constant) : p.LeftLookupColumn)) + ")";
            right = "(" + string.Join(", ", node.KeyParts.Select(p => p.RightColumn)) + ")";
        }

        string detail = $"on={RenderExpr(node.OnPredicate)}, index={node.Index.Name}, left={left}, right={right}";
        if (node.RightExecutionFilter is not null)
            detail += $", right-filter={RenderExpr(node.RightExecutionFilter)}";
        detail += RenderJoinKind(node.Kind);
        return $"index-nested-loop-join({detail})";
    }

    /// <summary>A hash join key by name, or the text of its expression when it is an expression key.</summary>
    private static string RenderKey(IReadOnlyList<string> keys, int index) =>
        keys is JoinKeyExpressionList list && list.ExpressionAt(index) is { } expression
            ? $"({RenderExpr(expression)})"
            : keys[index];

    /// <summary>
    /// Renders a hash join line. <see cref="HashJoinNode.BuildExecutionFilter"/> always filters the
    /// right table, which is the build side for a right build and the probe side for a left build.
    /// The label follows that role (<c>build-filter=</c> or <c>probe-filter=</c>) so it agrees with
    /// the <c>build=</c> name printed before it: the alias of the right table for a right build, the
    /// tables of the left input for a left build (<see cref="RenderLeftBuild"/>).
    /// </summary>
    private static string RenderHashJoin(HashJoinNode node)
    {
        string keys = string.Join(", ", node.ProbeKeyColumns.Select((p, i) =>
            $"{RenderKey(node.ProbeKeyColumns, i)}={RenderKey(node.BuildKeyColumns, i)}"));
        bool buildIsLeft = node.BuildSide == HashJoinBuildSide.Left;
        string build = buildIsLeft ? RenderLeftBuild(node.Input) : node.BuildSource.Alias;
        string detail = $"on={keys}, build={build}";
        if (node.BuildExecutionFilter is not null)
            detail += $", {(buildIsLeft ? "probe-filter" : "build-filter")}={RenderExpr(node.BuildExecutionFilter)}";
        detail += RenderRightInput(node.RightPhysicalNode);
        detail += RenderJoinKind(node.Kind);
        return $"hash-join({detail})";
    }

    /// <summary>
    /// How a hash or nested-loop join reads its right table when the planner gave it its own access
    /// path: <c>right-index=</c> for an index range scan, <c>right-in-list=</c> for an IN-list scan.
    /// Nothing for a full scan. The plan walk follows the left input only, so the right input has no
    /// row of its own and the join line names it.
    /// </summary>
    private static string RenderRightInput(PhysicalPlanNode? rightInput) => rightInput switch
    {
        IndexRangeScanNode range => $", right-index={range.Index.Name}",
        IndexInListScanNode inList => $", right-in-list={inList.Index.Name}",
        _ => "",
    };

    /// <summary>
    /// The <c>build=</c> name of a hash join that builds its left input: the alias of each table the
    /// input reads. One table prints as its alias, whatever scan reads it and whatever filter, sort or
    /// limit sits above the scan. A join subtree prints its tables in join order, as <c>(b, p)</c>.
    /// An input that names no table prints as <c>left</c>.
    ///
    /// <para>The alias of the right table is never the answer here: for a left build the right table
    /// is the probe, and its alias next to <c>probe-filter=</c> made the line contradict itself.</para>
    /// </summary>
    private static string RenderLeftBuild(PhysicalPlanNode? input)
    {
        List<string> aliases = [];

        // The walk goes down the left spine, so it meets the last joined table first.
        for (PhysicalPlanNode? current = input; current is not null; current = current.Input)
        {
            string? alias = current switch
            {
                TableScanNode scan => scan.BoundSource?.Alias,
                IndexRangeScanNode range => range.BoundSource?.Alias,
                IndexInListScanNode inList => inList.BoundSource?.Alias,
                DerivedTableScanNode derived => derived.BoundSource.Alias,
                NestedLoopJoinNode nestedLoop => nestedLoop.RightSource.Alias,
                IndexNestedLoopJoinNode indexLoop => indexLoop.RightSource.Alias,
                HashJoinNode hash => hash.BuildSource.Alias,
                MergeJoinNode merge => merge.RightSource.Alias,
                _ => null,
            };

            if (alias is not null)
                aliases.Add(alias);
        }

        if (aliases.Count == 0)
            return "left";

        if (aliases.Count == 1)
            return aliases[0];

        aliases.Reverse();
        return $"({string.Join(", ", aliases)})";
    }

    private static string RenderMergeJoin(MergeJoinNode node)
    {
        string keys = string.Join(", ", node.LeftKeyColumns.Zip(node.RightKeyColumns,
            (l, r) => $"{l}={r}"));
        string detail = $"on={keys}{RenderMergeRightOrder(node)}";
        if (node.RightExecutionFilter is not null)
            detail += $", right-filter={RenderExpr(node.RightExecutionFilter)}";
        detail += RenderJoinKind(node.Kind);
        return $"merge-join({detail})";
    }

    /// <summary>
    /// How a merge join gets its right input in key order: from an index scan with no sort, or from
    /// a sort. A plan walk follows the left input only, so the right input never has a row of its
    /// own; without this field a reader cannot see whether the right side pays for a sort, which is
    /// the main cost of the operator.
    /// </summary>
    private static string RenderMergeRightOrder(MergeJoinNode node) => node.RightPhysicalNode switch
    {
        TableScanNode { Source: TableScanSource.ForcedIndex, Index: { } index } => $", right-order=forced-index={index.Name}",
        SortNode => ", right-order=sort",
        // No physical right node (a derived table): the executor sorts the right input itself.
        null => ", right-order=sort",
        _ => "",
    };

    private static string RenderDerivedTableScan(DerivedTableScanNode node, QueryPlan plan)
    {
        // A reader of a CTE that the statement computes once says so: every such reader reads the rows
        // that the first one kept, so the plan under it runs one time for the statement.
        // A reader of a recursive CTE is named for its recursion, with the reader's alias.
        BoundSetOperation? recursion = node.BoundSource.SetOperation is null
            && BoundSetOperation.PassedThrough(node.BoundSource.InnerBound) is { Source.WorkTable: not null } passed
                ? passed
                : null;

        if (node.BoundSource.Source.ComputedOnce is { } marker)
        {
            string inner = node.BoundSource.SetOperation is { } computedSet
                ? RenderSetOperation(computedSet.Source, plan.Database.Options.SpillEnabled)
                : recursion is not null
                    ? RenderRecursiveReader(recursion, node.BoundSource.Alias)
                    : $"derived-table-scan(alias={node.BoundSource.Alias})";

            return string.Concat(inner.AsSpan(0, inner.Length - 1), $", computed_once={marker.yytext})");
        }

        // A VALUES list runs as a UNION ALL of FROM-less SELECTs; it is named for what was written.
        if (node.BoundSource.Source.ValuesRowCount is { } valuesRows)
            return $"values(alias={node.BoundSource.Alias}, rows={valuesRows})";

        if (node.BoundSource.SetOperation is { } setOperation)
            return RenderSetOperation(setOperation.Source, plan.Database.Options.SpillEnabled);

        if (recursion is not null)
            return RenderRecursiveReader(recursion, node.BoundSource.Alias);

        // The work table of a recursive CTE reads the rows of the step before.
        if (node.BoundSource.Source.WorkTable is { } workTable)
            return $"work-table-scan(cte={workTable.Table.Name}, alias={node.BoundSource.Alias})";

        if (node.BoundSource.Source.Windows is { } windows)
            return RenderWindows(windows, node.WindowStats);

        if (node.BoundSource.Source.Function is not { } call)
            return $"derived-table-scan(alias={node.BoundSource.Alias})";

        // A function in FROM streams computed rows, so it is named for what it is, with its arguments.
        string arguments = string.Join(", ", call.Arguments.Select(RenderExpr));
        return $"function-scan({call.FunctionName}({arguments}), alias={node.BoundSource.Alias}, column={string.Join(", ", call.ColumnNames)})";
    }

    /// <summary>
    /// A windowed SELECT's derived table is named <c>window</c>, with one entry per spec group — the
    /// calls that share a PARTITION BY and an ORDER BY, and so one sort: <c>partition=[…]</c>,
    /// <c>order=[…]</c> and the calls, each with its frame when the call reads one. The expressions
    /// are printed as written, not as the hidden inner columns they became. After an EXPLAIN (ANALYZE)
    /// run it adds <c>partitions=</c>, <c>rows=</c> (summed over the groups) and <c>spilled=</c>, the
    /// partition buffers that went to disk.
    /// </summary>
    private static string RenderWindows(IReadOnlyList<WindowFunctionCall> windows, WindowStats? stats)
    {
        List<(string Key, List<WindowFunctionCall> Calls)> groups = [];

        foreach (WindowFunctionCall window in windows)
        {
            string key = string.Join(",", window.PartitionColumns) + "|"
                + string.Join(",", window.OrderColumns.Select(o => o.ColumnName + (o.Type == OrderType.Descending ? "-" : "+")));

            int index = groups.FindIndex(g => g.Key == key);

            if (index < 0)
                groups.Add((key, [window]));
            else
                groups[index].Calls.Add(window);
        }

        StringBuilder sb = new("window(");

        for (int g = 0; g < groups.Count; g++)
        {
            if (g > 0)
                sb.Append("; ");

            NodeAst spec = groups[g].Calls[0].Call.rightAst!;

            List<NodeAst> partition = [];
            if (spec.leftAst is { } partitionAst)
                ExpressionChains.Flatten(partitionAst, NodeType.ExprList, partition);

            List<NodeAst> order = [];
            if (spec.rightAst is { } orderAst)
                ExpressionChains.Flatten(orderAst, NodeType.IdentifierList, order);

            sb.Append("partition=[").Append(string.Join(", ", partition.Select(RenderExpr))).Append("] ");
            sb.Append("order=[").Append(string.Join(", ", order.Select(RenderWindowOrderItem))).Append("] ");
            sb.Append("functions=[");

            for (int i = 0; i < groups[g].Calls.Count; i++)
            {
                WindowFunctionCall call = groups[g].Calls[i];

                if (i > 0)
                    sb.Append(", ");

                // RenderExpr prints a call with no argument node as name(*), the count(*) form;
                // a ranking function takes no argument and prints as name().
                NodeAst function = call.Call.leftAst!;
                sb.Append(function.rightAst is null ? $"{function.leftAst?.yytext}()" : RenderExpr(function));

                if (call.UsesFrame)
                    sb.Append(' ').Append(RenderFrame(call.Frame));
            }

            sb.Append(']');
        }

        if (stats is not null)
            sb.Append($" partitions={stats.Partitions} rows={stats.Rows} spilled={stats.SpilledPartitions}");

        return sb.Append(')').ToString();
    }

    private static string RenderWindowOrderItem(NodeAst item) => item.nodeType switch
    {
        NodeType.SortAsc => RenderExpr(item.leftAst!) + " ASC",
        NodeType.SortDesc => RenderExpr(item.leftAst!) + " DESC",
        _ => RenderExpr(item),
    };

    private static string RenderFrame(WindowFrameSpec frame) =>
        $"{(frame.IsRange ? "range" : "rows")} between {RenderBound(frame.Start)} and {RenderBound(frame.End)}";

    private static string RenderBound(WindowBound bound) => bound.Kind switch
    {
        WindowBoundKind.UnboundedPreceding => "unbounded preceding",
        WindowBoundKind.Preceding => RenderExpr(bound.Offset!) + " preceding",
        WindowBoundKind.CurrentRow => "current row",
        WindowBoundKind.Following => RenderExpr(bound.Offset!) + " following",
        _ => "unbounded following",
    };

    /// <summary>
    /// A set operation is named for its operator, with how it combines the rows: <c>union(all)</c>
    /// streams both operands, and every other form hashes, <c>union(distinct: hash)</c>,
    /// <c>intersect(all, hash)</c>, <c>except(hash, spill)</c>. <c>spill</c> means the hash table
    /// may move to disk, which <see cref="CamusDBOptions.SpillEnabled"/> decides; whether it did is a
    /// run-time fact. The UNION of a recursive CTE is <c>recursive-union(all, cte=t)</c> or
    /// <c>recursive-union(distinct: hash, cte=t)</c>.
    /// </summary>
    private static string RenderSetOperation(SetOperationSource setOperation, bool spillEnabled)
    {
        // A recursive CTE runs its recursive term once per step. UNION drops the rows already returned
        // with a set in memory, so it never spills.
        if (setOperation.WorkTable is { } workTable)
            return setOperation.All
                ? $"recursive-union(all, cte={workTable.Name})"
                : $"recursive-union(distinct: hash, cte={workTable.Name})";

        string name = setOperation.Kind switch
        {
            SetOperationKind.Union => "union",
            SetOperationKind.Intersect => "intersect",
            _ => "except",
        };

        if (setOperation.Kind == SetOperationKind.Union && setOperation.All)
            return "union(all)";

        string spill = spillEnabled ? ", spill" : "";

        if (setOperation.Kind == SetOperationKind.Union)
            return $"union(distinct: hash{spill})";

        return setOperation.All ? $"{name}(all, hash{spill})" : $"{name}(hash{spill})";
    }

    /// <summary>The label of a reader of a recursive CTE: the recursive UNION, with the reader's alias.</summary>
    private static string RenderRecursiveReader(BoundSetOperation recursion, string alias)
    {
        string union = RenderSetOperation(recursion.Source, spillEnabled: false);
        return string.Concat(union.AsSpan(0, union.Length - 1), $", alias={alias})");
    }

    /// <summary>
    /// The label of a semi or anti join: the method the planner chose (<c>hash</c> or <c>index</c>), the
    /// kind, the key pairs, the filter of the inner rows, the residual condition tested for each pair of
    /// rows whose keys match, and the index a lookup probes. A hash join that spills shows
    /// <c>grace-hash</c> as the method it ran as in EXPLAIN ANALYZE.
    /// </summary>
    private static string RenderSemiJoin(SemiJoinNode node)
    {
        string method = node.Method == SemiJoinMethod.IndexLookup ? "index" : "hash";
        string kind = node.Mode switch
        {
            SemiJoinMode.Semi => "semi-join",
            SemiJoinMode.Anti => "anti-join",
            SemiJoinMode.NullAwareAnti => "null-aware-anti-join",
            _ => "semi-join",
        };

        StringBuilder detail = new();
        IReadOnlyList<SemiJoinKey> keys = node.Spec.Keys;

        for (int i = 0; i < keys.Count; i++)
        {
            if (i > 0)
                detail.Append(", ");

            SemiJoinOuterColumn outer = keys[i].Outer;
            detail.Append("outer=")
                .Append(outer.Alias is null ? outer.Column : $"{outer.Alias}.{outer.Column}")
                .Append(", inner=")
                .Append(node.InnerTable.Name).Append('.').Append(keys[i].InnerColumn);
        }

        if (node.Spec.InnerFilter is not null)
            detail.Append(", inner-filter=").Append(RenderExpr(node.Spec.InnerFilter));

        if (node.Spec.Residual is not null)
            detail.Append(", residual=").Append(RenderExpr(node.Spec.Residual.Condition));

        if (node.Method == SemiJoinMethod.IndexLookup && node.InnerIndex is not null)
            detail.Append(", index=").Append(node.InnerIndex.Name);

        return $"{method}-{kind}({detail})";
    }

    // ── expression renderer ────────────────────────────────────────────────

    /// <summary>The level a <c>BETWEEN</c> operand must bind tighter than to be printed bare.</summary>
    private static readonly int BetweenOperandFloor = Precedence(NodeType.ExprBetween) + 1;

    /// <summary>
    /// The binding level of an operator, from the precedence declarations of the SQL grammar
    /// (<c>SQLParser.Language.grammar.y</c>), loosest first: <c>OR</c>, <c>AND</c>, <c>NOT</c>, the
    /// <c>LIKE</c> and regex family, <c>=</c> <c>&lt;&gt;</c> <c>BETWEEN</c>, the ordering comparisons,
    /// the string and bit operators, <c>+</c> <c>-</c>, <c>*</c> <c>/</c>, then <c>IS</c> and
    /// <c>IN</c>, then the unary operators. A node that prints self-delimited (a literal, a name, a
    /// call, <c>CAST(...)</c>, <c>CASE ... END</c>, a subquery) never needs parentheses and gets the
    /// highest level.
    /// </summary>
    private static int Precedence(NodeType type) => type switch
    {
        NodeType.ExprOr => 1,
        NodeType.ExprAnd => 2,
        NodeType.ExprNot => 3,
        NodeType.ExprLike or NodeType.ExprILike
            or NodeType.ExprRegexMatch or NodeType.ExprRegexMatchCi
            or NodeType.ExprRegexNotMatch or NodeType.ExprRegexNotMatchCi => 4,
        NodeType.ExprEquals or NodeType.ExprNotEquals or NodeType.ExprBetween
            or NodeType.ExprQuantifiedComparison or NodeType.ExprIsDistinctFrom => 5,
        NodeType.ExprLessThan or NodeType.ExprGreaterThan
            or NodeType.ExprLessEqualsThan or NodeType.ExprGreaterEqualsThan => 6,
        NodeType.ExprConcat or NodeType.ExprBitAnd or NodeType.ExprBitOr or NodeType.ExprBitXor
            or NodeType.ExprShiftLeft or NodeType.ExprShiftRight => 7,
        NodeType.ExprAdd or NodeType.ExprSub => 8,
        NodeType.ExprMult or NodeType.ExprDiv => 9,
        NodeType.ExprIsNull or NodeType.ExprIsNotNull or NodeType.ExprIsTrue or NodeType.ExprIsNotTrue
            or NodeType.ExprIsFalse or NodeType.ExprIsNotFalse
            or NodeType.ExprInSubquery or NodeType.ExprNotInSubquery
            or NodeType.ExprInMembership or NodeType.ExprNotInMembership => 10,
        NodeType.ExprNegate or NodeType.ExprBitNot => 11,
        _ => int.MaxValue,
    };

    /// <summary>
    /// Renders a left-associative binary operator. The left operand is bare unless it binds more
    /// loosely; the right operand is also put in parentheses at the same level, because
    /// <c>a - (b - c)</c> is not <c>a - b - c</c>. The one exception is the same associative
    /// operator on both sides (<c>a AND (b AND c)</c>), where the grouping changes nothing and the
    /// planner's right-nested conjunct lists keep printing as a flat chain.
    /// </summary>
    private static string RenderBinary(NodeAst expr, string op)
    {
        int level = Precedence(expr.nodeType);
        NodeAst right = expr.rightAst!;

        bool sameAssociative = right.nodeType == expr.nodeType && IsAssociative(expr.nodeType);
        int rightFloor = sameAssociative ? level : level + 1;

        return $"{RenderOperand(expr.leftAst!, level)} {op} {RenderOperand(right, rightFloor)}";
    }

    private static bool IsAssociative(NodeType type) =>
        type is NodeType.ExprAnd or NodeType.ExprOr or NodeType.ExprAdd or NodeType.ExprMult
            or NodeType.ExprConcat or NodeType.ExprBitAnd or NodeType.ExprBitOr or NodeType.ExprBitXor;

    /// <summary>Renders <paramref name="operand"/>, in parentheses when it binds more loosely than <paramref name="floor"/>.</summary>
    private static string RenderOperand(NodeAst operand, int floor)
    {
        string text = RenderExpr(operand);
        return Precedence(operand.nodeType) < floor ? $"({text})" : text;
    }

    /// <summary>
    /// Renders a NodeAst expression as a compact, deterministic string.
    ///
    /// <para>The tree carries no parentheses: grouping is its shape. So an operand that binds more
    /// loosely than the operator around it is put in parentheses, or the text would read as a
    /// different expression — <c>a AND (b OR c)</c> printed bare is <c>a AND b OR c</c>, which SQL
    /// reads as <c>(a AND b) OR c</c>. The levels are the grammar's (see <see cref="Precedence"/>);
    /// an operand that binds at least as tightly is printed bare, so a plain chain of conjuncts
    /// prints exactly as before.</para>
    /// </summary>
    public static string RenderExpr(NodeAst expr)
    {
        return expr.nodeType switch
        {
            NodeType.Identifier => expr.yytext ?? "?",
            NodeType.Integer => expr.yytext ?? "?",
            NodeType.Float => expr.yytext ?? "?",
            NodeType.Bool => expr.yytext ?? "?",
            NodeType.Null => "NULL",
            NodeType.String => SqlStringLiteral.Quote(SqlStringLiteral.Decode(expr.yytext ?? "")),
            NodeType.ObjectIdLiteral => expr.yytext ?? "?",
            NodeType.Placeholder => expr.yytext ?? "?",
            NodeType.ExprAllFields => "*",

            NodeType.ExprAlias =>
                $"{RenderExpr(expr.leftAst!)} AS {expr.yytext ?? RenderExpr(expr.rightAst!)}",

            NodeType.ExprEquals => RenderBinary(expr, "="),
            NodeType.ExprNotEquals => RenderBinary(expr, "<>"),
            NodeType.ExprLessThan => RenderBinary(expr, "<"),
            NodeType.ExprGreaterThan => RenderBinary(expr, ">"),
            NodeType.ExprLessEqualsThan => RenderBinary(expr, "<="),
            NodeType.ExprGreaterEqualsThan => RenderBinary(expr, ">="),
            NodeType.ExprIsDistinctFrom => RenderBinary(expr, "IS DISTINCT FROM"),

            NodeType.ExprBetween =>
                $"{RenderOperand(expr.leftAst!, BetweenOperandFloor)} BETWEEN {RenderOperand(expr.extendedOne!, BetweenOperandFloor)} AND {RenderOperand(expr.extendedTwo!, BetweenOperandFloor)}",

            NodeType.ExprAnd => RenderBinary(expr, "AND"),
            NodeType.ExprOr => RenderBinary(expr, "OR"),

            NodeType.ExprLike => RenderBinary(expr, "LIKE"),
            NodeType.ExprILike => RenderBinary(expr, "ILIKE"),
            NodeType.ExprRegexMatch => RenderBinary(expr, "~"),
            NodeType.ExprRegexMatchCi => RenderBinary(expr, "~*"),
            NodeType.ExprRegexNotMatch => RenderBinary(expr, "!~"),
            NodeType.ExprRegexNotMatchCi => RenderBinary(expr, "!~*"),

            NodeType.ExprNot => $"NOT {RenderOperand(expr.leftAst!, Precedence(NodeType.ExprNot))}",
            NodeType.ExprIsNull => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsNull))} IS NULL",
            NodeType.ExprIsNotNull => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsNotNull))} IS NOT NULL",
            NodeType.ExprIsTrue => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsTrue))} IS TRUE",
            NodeType.ExprIsNotTrue => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsNotTrue))} IS NOT TRUE",
            NodeType.ExprIsFalse => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsFalse))} IS FALSE",
            NodeType.ExprIsNotFalse => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprIsNotFalse))} IS NOT FALSE",

            NodeType.ExprAdd => RenderBinary(expr, "+"),
            NodeType.ExprSub => RenderBinary(expr, "-"),
            NodeType.ExprMult => RenderBinary(expr, "*"),
            NodeType.ExprDiv  => RenderBinary(expr, "/"),
            NodeType.ExprNegate => expr.leftAst!.nodeType == NodeType.Identifier
                ? $"-{RenderExpr(expr.leftAst)}"
                : $"-({RenderExpr(expr.leftAst)})",

            NodeType.ExprConcat => RenderBinary(expr, "||"),
            NodeType.ExprBitAnd => RenderBinary(expr, "&"),
            NodeType.ExprBitOr => RenderBinary(expr, "|"),
            NodeType.ExprBitXor => RenderBinary(expr, "#"),
            NodeType.ExprShiftLeft => RenderBinary(expr, "<<"),
            NodeType.ExprShiftRight => RenderBinary(expr, ">>"),
            NodeType.ExprBitNot => expr.leftAst!.nodeType == NodeType.Identifier
                ? $"~{RenderExpr(expr.leftAst)}"
                : $"~({RenderExpr(expr.leftAst)})",

            // Function names are case-insensitive; render them in a canonical lower-case form so the
            // EXPLAIN output is stable regardless of the case the function was written in.
            NodeType.ExprFuncCall when ExtractCall.TryDeconstruct(expr, out string extractField, out NodeAst extractSource) =>
                $"EXTRACT({extractField} FROM {RenderExpr(extractSource)})",

            NodeType.ExprFuncCall =>
                $"{expr.leftAst?.yytext?.ToLowerInvariant() ?? "?"}({(expr.rightAst is null || expr.rightAst.nodeType == NodeType.ExprAllFields ? "*" : RenderExpr(expr.rightAst))})",

            NodeType.ExprCast => $"CAST({RenderExpr(expr.leftAst!)} AS {(expr.rightAst is null ? null : SqlAstRenderer.CastTypeText(expr.rightAst)) ?? "?"})",

            // Argument lists and ARRAY/IN element lists are left-deep chains; render them flat.
            NodeType.ExprArgumentList or NodeType.ExprList =>
                $"{RenderExpr(expr.leftAst!)}, {RenderExpr(expr.rightAst!)}",

            NodeType.ArrayLiteral => $"ARRAY[{(expr.leftAst is null ? "" : RenderExpr(expr.leftAst))}]",

            // The values a subquery returned. The plan names the form, not the rows: a subquery can
            // return thousands of them, and the plan is read by a person.
            NodeType.ExprValueSet => "(...)",

            NodeType.ExprSubscript => $"{RenderExpr(expr.leftAst!)}[{RenderExpr(expr.rightAst!)}]",

            NodeType.ExprCase => RenderCase(expr),

            NodeType.ExprInSubquery => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprInSubquery))} IN (SELECT ...)",
            NodeType.ExprNotInSubquery => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprNotInSubquery))} NOT IN (SELECT ...)",
            NodeType.ExprInMembership => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprInMembership))} IN {RenderMembershipList(expr)}",
            NodeType.ExprNotInMembership => $"{RenderOperand(expr.leftAst!, Precedence(NodeType.ExprNotInMembership))} NOT IN {RenderMembershipList(expr)}",
            NodeType.ExprQuantifiedComparison =>
                $"{RenderExpr(expr.leftAst!)} {QuantifiedComparison.OperatorText(QuantifiedComparison.OperatorOf(expr))} "
                + $"{QuantifiedComparison.QuantifierOf(expr)} ({RenderExpr(expr.rightAst!)})",

            NodeType.ExprScalarSubquery => "(SELECT ...)",
            NodeType.ExprExistsSubquery or NodeType.ExprExistsCorrelated => "EXISTS (SELECT ...)",

            _ => $"[{expr.nodeType}]",
        };
    }

    // ── helpers ────────────────────────────────────────────────────────────

    /// <summary>The list of a membership test: its values, or the subquery that a plain EXPLAIN did not run.</summary>
    private static string RenderMembershipList(NodeAst membership) =>
        SubqueryListFacts.Of(membership) is { Ran: false } ? "(SELECT ...)" : "(...)";

    /// <summary>Renders a CASE for EXPLAIN: <c>CASE [op] WHEN c THEN r … [ELSE e] END</c> (human-readable).</summary>
    private static string RenderCase(NodeAst expr)
    {
        // IF(cond, a, b) is a searched CASE with one WHEN that the parser marked "IF".
        if (ConditionalResultTypes.IsIf(expr) && expr.rightAst?.nodeType == NodeType.ExprCaseWhen && expr.extendedOne is not null)
            return $"IF({RenderExpr(expr.rightAst.leftAst!)}, {RenderExpr(expr.rightAst.rightAst!)}, {RenderExpr(expr.extendedOne)})";

        StringBuilder sb = new("CASE");

        if (expr.leftAst is not null)
            sb.Append(' ').Append(RenderExpr(expr.leftAst));

        foreach (NodeAst clause in CamusDB.Core.CommandsExecutor.Controllers.DML.SQLExecutorBaseCreator
                     .EnumerateWhenClauses(expr.rightAst!))
            sb.Append(" WHEN ").Append(RenderExpr(clause.leftAst!)).Append(" THEN ").Append(RenderExpr(clause.rightAst!));

        if (expr.extendedOne is not null)
            sb.Append(" ELSE ").Append(RenderExpr(expr.extendedOne));

        return sb.Append(" END").ToString();
    }

    private static string RenderCompositeKey(CompositeColumnValue key)
    {
        if (key.Values.Length == 1)
            return RenderColumnValue(key.Values[0]);

        return "(" + string.Join(", ", key.Values.Select(RenderColumnValue)) + ")";
    }

    private static string RenderColumnValue(ColumnValue v) =>
        v.Type switch
        {
            // Quoted through the shared codec, not interpolated: a value containing a quote would
            // otherwise render as a malformed literal ('it's') and a control character would be
            // emitted raw into the plan text.
            CamusDB.Core.Catalogs.Models.ColumnType.String => SqlStringLiteral.Quote(v.StrValue ?? ""),
            CamusDB.Core.Catalogs.Models.ColumnType.Id => v.StrValue ?? "?",
            CamusDB.Core.Catalogs.Models.ColumnType.Integer64 => v.LongValue.ToString(CultureInfo.InvariantCulture),
            CamusDB.Core.Catalogs.Models.ColumnType.Float64 => v.FloatValue.ToString(CultureInfo.InvariantCulture),
            CamusDB.Core.Catalogs.Models.ColumnType.Bool => v.BoolValue.ToString(CultureInfo.InvariantCulture).ToLowerInvariant(),
            CamusDB.Core.Catalogs.Models.ColumnType.Null => "NULL",
            _ => "?",
        };

    private static string RenderAggregateCall(NodeAst proj)
    {
        NodeAst target = QueryExpressionClassifier.UnwrapAlias(proj);
        return RenderExpr(target);
    }

}
