
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Models.Plans;

/// <summary>
/// Which physical side of the join is materialised into the hash table.
/// <see cref="Right"/> is the default (build = declared right source).
/// <see cref="Left"/> is chosen when the left input has a smaller
/// estimated cardinality — it streams the right source as the probe side and
/// materialises the left subtree into the hash table.
/// </summary>
public enum HashJoinBuildSide { Right, Left }

/// <summary>
/// Hash join: materialise the build side into an in-memory hash table keyed on the
/// equi-join columns, then stream the probe side (<see cref="PhysicalPlanNode.Input"/>) and
/// look up each row.
///
/// NULL join-key values are excluded from the build table and never match from the probe
/// stream — consistent with SQL semantics where NULL = NULL is unknown. For an inner join such a
/// probe row is dropped; for <see cref="JoinKind.LeftOuter"/> it is emitted padded.
///
/// <para>A <see cref="JoinKind.LeftOuter"/> node always has <see cref="BuildSide"/> =
/// <see cref="HashJoinBuildSide.Right"/>: the preserved (left) side is the probe, so an
/// unmatched probe row is padded at once, in stream order, with no per-build-row matched flag
/// and no second pass over the hash table. The planner does not consult the smaller-side rule
/// for this kind, and the executor refuses the other pairing.</para>
///
/// When <c>CamusDBOptions.SpillEnabled</c> is true and the build side exceeds
/// <c>CamusDBOptions.SpillEffectiveThreshold</c> rows or <c>CamusDBOptions.SpillEffectiveThresholdBytes</c>
/// estimated bytes, the executor routes to the Grace/hybrid hash
/// join: both sides are partitioned to spill files by hash of the join key, then each partition
/// pair is joined in memory. Skewed partitions that still exceed the threshold are recursively
/// repartitioned; beyond the recursion depth limit a nested-loop join over the partition files
/// is used as a bounded-memory backstop.
/// When spill is disabled and the build exceeds <c>CamusDBOptions.HashJoinMaxBuildRows</c> rows
/// or <c>CamusDBOptions.HashJoinMaxBuildBytes</c> estimated bytes, the executor falls back to
/// nested-loop (full-scan fallback, no spill).
///
/// <see cref="CanDecomposeToLocalPlusMerge"/> is false and
/// <see cref="PhysicalPlanNode.OutputOrdering"/> is null: hash join does not preserve order.
/// </summary>
public sealed class HashJoinNode : PhysicalPlanNode
{
    /// <summary>Inner or left outer; see the class summary for the build-side rule.</summary>
    public JoinKind Kind { get; init; } = JoinKind.Inner;

    /// <summary>
    /// The declared right side of the join. <see cref="PhysicalPlanNode.Input"/> is always the left
    /// side. The planner does not swap the two when it builds the smaller left input: it sets
    /// <see cref="BuildSide"/> instead, and this source is then the probe. Read
    /// <see cref="BuildSide"/> before treating this source as the build.
    /// </summary>
    public BoundJoinRightSource BuildSource { get; }

    /// <summary>Full ON predicate including residual non-equi conjuncts.</summary>
    public NodeAst? OnPredicate { get; }

    /// <summary>
    /// Qualified left-side (probe) lookup column names, one per equi-key conjunct, e.g. <c>o.id</c>.
    /// Parallel to <see cref="BuildKeyColumns"/>. When a key of either side is an expression, both lists
    /// are a <c>JoinKeyExpressionList</c>: an expression key has a placeholder name that no row carries,
    /// and the key extractor computes its value from the row. Read a key through the extractor, never
    /// by name.
    /// </summary>
    public IReadOnlyList<string> ProbeKeyColumns { get; }

    /// <summary>
    /// Unqualified column names on the build (right) side, e.g. <c>order_id</c>.
    /// Parallel to <see cref="ProbeKeyColumns"/>, which says when a key is an expression.
    /// </summary>
    public IReadOnlyList<string> BuildKeyColumns { get; }

    /// <summary>
    /// Single-table predicate pushed into the scan of the right table (<see cref="BuildSource"/>).
    /// The name dates from when the right table was always the build. With
    /// <see cref="BuildSide"/> = <see cref="HashJoinBuildSide.Left"/> the right table is the probe,
    /// and this filter applies to the probe rows. EXPLAIN labels it <c>build-filter=</c> or
    /// <c>probe-filter=</c> by that role.
    /// </summary>
    public NodeAst? BuildExecutionFilter { get; init; }

    /// <summary>
    /// The physical input that reads the right table (<see cref="BuildSource"/>), when the planner
    /// gave it its own access path: an index range or IN-list scan driven by the pushed filter, with
    /// the rest of that filter as its residual. Null means the operator reads the right table with
    /// a full scan and applies <see cref="BuildExecutionFilter"/> to each row. The right side is the
    /// build for a right build and the probe for a left build; either way, every read of it (the
    /// build, the Grace partitioning, the nested-loop fallback) goes through this node, so the plan
    /// and the reads agree. A broadcast probe of the right table reads it span by span with the
    /// filter instead; the rows are the same.
    /// </summary>
    public PhysicalPlanNode? RightPhysicalNode { get; internal set; }

    /// <summary>
    /// Which physical side is materialised. Set by the planner's build-side selection.
    /// Default is <see cref="HashJoinBuildSide.Right"/> (declared right = build).
    /// When <see cref="HashJoinBuildSide.Left"/>, the executor builds from
    /// <see cref="PhysicalPlanNode.Input"/> and probes <see cref="BuildSource"/> instead.
    /// </summary>
    public HashJoinBuildSide BuildSide { get; init; } = HashJoinBuildSide.Right;

    public HashJoinNode(
        PhysicalPlanNode probe,
        BoundJoinRightSource buildSource,
        NodeAst? onPredicate,
        IReadOnlyList<string> probeKeyColumns,
        IReadOnlyList<string> buildKeyColumns)
    {
        Input = probe;
        BuildSource = buildSource;
        OnPredicate = onPredicate;
        ProbeKeyColumns = probeKeyColumns;
        BuildKeyColumns = buildKeyColumns;
    }

    public override bool CanDecomposeToLocalPlusMerge => false;
}
