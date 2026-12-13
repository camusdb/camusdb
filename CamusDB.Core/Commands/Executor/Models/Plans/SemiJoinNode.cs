/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;

namespace CamusDB.Core.CommandsExecutor.Models.Plans;

/// <summary>
/// A semi or anti join of the outer plan (<see cref="PhysicalPlanNode.Input"/>) with one inner table,
/// built from a <see cref="SemiJoinSpec"/>: an <c>IN</c>, <c>NOT IN</c>, <c>EXISTS</c> or
/// <c>NOT EXISTS</c> conjunct lifted out of the WHERE. It emits each outer row unchanged, at most one
/// time, and in the order of its input, so a sort the planner elided under it stays correct. No inner
/// column reaches its output.
///
/// <para>The node reads its outer input as a row stream, so it runs both in a single-table plan
/// (<see cref="Controllers.QueryExecutor"/>, rows keyed by bare names) and above the join tree of a
/// join plan (<see cref="Controllers.Queries.QueryJoinExecutor"/>, rows keyed by <c>alias.column</c>);
/// <see cref="OuterKeys"/> holds the keys for the plan it is in. The binary join operators are not
/// used: they read their inputs through the join tree only, and emit merged rows.</para>
///
/// <para><see cref="Method"/> is chosen by the planner after the cost annotation, from the estimated
/// outer rows and the row count of the inner table. See <see cref="SemiJoinExecutor"/> for the
/// methods, the NULL rules and the locks.</para>
/// </summary>
public sealed class SemiJoinNode : PhysicalPlanNode
{
    /// <summary>The kind; see <see cref="SemiJoinMode"/>.</summary>
    public SemiJoinMode Mode => Spec.Mode;

    /// <summary>The lifted conjunct this node runs.</summary>
    public SemiJoinSpec Spec { get; }

    /// <summary>The inner table.</summary>
    public TableDescriptor InnerTable => Spec.InnerTable;

    /// <summary>The index the <see cref="SemiJoinMethod.IndexLookup"/> method reads, or null.</summary>
    public TableIndexSchema? InnerIndex => Spec.InnerIndex;

    /// <summary>The key of each equality key in an outer row of this plan, parallel to <see cref="InnerKeys"/>.</summary>
    public IReadOnlyList<string> OuterKeys { get; }

    /// <summary>The inner key columns as bare names, parallel to <see cref="OuterKeys"/>.</summary>
    public IReadOnlyList<string> InnerKeys { get; }

    /// <summary>
    /// How the node finds the inner rows of an outer row. <see cref="SemiJoinMethod.IndexLookup"/>
    /// only when <see cref="InnerIndex"/> is set.
    /// </summary>
    public SemiJoinMethod Method { get; internal set; }

    /// <param name="outerInput">The plan of the outer query.</param>
    /// <param name="spec">The lifted conjunct.</param>
    /// <param name="qualifiedOuterRows">True in a join plan, whose rows key each cell as <c>alias.column</c>.</param>
    public SemiJoinNode(PhysicalPlanNode outerInput, SemiJoinSpec spec, bool qualifiedOuterRows)
    {
        Input = outerInput;
        Spec = spec;
        OuterKeys = spec.OuterRowKeys(qualifiedOuterRows);
        InnerKeys = spec.InnerKeyColumns();
        Method = spec.InnerIndex is not null ? SemiJoinMethod.IndexLookup : SemiJoinMethod.Hash;
        OutputOrdering = outerInput.OutputOrdering;
    }
}
