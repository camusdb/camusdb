/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Models.Plans;

/// <summary>
/// The conjuncts of a single-table WHERE that hold a correlated subquery, and the conjuncts that must run
/// after one (see <see cref="Controllers.Queries.FilterConjunctOrder"/>).
///
/// <para>A <see cref="FilterNode"/> has no operator: the scan evaluates its predicate. This node is an
/// operator of its own, above the semi and anti joins, because each evaluation can run a query. The subquery
/// then runs only for the rows that the row-only predicates and the semi joins keep, and the filter in the
/// scan stays one that a remote node can evaluate. The planner puts it below the semi joins only when one of
/// them has a condition that can raise an error, which a subquery conjunct can guard.</para>
///
/// <para>It keeps the order of its input. A join plan has no such node: the join executor runs
/// <see cref="QueryPlan.SubqueryFilter"/> above its semi joins.</para>
/// </summary>
public sealed class SubqueryFilterNode : PhysicalPlanNode
{
    /// <summary>The conjunction this node evaluates; the same tree as <see cref="QueryPlan.SubqueryFilter"/>.</summary>
    public NodeAst Predicate { get; }

    public SubqueryFilterNode(NodeAst predicate, PhysicalPlanNode input)
    {
        Predicate = predicate;
        Input = input;
        OutputOrdering = input.OutputOrdering;
    }
}
