/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.Statistics;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Chooses how each <see cref="SemiJoinNode"/> of a plan runs, after <see cref="CostEstimator.AnnotatePlan"/>
/// has estimated the rows of its outer input. A node with no index on its inner key runs as a hash join.
/// A node with one compares the two costs of <see cref="CostEstimator.SemiJoinCost"/>: a hash join reads
/// the inner table once, an index lookup probes the index once for each outer row.
///
/// <para>Without a row count for the inner table, a node with an index keeps the index lookup: with no
/// evidence, a lookup for each outer row is bounded by the outer side, and a full inner read is not.
/// <c>@{FORCE_INDEX=...}</c> on the inner table of the subquery forces the index lookup.</para>
///
/// <para>The choice is made on each plan build and is not cached: the plan caches keep only the scan
/// decision and the join order, and the semi and anti join nodes are built again from the ticket on
/// each execution. The executor can still leave the chosen method at run time: a hash build that passes
/// its memory limit spills, or, with spilling off, moves to the index or a nested loop.</para>
/// </summary>
internal static class SemiJoinMethodChooser
{
    public static void Choose(PhysicalPlanNode? root, Dictionary<string, ColumnValue>? parameters, DatabaseDescriptor database, StatisticsManager? stats)
    {
        for (PhysicalPlanNode? node = root; node is not null; node = node.Input)
        {
            if (node is not SemiJoinNode semiJoin)
                continue;

            SemiJoinMethod method = ChooseMethod(semiJoin, parameters, database, stats);
            if (method == semiJoin.Method)
                continue;

            semiJoin.Method = method;

            long outerRows = CostEstimator.SemiJoinOuterRows(semiJoin, semiJoin.Input?.EstimatedCardinality ?? CostEstimator.DefaultTableRowCount);
            semiJoin.Cost = CostEstimator.SemiJoinCost(semiJoin, outerRows, semiJoin.EstimatedCardinality ?? outerRows, parameters, database, stats);
        }
    }

    private static SemiJoinMethod ChooseMethod(SemiJoinNode node, Dictionary<string, ColumnValue>? parameters, DatabaseDescriptor database, StatisticsManager? stats)
    {
        if (node.InnerIndex is null)
            return SemiJoinMethod.Hash;

        if (node.Spec.InnerIndexForced)
            return SemiJoinMethod.IndexLookup;

        if (stats?.GetRowCountEstimate(database, node.InnerTable) is null)
            return SemiJoinMethod.IndexLookup;

        long outerRows = CostEstimator.SemiJoinOuterRows(node, node.Input?.EstimatedCardinality ?? CostEstimator.DefaultTableRowCount);
        SemiJoinMethod current = node.Method;

        node.Method = SemiJoinMethod.IndexLookup;
        double index = CostEstimator.SemiJoinCost(node, outerRows, outerRows, parameters, database, stats).Total;

        node.Method = SemiJoinMethod.Hash;
        double hash = CostEstimator.SemiJoinCost(node, outerRows, outerRows, parameters, database, stats).Total;

        node.Method = current;

        return hash < index ? SemiJoinMethod.Hash : SemiJoinMethod.IndexLookup;
    }
}
