
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

public enum QueryPlanStepType
{
    FullScanFromIndex,
    FullScanFromTableIndex,
    SortBy,
    Aggregate,
    HavingFilter,
    ReduceToProjections,
    Distinct,
    Limit,
    QueryFromIndex,
    RangeScanFromIndex,
    SemiJoinProbe,
    InListScanFromIndex,

    /// <summary>The lock step of <c>SELECT … FOR UPDATE</c> (<see cref="Plans.LockRowsNode"/>).</summary>
    LockRows,

    /// <summary>The conjuncts that run a correlated subquery, above the semi joins (<see cref="Plans.SubqueryFilterNode"/>).</summary>
    SubqueryFilter,

    /// <summary>
    /// The candidate rows of a jsonb predicate, read from a GIN index (<see cref="Plans.GinIndexScanNode"/>).
    /// Like an IN-list scan it has no index step fields; the node carries the entries.
    /// </summary>
    GinScanFromIndex
}
