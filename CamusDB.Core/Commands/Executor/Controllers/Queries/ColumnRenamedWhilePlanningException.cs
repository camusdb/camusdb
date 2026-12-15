/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Raised by the planner when a column of a table got another name between the bind of the statement and the end of
/// its plan (<see cref="Models.QueryPlan.RequireBoundNames()"/>). The statement read nothing yet.
///
/// <para>It has a type of its own so that <see cref="ConsistentSelectCursor"/> can tell it from the conflicts that a
/// new plan does not cure: the cursor binds and plans the SELECT again, and the caller sees nothing. Where no cursor
/// catches it, it is the retryable <see cref="CamusDBErrorCodes.TransactionConflict"/>.</para>
/// </summary>
internal sealed class ColumnRenamedWhilePlanningException(string tableName) : CamusDBException(
    CamusDBErrorCodes.TransactionConflict,
    $"A column of table '{tableName}' was renamed while the statement was planned; retry the transaction from BEGIN")
{
}
