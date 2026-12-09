/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.App.Models;

/// <summary>
/// One <c>orderBy</c> key of a <see cref="QueryRequest"/>, as the JSON body carries it.
///
/// <para>The body has its own type because the JSON reader cannot fill the engine type
/// <see cref="QueryOrderBy"/>: that is a struct with get-only properties, so the reader returns its
/// default value, with a null column name and the ascending direction, and reports no error. The
/// separate type also keeps <see cref="QueryOrderBy.Expression"/> out of reach of a request.</para>
/// </summary>
public sealed class QueryRequestOrderBy
{
    /// <summary>The column to order by. The engine refuses a key without one.</summary>
    public string? ColumnName { get; set; }

    /// <summary>The direction as a number: 0 is ascending, the default, and 1 is descending.</summary>
    public OrderType Type { get; set; }
}
