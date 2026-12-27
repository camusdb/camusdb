/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections;

using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models.Predicates;

/// <summary>
/// The values of <c>column IN (SELECT …)</c> in a plain EXPLAIN, which does not run the subquery: their
/// number is the planner's estimate, and no value is known. The planner can choose and price an IN-list
/// scan with it (<see cref="AnalyzedInList.Values"/>), and the plan never runs.
///
/// <para>Code that needs a value must test for this class first. A read of an item throws, because any
/// value given here would look like one that the subquery returned.</para>
/// </summary>
internal sealed class UnknownValueList : IReadOnlyList<ColumnValue>
{
    /// <summary>The estimated number of values, at least one.</summary>
    public int Count { get; }

    /// <summary>The type of the subquery's column, or null when the statement does not show it.</summary>
    public ColumnType? Type { get; }

    public UnknownValueList(long estimatedRows, ColumnType? type)
    {
        Count = (int)Math.Clamp(estimatedRows, 1, int.MaxValue);
        Type = type;
    }

    public ColumnValue this[int index] => throw NoValue();

    public IEnumerator<ColumnValue> GetEnumerator() => throw NoValue();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    private static CamusDBException NoValue() => new(
        CamusDBErrorCodes.InvalidInternalOperation,
        "EXPLAIN did not run the subquery of an IN list, so the list has no values to read");
}
