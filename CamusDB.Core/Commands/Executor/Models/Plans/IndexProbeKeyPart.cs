/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models.Plans;

/// <summary>
/// The value that one key column of a join's index probe takes: a column of the left row, or a
/// constant that a predicate fixes the column to. A probe key is a list of these parts, one for each
/// leading key column of the index, in key order.
///
/// <para>A constant is never NULL and always has the type of the key column, because the key encoding
/// is per type. A left value can be NULL at run time, and such a row is not probed.</para>
///
/// <para>A part only narrows what the probe reads. The predicate it comes from stays in the join's
/// <c>ON</c> or in the right-side filter, and each row that the probe returns is checked against
/// both.</para>
/// </summary>
public readonly record struct IndexProbeKeyPart
{
    /// <summary>The key column of the right table, without a qualifier.</summary>
    public string RightColumn { get; }

    /// <summary>The qualified key of the left row, such as <c>u.id</c>; null for a constant part.</summary>
    public string? LeftLookupColumn { get; }

    /// <summary>The constant; null for a part that reads the left row.</summary>
    public ColumnValue? Constant { get; }

    /// <summary>True when the value comes from the left row, so it changes between probes.</summary>
    public bool IsLeftBound => Constant is null;

    private IndexProbeKeyPart(string rightColumn, string? leftLookupColumn, ColumnValue? constant)
    {
        RightColumn = rightColumn;
        LeftLookupColumn = leftLookupColumn;
        Constant = constant;
    }

    public static IndexProbeKeyPart FromLeft(string rightColumn, string leftLookupColumn) => new(rightColumn, leftLookupColumn, null);

    public static IndexProbeKeyPart FromConstant(string rightColumn, ColumnValue constant) => new(rightColumn, null, constant);
}
