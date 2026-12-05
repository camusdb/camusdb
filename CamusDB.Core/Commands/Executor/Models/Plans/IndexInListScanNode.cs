/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Models.Plans;

/// <summary>
/// Drives N index seeks for <c>column IN (v1, v2, …)</c> and unions the results.
/// The list column is the key column at position <see cref="Prefix"/>.Count of the index. The key
/// columns before it are fixed by the equalities of the query (<see cref="Prefix"/>), so each value
/// seeks the key <c>(prefix…, v)</c> (<see cref="SeekKey"/>). With no prefix the list column leads
/// the index.
/// When the seek key is the whole key of a unique index, each value is one <c>LookupUnique</c>
/// point lookup (<see cref="IsPointLookup"/>): a unique index of one column, or
/// <c>PRIMARY KEY (studio_id, id)</c> under <c>studio_id = ? AND id IN (…)</c>. For every other
/// index each value becomes one equality range scan over the entries that share the seek key: a
/// non-unique index, and a unique index with key columns after the list column.
/// Duplicate row IDs (from a repeated value or overlapping non-unique entries)
/// are suppressed so every matched row is emitted at most once.
/// </summary>
public sealed class IndexInListScanNode : PhysicalPlanNode
{
    public TableIndexSchema Index { get; }

    /// <summary>The indexed column being tested against the value list.</summary>
    public string ColumnName { get; }

    /// <summary>Non-null, non-duplicate constant values to seek (NULLs already stripped).</summary>
    public IReadOnlyList<ColumnValue> Values { get; }

    /// <summary>
    /// The values of the key columns before the list column, from equalities of the query. Empty when
    /// the list column leads the index. The equalities stay in the residual filter, so a second
    /// equality on a prefix column with another value still removes every row.
    /// </summary>
    public IReadOnlyList<ColumnValue> Prefix { get; }

    /// <summary>
    /// The IN-list conjunct this scan answers. The planner drops this conjunct, and no other, from
    /// the residual filter. Null when the node is built outside the planner.
    /// </summary>
    public NodeAst? SourceConjunct { get; init; }

    /// <summary>Bound table source when used as a join leaf; null for single-table plans.</summary>
    public BoundTableSource? BoundSource { get; init; }

    /// <summary>Residual filter applied to fetched rows after the IN-list scan; null means no additional filter.</summary>
    public NodeAst? ExecutionFilter { get; init; }

    /// <summary>
    /// True when each value is one point lookup, false when each value is a range seek. The index
    /// type alone does not decide this: a unique index with key columns after the list column holds
    /// many entries for one seek key, and a point lookup of that partial key finds nothing.
    /// </summary>
    public bool IsPointLookup => Index.Type == IndexType.Unique && Index.Columns.Length == Prefix.Count + 1;

    public override bool CanDecomposeToLocalPlusMerge => true;

    public IndexInListScanNode(TableIndexSchema index, string columnName, IReadOnlyList<ColumnValue> values, IReadOnlyList<ColumnValue>? prefix = null)
    {
        Index = index;
        ColumnName = columnName;
        Values = values;
        Prefix = prefix ?? [];
    }

    /// <summary>The key one list value seeks: the prefix values, then <paramref name="value"/>.</summary>
    public CompositeColumnValue SeekKey(ColumnValue value)
    {
        int prefixLength = Prefix.Count;
        if (prefixLength == 0)
            return new CompositeColumnValue(new[] { value });

        ColumnValue[] key = new ColumnValue[prefixLength + 1];
        for (int i = 0; i < prefixLength; i++)
            key[i] = Prefix[i];

        key[prefixLength] = value;
        return new CompositeColumnValue(key);
    }
}
