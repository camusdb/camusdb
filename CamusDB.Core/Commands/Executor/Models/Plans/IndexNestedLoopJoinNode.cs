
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
/// Index nested-loop join: probe the right table via an index per left row. For
/// <see cref="JoinKind.LeftOuter"/> a left row whose probe returns no accepted row, or whose lookup
/// value is NULL (never probed), is emitted once, padded with NULL right columns.
///
/// <para>The probe binds the first <see cref="KeyParts"/>.Count key columns of <see cref="Index"/>.
/// It is a point lookup only when the index is unique and every key column is bound
/// (<see cref="UseUniqueLookup"/>). Otherwise it reads the range of entries that start with the
/// bound values, also for a unique index, where one prefix can have many entries.</para>
/// </summary>
public sealed class IndexNestedLoopJoinNode : PhysicalPlanNode
{
    /// <summary>Inner or left outer; the left input is the preserved side of an outer join.</summary>
    public JoinKind Kind { get; init; } = JoinKind.Inner;

    public BoundTableSource RightSource { get; }

    public NodeAst OnPredicate { get; }

    public NodeAst? RightExecutionFilter { get; init; }

    public TableIndexSchema Index { get; }

    /// <summary>
    /// The value of each bound key column, in key order from the first key column of
    /// <see cref="Index"/>. At least one part reads the left row.
    /// </summary>
    public IReadOnlyList<IndexProbeKeyPart> KeyParts { get; }

    /// <summary>The left column of the first part that reads the left row, e.g. <c>u.id</c>.</summary>
    public string LeftLookupColumn { get; }

    /// <summary>The key column that <see cref="LeftLookupColumn"/> binds, e.g. <c>user_id</c>.</summary>
    public string RightIndexColumn { get; }

    /// <summary>A probe that binds the first key column of <paramref name="index"/> to one left column.</summary>
    public IndexNestedLoopJoinNode(
        PhysicalPlanNode left,
        BoundTableSource rightSource,
        NodeAst onPredicate,
        TableIndexSchema index,
        string leftLookupColumn,
        string rightIndexColumn)
        : this(left, rightSource, onPredicate, index, [IndexProbeKeyPart.FromLeft(rightIndexColumn, leftLookupColumn)])
    {
    }

    public IndexNestedLoopJoinNode(
        PhysicalPlanNode left,
        BoundTableSource rightSource,
        NodeAst onPredicate,
        TableIndexSchema index,
        IReadOnlyList<IndexProbeKeyPart> keyParts)
    {
        Input = left;
        RightSource = rightSource;
        OnPredicate = onPredicate;
        Index = index;
        KeyParts = keyParts;

        foreach (IndexProbeKeyPart part in keyParts)
        {
            if (!part.IsLeftBound)
                continue;

            LeftLookupColumn = part.LeftLookupColumn!;
            RightIndexColumn = part.RightColumn;
            return;
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"The probe of index '{index.Name}' reads no column of the left row");
    }

    /// <summary>True when each probe is a point lookup that returns at most one row.</summary>
    public bool UseUniqueLookup => Index.Type == IndexType.Unique && KeyParts.Count == Index.Columns.Length;
}
