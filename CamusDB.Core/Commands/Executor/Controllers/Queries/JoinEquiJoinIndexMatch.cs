
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Describes an indexed equi-join probe on the right join input: the index, and the value of each
/// leading key column the probe binds (<see cref="JoinIndexProbeSelector"/> selects both).
/// </summary>
internal sealed class JoinEquiJoinIndexMatch
{
    public TableIndexSchema Index { get; }

    /// <summary>
    /// One part for each bound key column, from the first key column of <see cref="Index"/>. At least
    /// one part reads the left row.
    /// </summary>
    public IReadOnlyList<IndexProbeKeyPart> KeyParts { get; }

    /// <summary>
    /// True when an index hint names <see cref="Index"/>. The planner then runs the probe and does not
    /// compare it with a hash or a merge join.
    /// </summary>
    public bool Forced { get; }

    /// <summary>
    /// Qualified left-side lookup key in merged rows, e.g. <c>u.id</c>, of the first part that reads
    /// the left row.
    /// </summary>
    public string LeftLookupColumn { get; }

    /// <summary>The indexed column that <see cref="LeftLookupColumn"/> binds, e.g. <c>user_id</c>.</summary>
    public string RightIndexColumn { get; }

    public JoinEquiJoinIndexMatch(TableIndexSchema index, IReadOnlyList<IndexProbeKeyPart> keyParts, bool forced = false)
    {
        Index = index;
        KeyParts = keyParts;
        Forced = forced;
        LeftLookupColumn = "";
        RightIndexColumn = "";

        foreach (IndexProbeKeyPart part in keyParts)
        {
            if (!part.IsLeftBound)
                continue;

            LeftLookupColumn = part.LeftLookupColumn!;
            RightIndexColumn = part.RightColumn;
            break;
        }
    }

    /// <summary>True when a part of the probe key binds the right column <paramref name="column"/>.</summary>
    public bool BindsColumn(string column)
    {
        foreach (IndexProbeKeyPart part in KeyParts)
        {
            if (string.Equals(part.RightColumn, column, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>
    /// True when each probe is a point lookup: the index is unique and every key column is bound. A
    /// unique index with fewer bound columns can hold many entries for one probe.
    /// </summary>
    public bool UseUniqueLookup => Index.Type == IndexType.Unique && KeyParts.Count == Index.Columns.Length;
}
