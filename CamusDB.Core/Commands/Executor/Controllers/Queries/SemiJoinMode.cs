/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The three kinds of a semi or anti join (<see cref="CamusDB.Core.CommandsExecutor.Models.Plans.SemiJoinNode"/>).
/// Each kind emits the left (outer) row unchanged and at most one time, and no column of the right
/// (inner) side reaches the output. A key matches only a key equal to it with no NULL component,
/// and a residual condition matches only when it is TRUE: UNKNOWN is no match.
///
/// <para>These kinds are not members of <see cref="CamusDB.Core.CommandsExecutor.Models.Queries.JoinKind"/>,
/// because no binary join operator runs them: the join order search and the join operators keep
/// their inner and left outer contract.</para>
/// </summary>
public enum SemiJoinMode
{
    /// <summary>
    /// <c>IN</c> and <c>EXISTS</c>: emit the left row when at least one right row matches its key and
    /// the residual condition. A NULL key on either side never matches, so a left row with a NULL key
    /// is never emitted.
    /// </summary>
    Semi,

    /// <summary>
    /// <c>NOT EXISTS</c>, and <c>NOT IN</c> when neither column can hold a NULL: emit the left row when
    /// no right row matches. A left row with a NULL key matches nothing, so it is emitted. A right row
    /// with a NULL key never matches.
    /// </summary>
    Anti,

    /// <summary>
    /// <c>NOT IN</c>, by the rules of SQL three-valued logic:
    /// <list type="number">
    /// <item>When the right side has no row after its filter, every left row is emitted, also one with
    /// a NULL key (<c>NULL NOT IN ()</c> is TRUE).</item>
    /// <item>Otherwise, when a right key is NULL, no left row is emitted (<c>x NOT IN (…, NULL)</c> is
    /// FALSE or UNKNOWN).</item>
    /// <item>Otherwise a left row with a NULL key is not emitted, and another left row is emitted when
    /// no right key equals it.</item>
    /// </list>
    /// When the right column is NOT NULL the search for a NULL right key is skipped; rules 1 and 3
    /// still apply.
    /// </summary>
    NullAwareAnti,
}

/// <summary>
/// How a <see cref="CamusDB.Core.CommandsExecutor.Models.Plans.SemiJoinNode"/> finds the right rows of
/// a left row. The planner chooses it by cost; every method gives the same rows, in the order of the
/// left input.
/// </summary>
public enum SemiJoinMethod
{
    /// <summary>
    /// One scan of the right table builds a hash table of its keys, and each left row probes it. When
    /// the build passes the spill limit, both sides are partitioned to files by a hash of the key and
    /// each partition is joined on its own (the spilled form).
    /// </summary>
    Hash,

    /// <summary>
    /// One lookup in an index on the right key for each left row. Cheap when the left side is small
    /// next to the right table.
    /// </summary>
    IndexLookup,
}
