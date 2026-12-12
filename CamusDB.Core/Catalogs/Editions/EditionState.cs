/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// The state of a schema edition. The numbers are persisted in the edition records, so a new state goes
/// at the end.
///
/// <para>A database has one edition that unqualified requests use when no migration is live: the one in
/// <see cref="Current"/>. During a migration two editions are live, the previous one (still
/// <see cref="Current"/>) and the new one (<see cref="Starting"/>, <see cref="Active"/>,
/// <see cref="Completing"/> or <see cref="RollingBack"/>).</para>
/// </summary>
public enum EditionState
{
    /// <summary>
    /// The block that creates the edition is being published, or its expand work runs. No request can
    /// select the edition. Requests with no edition use the previous edition.
    /// </summary>
    Starting = 0,

    /// <summary>
    /// The edition can be selected, and so can the previous one. A request with no edition resolves each
    /// name in the previous edition, and on a miss in this one.
    /// </summary>
    Active = 1,

    /// <summary>
    /// The completion runs: the previous edition is <see cref="Retired"/>, and the job drops what only the
    /// previous edition used. This edition and requests with no edition resolve in this edition.
    /// </summary>
    Completing = 2,

    /// <summary>The live edition when no migration is live; the previous edition during a migration.</summary>
    Current = 3,

    /// <summary>
    /// The rollback runs: this edition can no longer be selected, and the job undoes what it changed.
    /// Requests with no edition use the previous edition.
    /// </summary>
    RollingBack = 4,

    /// <summary>The rollback ended. The edition cannot be selected, and its name is not used again.</summary>
    RolledBack = 5,

    /// <summary>A later edition was completed. The edition cannot be selected, and its name is not used again.</summary>
    Retired = 6,
}
