
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Transactions;

/// <summary>
/// The wait of a schema change for the commits in flight that wrote its tables before the change
/// (<see cref="KvTransactionsManager.WaitForCommitsPlannedBeforeAsync"/>).
///
/// <para><see cref="Settled"/> completes when each of those commits has a terminal outcome, or is too
/// old to land anything. It ends as cancelled when the transaction manager is disposed.</para>
///
/// <para><see cref="Stalled"/> completes when every commit the wait still has was left without an
/// outcome: its last attempt returned to the client unresolved, and no attempt runs. It never
/// completes when the commits end in the ordinary way. It is never taken back: a commit that its
/// client resumes ends through <see cref="Settled"/>.</para>
/// </summary>
internal sealed record CommitDrain(Task Settled, Task Stalled);
