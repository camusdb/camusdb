/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Limits how many range readers all table scans of one engine run at the same time
/// (<see cref="TableRowScanner"/>). A reader uses a core for as long as it runs. Without a limit, a few scans
/// take every core of the node, and each storage call of the other statements waits for a thread.
///
/// <para>An engine has one slot for every two cores. One scan on a quiet node then gets the readers it asks
/// for, several scans get about one reader each, and the rest of the cores serve the other statements.</para>
///
/// <para>Nothing waits for the budget. The first reader of a scan runs with or without a slot, so a scan always
/// moves on, and it reads fewer ranges at the same time while other scans hold the slots.</para>
/// </summary>
internal sealed class ScanWorkerBudget
{
    private int free;

    /// <param name="slots">The number of readers that can hold a slot at the same time.</param>
    internal ScanWorkerBudget(int slots)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(slots);
        free = slots;
    }

    /// <summary>Slots nobody holds now.</summary>
    internal int Free => Volatile.Read(ref free);

    /// <summary>Takes one slot, or returns false at once when none is free.</summary>
    internal bool TryAcquire()
    {
        int seen = Volatile.Read(ref free);

        while (seen > 0)
        {
            int before = Interlocked.CompareExchange(ref free, seen - 1, seen);

            if (before == seen)
                return true;

            seen = before;
        }

        return false;
    }

    /// <summary>Gives back a slot that <see cref="TryAcquire"/> took.</summary>
    internal void Release() => Interlocked.Increment(ref free);
}
