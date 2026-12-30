
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Cache;

/// <summary>
/// Coordinates a single-flight execution for one cache fingerprint. One caller is designated
/// the <em>owner</em> and executes the full query plan; concurrent callers for the same
/// fingerprint become <em>waiters</em> and block until the owner either publishes an entry or
/// signals failure. If the wait exceeds the configured deadline, the waiter exits and executes
/// independently.
///
/// <para>Instances are created by <see cref="IQueryResultCache.EnterSingleFlight"/>. The slot of the
/// owner and the slots of its waiters share one completion signal, which wakes all waiters at once.</para>
///
/// <para><b>The slot carries a completion signal, never rows.</b> It reports only whether an
/// entry was published; a woken waiter must re-probe the cache through the ordinary read path.
/// Handing the owner's result object to waiters would bypass that path: the entry can be evicted
/// by a write that commits between the owner materializing it and signalling, and a waiter that
/// yielded those detached rows would be serving state that predates a committed write — plus it
/// would skip the schema-dependency check and strict validation every other reader performs.</para>
///
/// <para><b>Owner contract:</b> the caller that receives a slot with <see cref="IsOwner"/>
/// <c>= true</c> calls <see cref="IQueryResultCache.ExitSingleFlight"/> when its run ends, with
/// <c>true</c> when an entry was stored and <c>false</c> on any failure (cancellation, generation
/// fence rejection, byte cap exceeded). A second call does nothing.</para>
///
/// <para><b>Waiter contract:</b> callers with <see cref="IsOwner"/> <c>= false</c> call
/// <see cref="WaitAsync"/> to block. On a <c>true</c> signal they re-probe the cache and serve the
/// entry only if that probe yields a valid hit — the entry may already be gone. On <c>false</c>,
/// timeout, or cancellation they execute the plan independently.</para>
///
/// <para><b>An owner that never exits.</b> The flight begins when the statement is planned, and the caller
/// of the statement can lose the cursor before it reads a row. A waiter whose wait ran out therefore takes
/// the flight over (<see cref="IQueryResultCache.TakeOverSingleFlight"/>). Each flight has its own signal,
/// so a late exit of the first owner does not end the flight of the second one.</para>
/// </summary>
public sealed class SingleFlightSlot
{
    /// <summary>
    /// <c>true</c> for the caller that must execute the plan and call
    /// <see cref="IQueryResultCache.ExitSingleFlight"/> when done. <c>false</c> for a caller that found the
    /// flight taken: it calls <see cref="WaitAsync"/> and re-probes the cache if a published signal arrives
    /// before the timeout.
    /// </summary>
    public bool IsOwner { get; }

    /// <summary>The fingerprint that the flight computes.</summary>
    internal string Fingerprint { get; }

    /// <summary>The signal of the flight, which is also its identity.</summary>
    internal TaskCompletionSource<bool> Completion { get; }

    internal SingleFlightSlot(string fingerprint, bool isOwner, TaskCompletionSource<bool> completion)
    {
        Fingerprint = fingerprint;
        IsOwner = isOwner;
        Completion = completion;
    }

    /// <summary>
    /// Blocks until the owner signals completion (published or failed), or until
    /// <paramref name="timeoutMs"/> elapses, or until <paramref name="ct"/> is cancelled.
    ///
    /// <para>Returns <c>true</c> only when the owner reported that it published an entry — the
    /// waiter should then re-probe the cache, which may still miss if a write evicted the entry in
    /// the meantime. Returns <c>false</c> on owner failure, timeout, or <paramref name="ct"/>
    /// cancellation, in which case the waiter executes the plan independently.</para>
    ///
    /// <para>Only for a waiter (<see cref="IsOwner"/> <c>= false</c>). An owner that waits for itself waits
    /// until the timeout.</para>
    /// </summary>
    public async Task<bool> WaitAsync(int timeoutMs, CancellationToken ct)
    {
        if (timeoutMs <= 0)
            return false;

        using CancellationTokenSource linked = CancellationTokenSource.CreateLinkedTokenSource(ct);
        linked.CancelAfter(timeoutMs);
        try
        {
            return await Completion.Task.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }
}
