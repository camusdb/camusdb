
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Cache;

/// <summary>
/// The place of one caller in the run of a statement that several callers want at the same time. One caller is the
/// <em>owner</em> and runs the statement. The others are <em>waiters</em> until the owner stores an entry or ends with
/// none.
///
/// <para>Instances come from <see cref="IQueryResultCache.EnterSingleFlight"/> and
/// <see cref="IQueryResultCache.TakeOverSingleFlight"/>. The slot of the owner and the slots of its waiters share one
/// completion signal, which wakes all waiters at once.</para>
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
/// <c>true</c> when an entry was stored and <c>false</c> on any failure (cancellation, a refusal of the publish
/// gate, a limit). A second call does nothing.</para>
///
/// <para><b>Waiter contract:</b> callers with <see cref="IsOwner"/> <c>= false</c> call
/// <see cref="WaitAsync"/>. After a flight that ended (<see cref="HasEnded"/>) they probe the cache again, because an
/// entry can be gone already, and enter the next flight when the probe finds nothing. One of them is then the next
/// owner. After a wait that ran out they call <see cref="IQueryResultCache.TakeOverSingleFlight"/>. The time of all
/// waits has a limit, and a caller that reaches it runs the statement with no flight.</para>
///
/// <para><b>An owner that never exits.</b> The flight begins when the statement is planned, and the caller
/// of the statement can lose the cursor before it reads a row. A waiter whose wait ran out therefore takes
/// the flight over. Each flight has its own signal, so a late end of the first owner with no entry does not end the
/// flight of the second one.</para>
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

    /// <summary>True when the flight ended, with an entry or with none. A wait that ran out leaves it false.</summary>
    internal bool HasEnded => Completion.Task.IsCompleted;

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
    /// cancellation; <see cref="HasEnded"/> tells the first case from the other two.</para>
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
