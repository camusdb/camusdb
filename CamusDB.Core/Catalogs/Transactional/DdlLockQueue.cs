
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Transactional;

/// <summary>
/// The line that the acquisitions of one node form for the DDL lock of one database. One of them at a time
/// has the turn and stands for the node among the waiters of the cluster; the rest wait behind it in the
/// order in which they arrived (<see cref="TransactionalDdlLock"/>, "Order of the waiters").
///
/// <para>The Kahuna lock has no waiters of its own: a holder is whoever asks first after it is freed. So the
/// order on one node is kept here, in memory. A node restart empties the line together with the acquisitions
/// that stood in it.</para>
///
/// <para>Thread safe. The turn is held across awaits, so it is passed on by <see cref="Turn.Dispose"/> and
/// never by a thread.</para>
/// </summary>
internal sealed class DdlLockQueue
{
    private readonly object sync = new();

    private readonly LinkedList<TaskCompletionSource> waiters = new();

    private bool taken;

    /// <summary>
    /// True when no acquisition of this node has the turn or waits for it. An acquisition may try the lock at
    /// once only then; otherwise it would pass the ones that stand in line.
    /// </summary>
    internal bool IsIdle
    {
        get
        {
            lock (sync)
                return !taken;
        }
    }

    /// <summary>How many acquisitions wait behind the one that has the turn. For tests and diagnostics.</summary>
    internal int Waiting
    {
        get
        {
            lock (sync)
                return waiters.Count;
        }
    }

    /// <summary>
    /// Takes the turn, or waits for it behind the earlier arrivals for up to <paramref name="timeout"/>.
    /// Throws <see cref="TimeoutException"/> when the turn did not come in time, and
    /// <see cref="OperationCanceledException"/> when the caller gave up. Dispose the result to pass the turn on.
    /// </summary>
    internal async Task<Turn> EnterAsync(TimeSpan timeout, CancellationToken cancellationToken)
    {
        TaskCompletionSource arrived;
        LinkedListNode<TaskCompletionSource> place;

        lock (sync)
        {
            if (!taken)
            {
                taken = true;
                return new Turn(this);
            }

            arrived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            place = waiters.AddLast(arrived);
        }

        try
        {
            await arrived.Task.WaitAsync(timeout < TimeSpan.Zero ? TimeSpan.Zero : timeout, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is TimeoutException or OperationCanceledException)
        {
            bool stillInLine;

            lock (sync)
            {
                stillInLine = place.List is not null;

                if (stillInLine)
                    waiters.Remove(place);
            }

            // The turn was handed to this waiter while its wait ended. It gives up, so the next one gets it.
            if (!stillInLine)
                Leave();

            throw;
        }

        return new Turn(this);
    }

    private void Leave()
    {
        TaskCompletionSource? next = null;

        lock (sync)
        {
            if (waiters.First is { } first)
            {
                waiters.RemoveFirst();
                next = first.Value;
            }
            else
            {
                taken = false;
            }
        }

        next?.SetResult();
    }

    /// <summary>The turn of one acquisition. Disposing it twice is harmless.</summary>
    internal sealed class Turn : IDisposable
    {
        private readonly DdlLockQueue queue;

        private int left;

        internal Turn(DdlLockQueue queue) => this.queue = queue;

        public void Dispose()
        {
            if (Interlocked.Exchange(ref left, 1) == 0)
                queue.Leave();
        }
    }
}
