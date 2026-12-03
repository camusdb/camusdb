/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.Catalogs.Transactional;

namespace CamusDB.Tests.Catalogs;

/// <summary>The line of one node's acquisitions of a DDL lock: who has the turn, and who gets it next.</summary>
[TestFixture]
internal sealed class TestDdlLockQueue
{
    private static readonly TimeSpan Long = TimeSpan.FromSeconds(30);

    [Test]
    public async Task FirstArrival_HasTheTurnAtOnce()
    {
        DdlLockQueue queue = new();
        Assert.That(queue.IsIdle, Is.True);

        DdlLockQueue.Turn turn = await queue.EnterAsync(Long, CancellationToken.None);

        Assert.That(queue.IsIdle, Is.False);

        turn.Dispose();
        turn.Dispose();

        Assert.That(queue.IsIdle, Is.True, "a turn that is disposed twice is passed on once");
    }

    [Test]
    public async Task Waiters_GetTheTurn_InTheOrderTheyArrived()
    {
        DdlLockQueue queue = new();
        DdlLockQueue.Turn current = await queue.EnterAsync(Long, CancellationToken.None);

        List<Task<DdlLockQueue.Turn>> waiters = [];

        for (int i = 0; i < 8; i++)
            waiters.Add(queue.EnterAsync(Long, CancellationToken.None));

        Assert.That(queue.Waiting, Is.EqualTo(8));

        for (int i = 0; i < 8; i++)
        {
            current.Dispose();
            current = await waiters[i].WaitAsync(TimeSpan.FromSeconds(5));

            for (int later = i + 1; later < 8; later++)
                Assert.That(waiters[later].IsCompleted, Is.False, $"waiter {later} waits behind waiter {i}");
        }

        current.Dispose();
        Assert.That(queue.IsIdle, Is.True);
    }

    [Test]
    public async Task Waiter_WhoseTimeEnds_LeavesTheLine()
    {
        DdlLockQueue queue = new();
        DdlLockQueue.Turn current = await queue.EnterAsync(Long, CancellationToken.None);

        Task<DdlLockQueue.Turn> impatient = queue.EnterAsync(TimeSpan.FromMilliseconds(50), CancellationToken.None);
        Task<DdlLockQueue.Turn> patient = queue.EnterAsync(Long, CancellationToken.None);

        Assert.ThrowsAsync<TimeoutException>(async () => await impatient);
        Assert.That(queue.Waiting, Is.EqualTo(1));

        current.Dispose();

        DdlLockQueue.Turn next = await patient.WaitAsync(TimeSpan.FromSeconds(5));
        next.Dispose();

        Assert.That(queue.IsIdle, Is.True);
    }

    [Test]
    public async Task Waiter_ThatIsCancelled_LeavesTheLine()
    {
        DdlLockQueue queue = new();
        DdlLockQueue.Turn current = await queue.EnterAsync(Long, CancellationToken.None);

        using CancellationTokenSource cancelled = new();
        Task<DdlLockQueue.Turn> gaveUp = queue.EnterAsync(Long, cancelled.Token);
        Task<DdlLockQueue.Turn> patient = queue.EnterAsync(Long, CancellationToken.None);

        await cancelled.CancelAsync();
        Assert.CatchAsync<OperationCanceledException>(async () => await gaveUp);

        current.Dispose();

        DdlLockQueue.Turn next = await patient.WaitAsync(TimeSpan.FromSeconds(5));
        next.Dispose();

        Assert.That(queue.IsIdle, Is.True);
    }

    [Test]
    public async Task ManyArrivals_HoldTheTurnOneAtATime()
    {
        DdlLockQueue queue = new();
        int inside = 0;
        int most = 0;
        int served = 0;

        async Task ArriveAsync()
        {
            using DdlLockQueue.Turn turn = await queue.EnterAsync(Long, CancellationToken.None);

            int now = Interlocked.Increment(ref inside);
            most = Math.Max(most, now);
            await Task.Yield();
            Interlocked.Decrement(ref inside);
            Interlocked.Increment(ref served);
        }

        List<Task> arrivals = [];

        for (int i = 0; i < 200; i++)
            arrivals.Add(Task.Run(ArriveAsync));

        await Task.WhenAll(arrivals).WaitAsync(TimeSpan.FromSeconds(30));

        Assert.That(most, Is.EqualTo(1));
        Assert.That(served, Is.EqualTo(200));
        Assert.That(queue.IsIdle, Is.True);
    }
}
