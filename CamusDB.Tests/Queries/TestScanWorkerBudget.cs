/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core.CommandsExecutor.Controllers.Queries;

namespace CamusDB.Tests.Queries;

/// <summary>The slots of <see cref="ScanWorkerBudget"/> are never handed out twice and never lost.</summary>
[TestFixture]
internal sealed class TestScanWorkerBudget
{
    [Test]
    public void SlotsRunOutAndComeBack()
    {
        ScanWorkerBudget budget = new(2);

        Assert.That(budget.TryAcquire(), Is.True);
        Assert.That(budget.TryAcquire(), Is.True);
        Assert.That(budget.TryAcquire(), Is.False);

        budget.Release();
        Assert.That(budget.TryAcquire(), Is.True);
        Assert.That(new ScanWorkerBudget(0).TryAcquire(), Is.False);
    }

    [Test]
    public async Task ThreadsThatTakeSlotsTogether_NeverHoldMoreThanThereAre()
    {
        const int slots = 3;
        ScanWorkerBudget budget = new(slots);
        int held = 0, most = 0, taken = 0;

        await Task.WhenAll(Enumerable.Range(0, 8).Select(_ => Task.Run(() =>
        {
            for (int i = 0; i < 20_000; i++)
            {
                if (!budget.TryAcquire())
                    continue;

                int now = Interlocked.Increment(ref held);
                int seen = Volatile.Read(ref most);
                while (now > seen)
                    seen = Interlocked.CompareExchange(ref most, now, seen) == seen ? now : Volatile.Read(ref most);

                Interlocked.Increment(ref taken);
                Interlocked.Decrement(ref held);
                budget.Release();
            }
        })));

        Assert.That(taken, Is.GreaterThan(0));
        Assert.That(most, Is.InRange(1, slots));
        Assert.That(budget.Free, Is.EqualTo(slots));
    }
}
