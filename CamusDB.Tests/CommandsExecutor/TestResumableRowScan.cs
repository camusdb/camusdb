/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.Util.ObjectIds;
using NUnit.Framework;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>What a row scan does when the store cannot serve a page: which errors it retries, from where, and for how long.</summary>
[TestFixture]
public sealed class TestResumableRowScan
{
    /// <summary>A clock whose timers fire at once. It records the time that each wait asked for.</summary>
    private sealed class InstantClock : TimeProvider
    {
        public List<double> WaitsMs { get; } = [];

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            WaitsMs.Add(dueTime.TotalMilliseconds);
            return base.CreateTimer(callback, state, TimeSpan.Zero, period);
        }
    }

    /// <summary>
    /// Rows 1 to <paramref name="rows"/>. Each opening of the scan takes the next entry of
    /// <paramref name="failures"/>: after that many rows it throws. Openings beyond the list read to the end.
    /// </summary>
    private sealed class FlakySource(int rows, string errorCode, params int[] failures)
    {
        public List<int> OpenedAfter { get; } = [];

        public async IAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> Open(ObjectIdValue? afterRowId)
        {
            int after = afterRowId is ObjectIdValue id ? id.c : 0;
            int failAfter = OpenedAfter.Count < failures.Length ? failures[OpenedAfter.Count] : int.MaxValue;
            OpenedAfter.Add(after);

            for (int i = after + 1, read = 0; ; i++, read++)
            {
                await Task.Yield();
                if (read == failAfter)
                    throw new CamusDBException(errorCode, "injected");
                if (i > rows)
                    yield break;
                yield return (new ObjectIdValue(0, 0, i), ReadOnlyMemory<byte>.Empty);
            }
        }
    }

    private static async Task<List<int>> ReadAll(
        FlakySource source, InstantClock clock, List<int>? into = null, Func<CancellationToken, ValueTask>? beforeRetry = null)
    {
        List<int> read = into ?? [];
        await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> _) in ResumableRowScan.ReadAsync(source.Open, beforeRetry, clock))
            read.Add(rowId.c);
        return read;
    }

    [Test]
    public async Task AFailedPageIsReadAgainAfterTheLastRow()
    {
        FlakySource source = new(10, CamusDBErrorCodes.TransactionMustRetry, 4, 0, 3);
        InstantClock clock = new();

        Assert.That(await ReadAll(source, clock), Is.EqualTo(Enumerable.Range(1, 10)), "each row once, in order");
        Assert.That(source.OpenedAfter, Is.EqualTo(new[] { 0, 4, 4, 7 }));
        Assert.That(clock.WaitsMs, Is.EqualTo(new[] { 250, 500, 250 }), "a returned row starts the waits again");
    }

    [Test]
    public async Task AFailureBeforeTheFirstRowStartsAtTheFirstRow()
    {
        FlakySource source = new(3, CamusDBErrorCodes.TransactionMustRetry, 0);

        Assert.That(await ReadAll(source, new InstantClock()), Is.EqualTo(new[] { 1, 2, 3 }));
        Assert.That(source.OpenedAfter, Is.EqualTo(new[] { 0, 0 }));
    }

    [Test]
    public void AScanThatMakesNoProgressGivesUpWithTheErrorOfTheStore()
    {
        FlakySource source = new(10, CamusDBErrorCodes.TransactionMustRetry, [4, .. Enumerable.Repeat(0, 100)]);
        InstantClock clock = new();
        List<int> read = [];

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await ReadAll(source, clock, read))!;

        Assert.That(ex.Code, Is.EqualTo(CamusDBErrorCodes.TransactionMustRetry));
        Assert.That(read, Is.EqualTo(new[] { 1, 2, 3, 4 }));
        Assert.That(clock.WaitsMs, Is.EqualTo(new[] { 250, 500, 1_000, 2_000, 4_000, 5_000, 5_000, 5_000 }));
    }

    [TestCase(CamusDBErrorCodes.SnapshotTooOld)]
    [TestCase(CamusDBErrorCodes.StorageCorrupted)]
    public void AnErrorThatARetryCannotCureIsNotRetried(string code)
    {
        FlakySource source = new(10, code, 4);
        InstantClock clock = new();

        CamusDBException ex = Assert.ThrowsAsync<CamusDBException>(async () => await ReadAll(source, clock))!;

        Assert.That(ex.Code, Is.EqualTo(code));
        Assert.That(source.OpenedAfter, Has.Count.EqualTo(1));
        Assert.That(clock.WaitsMs, Is.Empty);
    }

    [Test]
    public void TheCallerCanEndTheScanBeforeARetry()
    {
        FlakySource source = new(10, CamusDBErrorCodes.TransactionMustRetry, 4);

        Assert.ThrowsAsync<AutoAnalyzeStoppedException>(async () => await ReadAll(
            source, new InstantClock(), beforeRetry: _ => throw new AutoAnalyzeStoppedException("leadership_lost", "injected")));

        Assert.That(source.OpenedAfter, Has.Count.EqualTo(1), "a scan that is not wanted must not be opened again");
    }
}
