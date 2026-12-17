/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;

using CamusDB.Core;
using CamusDB.Core.CommandsExecutor.Controllers;
using NUnit.Framework;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>The scan rate of a background <c>ANALYZE</c>: what load does to it, and how the rows are paced.</summary>
[TestFixture]
public sealed class TestAutoAnalyzePacer
{
    private static readonly CamusDBOptions Options = CamusDBOptions.Default with
    {
        AutoAnalyzeMaxRowsPerSecond = 50_000,
        AutoAnalyzeLoadPauseThreshold = 32,
        PitrWindowSeconds = 3600,
    };

    private sealed class ManualClock : TimeProvider
    {
        private long ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => ticks;

        public void AdvanceMs(double milliseconds) => ticks += (long)(milliseconds * TimeSpan.TicksPerMillisecond);
    }

    /// <summary>Reads rows and waits each delay out on the clock. Returns the time that took.</summary>
    private static TimeSpan Read(AutoAnalyzePacer pacer, ManualClock clock, int rows)
    {
        TimeSpan start = pacer.Elapsed;
        for (int i = 0; i < rows; i++)
            clock.AdvanceMs(pacer.RowRead());
        return pacer.Elapsed - start;
    }

    [TestCase(0, 50_000)]
    [TestCase(32, 50_000)]
    [TestCase(64, 25_000)]
    [TestCase(128, 12_500)]
    [TestCase(320, 5_000)]
    [TestCase(10_000, 5_000)]
    public void RateGoesDownInProportionToTheLoadUntilATenth(int load, int expected) =>
        Assert.That(AutoAnalyzePacer.RateFor(Options, load, expectedRows: 1_000_000), Is.EqualTo(expected));

    [Test]
    public void ALargeTableKeepsARateThatFitsInHalfOfTheHistoryWindow()
    {
        // 36 million rows in 1,800 s.
        Assert.That(AutoAnalyzePacer.RateFor(Options, 10_000, expectedRows: 36_000_000), Is.EqualTo(20_000));

        // A table that does not fit at the full rate is read at the full rate, never faster.
        Assert.That(AutoAnalyzePacer.RateFor(Options, 10_000, expectedRows: 1_000_000_000), Is.EqualTo(50_000));

        // A shorter window needs a higher rate for the same table.
        Assert.That(
            AutoAnalyzePacer.RateFor(Options with { PitrWindowSeconds = 600 }, 10_000, expectedRows: 3_000_000),
            Is.EqualTo(10_000));
    }

    [Test]
    public void AThresholdOfZeroTurnsTheSlowdownOff() =>
        Assert.That(
            AutoAnalyzePacer.RateFor(Options with { AutoAnalyzeLoadPauseThreshold = 0 }, 10_000, expectedRows: 1_000),
            Is.EqualTo(50_000));

    [Test]
    public void WithoutACapLoadStillSlowsTheScan()
    {
        CamusDBOptions uncapped = Options with { AutoAnalyzeMaxRowsPerSecond = 0 };

        Assert.That(AutoAnalyzePacer.RateFor(uncapped, 32, expectedRows: 1_000), Is.EqualTo(0), "no load, no limit");
        Assert.That(AutoAnalyzePacer.RateFor(uncapped, 64, expectedRows: 1_000), Is.EqualTo(25_000));
        Assert.That(
            AutoAnalyzePacer.RateFor(uncapped, 10_000, expectedRows: 180_000_000), Is.EqualTo(100_000),
            "the history window needs more than the assumed full rate, and no cap forbids it");
    }

    [Test]
    public void ASmallCapNeverRoundsDownToNoLimit() =>
        Assert.That(
            AutoAnalyzePacer.RateFor(Options with { AutoAnalyzeMaxRowsPerSecond = 3 }, 10_000, expectedRows: 1),
            Is.EqualTo(1));

    [Test]
    public void RowsArePacedAtTheRateInForceWhenTheyAreRead()
    {
        ManualClock clock = new();
        int load = 0;
        List<(int Load, int Rate)> slowdowns = [];
        AutoAnalyzePacer pacer = new(() => load, (atLoad, rate) => slowdowns.Add((atLoad, rate)), clock);

        pacer.Start(Options, expectedRows: 100_000);
        Assert.That(Read(pacer, clock, 10_000).TotalMilliseconds, Is.EqualTo(200).Within(10));
        Assert.That(pacer.SlowedTime, Is.EqualTo(TimeSpan.Zero));

        load = 64;
        pacer.Refresh(Options);
        Assert.That(Read(pacer, clock, 10_000).TotalMilliseconds, Is.EqualTo(400).Within(10));

        load = 320;
        pacer.Refresh(Options);
        Assert.That(Read(pacer, clock, 10_000).TotalMilliseconds, Is.EqualTo(2_000).Within(10));

        // The load falls: the scan is back at its full rate, and the slowed time stops.
        load = 0;
        pacer.Refresh(Options);
        Assert.That(Read(pacer, clock, 10_000).TotalMilliseconds, Is.EqualTo(200).Within(10));

        Assert.That(pacer.SlowedTime.TotalMilliseconds, Is.EqualTo(2_400).Within(20));
        Assert.That(pacer.RowsRead, Is.EqualTo(40_000));
        Assert.That(slowdowns, Is.EqualTo(new[] { (320, 5_000) }), "reported when the rate falls below half, not at half");
    }

    [Test]
    public void OnlyTheFirstRateBelowHalfIsReported()
    {
        int load = 0;
        List<int> reported = [];
        AutoAnalyzePacer pacer = new(() => load, (atLoad, _) => reported.Add(atLoad), new ManualClock());
        pacer.Start(Options, expectedRows: 1_000);

        foreach (int next in (int[])[33, 40, 0, 63, 65, 0, 200])
        {
            load = next;
            pacer.Refresh(Options);
        }

        Assert.That(reported, Is.EqualTo(new[] { 65 }));
    }

    [Test]
    public void AScanThatFellBehindCatchesUpForOneSecondAtMost()
    {
        ManualClock clock = new();
        AutoAnalyzePacer pacer = new(clock: clock);
        pacer.Start(Options, expectedRows: 1_000_000);

        // A page that took a minute to arrive.
        clock.AdvanceMs(60_000);

        // One second of rows comes without a delay, and the rows after it are paced again.
        Assert.That(Read(pacer, clock, 50_000).TotalMilliseconds, Is.LessThan(20));
        Assert.That(Read(pacer, clock, 50_000).TotalMilliseconds, Is.EqualTo(1_000).Within(20));
    }

    [Test]
    public void PacingStartsWhenLoadLimitsAScanThatHadNoLimit()
    {
        ManualClock clock = new();
        int load = 0;
        CamusDBOptions uncapped = Options with { AutoAnalyzeMaxRowsPerSecond = 0 };
        AutoAnalyzePacer pacer = new(() => load, clock: clock);

        pacer.Start(uncapped, expectedRows: 1_000);
        clock.AdvanceMs(10_000);
        Assert.That(Read(pacer, clock, 100_000), Is.EqualTo(TimeSpan.Zero));

        load = 64;
        pacer.Refresh(uncapped);
        Assert.That(Read(pacer, clock, 25_000).TotalMilliseconds, Is.EqualTo(1_000).Within(10));
    }

    [Test]
    public void TheTimeAfterTheScanIsNotSlowedTime()
    {
        ManualClock clock = new();
        AutoAnalyzePacer pacer = new(() => 64, clock: clock);
        pacer.Start(Options, expectedRows: 1_000);

        clock.AdvanceMs(300);
        pacer.Stop();
        clock.AdvanceMs(5_000);

        Assert.That(pacer.SlowedTime.TotalMilliseconds, Is.EqualTo(300).Within(1));
        Assert.That(pacer.Elapsed.TotalMilliseconds, Is.EqualTo(5_300).Within(1));
    }
}
