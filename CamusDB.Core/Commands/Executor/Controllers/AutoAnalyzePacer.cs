/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Paces the row scan of one background <c>ANALYZE</c> and counts what it read.
///
/// <para><b>Load slows a scan and does not stop it.</b> A scan that stops publishes nothing and starts
/// again from the first row, so a node that is always busy would never refresh its statistics. Above
/// <see cref="CamusDBOptions.AutoAnalyzeLoadPauseThreshold"/> the rate goes down in proportion to the
/// load instead: at twice the threshold the scan reads at half its rate.</para>
///
/// <para><b>The rate has a floor</b> (<see cref="RateFor"/>). A scan reads one snapshot from its first
/// row to its last, and the store keeps the history that a snapshot needs for a limited time. A scan
/// that is too slow would lose its snapshot near the end, on each attempt.</para>
///
/// <para>One scan uses one instance, from one async flow.</para>
/// </summary>
internal sealed class AutoAnalyzePacer
{
    /// <summary>Load alone never brings the rate below one part in this many of the full rate.</summary>
    internal const int SlowestShare = 10;

    /// <summary>
    /// The full rate that load scales down when <see cref="CamusDBOptions.AutoAnalyzeMaxRowsPerSecond"/>
    /// sets no cap: there is no configured rate to take a share of.
    /// </summary>
    internal const int UncappedFullRate = 50_000;

    /// <summary>
    /// How far behind its rate a scan may fall and still catch up. Without a limit, a scan that waited
    /// for slow pages would read in one long burst afterwards, possibly when the node is busy.
    /// </summary>
    private const double MaxCreditMs = 1_000;

    /// <summary>The shortest delay worth a timer.</summary>
    private const double MinDelayMs = 5;

    private const double MaxDelayMs = 1_000;

    private readonly Func<int>? foregroundLoad;

    private readonly Action<int, int>? onSlowedBelowHalf;

    private readonly TimeProvider clock;

    private readonly long startedAt;

    private long expectedRows;

    /// <summary>When the rows read so far are due at the rates in force when they were read, in ms from the start.</summary>
    private double dueMs;

    /// <summary>When the scan went below its full rate, in ms from the start; null at the full rate.</summary>
    private double? slowedSinceMs;

    private double slowedMs;

    private bool reportedSlowdown;

    /// <param name="foregroundLoad">The requests in progress on this node. Null reads as no load.</param>
    /// <param name="onSlowedBelowHalf">Called once, with the load and the new rate, when load first brings the
    /// rate below half of the full rate. On a busy node the load often passes the threshold for a moment, and
    /// a report of each of those says nothing; <see cref="SlowedTime"/> has them all.</param>
    /// <param name="clock">The clock to pace by; null for the system clock.</param>
    public AutoAnalyzePacer(Func<int>? foregroundLoad = null, Action<int, int>? onSlowedBelowHalf = null, TimeProvider? clock = null)
    {
        this.foregroundLoad = foregroundLoad;
        this.onSlowedBelowHalf = onSlowedBelowHalf;
        this.clock = clock ?? TimeProvider.System;
        startedAt = this.clock.GetTimestamp();
    }

    /// <summary>Rows the scan read so far.</summary>
    public long RowsRead { get; private set; }

    /// <summary>How often the scan read again after a page that the store could not serve for now.</summary>
    public int ReadRetries { get; private set; }

    /// <summary>The rate in force, in rows per second. Zero or less is no limit.</summary>
    public int RowsPerSecond { get; private set; }

    /// <summary>Time since this instance was made.</summary>
    public TimeSpan Elapsed => TimeSpan.FromMilliseconds(NowMs());

    /// <summary>How much of the scan ran below its full rate because of load.</summary>
    public TimeSpan SlowedTime => TimeSpan.FromMilliseconds(slowedMs + (slowedSinceMs is double since ? NowMs() - since : 0));

    /// <summary>Starts the scan. <paramref name="expectedRows"/> is the estimate that the floor of the rate uses.</summary>
    public void Start(CamusDBOptions options, long expectedRows)
    {
        this.expectedRows = expectedRows;
        Refresh(options);
    }

    /// <summary>Reads the load again and sets the rate for the rows that follow.</summary>
    public void Refresh(CamusDBOptions options)
    {
        int load = foregroundLoad?.Invoke() ?? 0;
        int rate = RateFor(options, load, expectedRows);
        double nowMs = NowMs();

        // Rows read with no limit have no due time, so the pacing starts now.
        if (RowsPerSecond <= 0)
            dueMs = nowMs;

        RowsPerSecond = rate;

        bool slowed = rate != options.AutoAnalyzeMaxRowsPerSecond;
        if (slowed && slowedSinceMs is null)
        {
            slowedSinceMs = nowMs;
        }
        else if (!slowed && slowedSinceMs is double since)
        {
            slowedMs += nowMs - since;
            slowedSinceMs = null;
        }

        int fullRate = options.AutoAnalyzeMaxRowsPerSecond > 0 ? options.AutoAnalyzeMaxRowsPerSecond : UncappedFullRate;
        if (slowed && !reportedSlowdown && rate < fullRate / 2.0)
        {
            reportedSlowdown = true;
            onSlowedBelowHalf?.Invoke(load, rate);
        }
    }

    /// <summary>Counts one row and returns how long the scan must wait before the next one, in ms. Usually 0.</summary>
    public int RowRead()
    {
        RowsRead++;

        if (RowsPerSecond <= 0)
            return 0;

        double nowMs = NowMs();
        dueMs = Math.Max(dueMs + 1000.0 / RowsPerSecond, nowMs - MaxCreditMs);

        double aheadMs = dueMs - nowMs;
        return aheadMs >= MinDelayMs ? (int)Math.Min(aheadMs, MaxDelayMs) : 0;
    }

    /// <summary>Counts one read that follows a page the store could not serve.</summary>
    public void ReadRetried() => ReadRetries++;

    /// <summary>Ends the scan: the publish that follows does not count as slowed time.</summary>
    public void Stop()
    {
        if (slowedSinceMs is not double since)
            return;

        slowedMs += NowMs() - since;
        slowedSinceMs = null;
    }

    /// <summary>
    /// The scan rate for a load, in rows per second. Up to the threshold it is
    /// <see cref="CamusDBOptions.AutoAnalyzeMaxRowsPerSecond"/>, where zero or less is no limit. Above it
    /// the rate is the full rate times threshold / load, but not below the higher of two floors:
    /// <list type="bullet">
    ///   <item>one part in <see cref="SlowestShare"/> of the full rate;</item>
    ///   <item>the rate that reads <paramref name="expectedRows"/> in half of
    ///   <see cref="CamusDBOptions.PitrWindowSeconds"/>. The store keeps history for at least that window,
    ///   so half of it leaves room for an estimate that is too low.</item>
    /// </list>
    /// Load never makes the rate higher than the full rate, so a table that does not fit in the window at
    /// the full rate still does not fit.
    /// </summary>
    internal static int RateFor(CamusDBOptions options, int load, long expectedRows)
    {
        int cap = options.AutoAnalyzeMaxRowsPerSecond;
        int threshold = options.AutoAnalyzeLoadPauseThreshold;

        if (threshold <= 0 || load <= threshold)
            return cap;

        double snapshotFloor = options.PitrWindowSeconds > 0 ? expectedRows / (options.PitrWindowSeconds / 2.0) : 0;
        double full = cap > 0 ? cap : Math.Max(UncappedFullRate, snapshotFloor);
        double floor = Math.Min(full, Math.Max(full / SlowestShare, snapshotFloor));

        return (int)Math.Clamp(Math.Ceiling(Math.Max(full * threshold / load, floor)), 1, int.MaxValue);
    }

    private double NowMs() => clock.GetElapsedTime(startedAt).TotalMilliseconds;
}
