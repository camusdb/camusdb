/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Diagnostics;
using CamusDB.Core.Util.Diagnostics;

using Kommander;
using Kommander.Time;

using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The hybrid logical clock (HLC) of this node, with the limit on how far a timestamp from another node can
/// move it. Every merge of such a timestamp in the engine goes through <see cref="TryMerge"/>: the commit
/// timestamp of a commit answer, the commit timestamp in a schema publish, the fork timestamp of a branch, and
/// the causal token of a client. A source test refuses a direct <c>ReceiveEvent</c> call elsewhere.
///
/// <para><b>Why a limit.</b> The HLC never goes back, and Raft messages carry it to every node. Without a
/// limit, one timestamp from a node with a fast wall clock moves this clock for good. Raft peers then refuse
/// the messages of this node, and TTL and the retention of dropped objects, which measure age on this clock,
/// delete rows early. Raft and Kahuna put the same limit
/// (<see cref="RaftConfiguration.MaxClockOffset"/>, <c>kahuna.raft_max_clock_offset_ms</c>) on the timestamps
/// they receive. They do not see the timestamps that travel in the data of the engine.</para>
///
/// <para><b>The rule.</b> A timestamp may lead the wall clock by the limit. The reference is the wall clock,
/// because each accepted timestamp raises the HLC, so a limit relative to the HLC moves step by step. A
/// timestamp at or below the HLC always passes, because its merge moves nothing. A limit of zero accepts every
/// timestamp, and so does a node whose Raft suspended the limit: its own log then holds timestamps past the
/// limit, and healthy nodes send them too.</para>
///
/// <para><b>A refused merge.</b> The clock keeps its value, so a snapshot that this node mints can be below the
/// refused timestamp and miss what was written at it. The caller must not give such a snapshot to a statement
/// that needs the later one. See <c>KvTransactionsManager.RaiseSnapshotFloor</c>.</para>
/// </summary>
public sealed class NodeClock
{
    /// <summary>Spacing of the warning that names a refused timestamp. The counter records every refusal.</summary>
    private const long WarningSpacingMs = 1_000;

    private readonly HybridLogicalClock clock;

    private readonly int nodeId;

    private readonly TimeSpan maxLead;

    private readonly Func<bool> isLimitSuspended;

    private readonly ILogger? logger;

    /// <summary><see cref="ValueStopwatch"/> tick of the last warning. It only spaces a log line.</summary>
    private long lastWarningTick;

    /// <summary>The clock of a running node, with the limit that its Raft uses.</summary>
    public NodeClock(IRaft raft, ILogger? logger)
    {
        ArgumentNullException.ThrowIfNull(raft);

        clock = raft.HybridLogicalClock;
        nodeId = raft.GetLocalNodeId();
        maxLead = raft.Configuration.MaxClockOffset;
        isLimitSuspended = () => raft.GetClockStatus().LimitSuspended;
        this.logger = logger;
    }

    /// <summary>
    /// Test-only: a clock apart from the one of the Kahuna node under test, so a test can put the two at
    /// different times, as they are on two nodes of a cluster.
    /// </summary>
    internal NodeClock(HybridLogicalClock clock, int nodeId, TimeSpan maxLead, Func<bool>? isLimitSuspended = null, ILogger? logger = null)
    {
        this.clock = clock;
        this.nodeId = nodeId;
        this.maxLead = maxLead;
        this.isLimitSuspended = isLimitSuspended ?? (static () => false);
        this.logger = logger;
    }

    /// <summary>Mints a timestamp from a local event. In memory, with no network call.</summary>
    public HLCTimestamp Now() => clock.SendOrLocalEvent(nodeId);

    /// <summary>
    /// True while the clock did not reach <paramref name="timestamp"/>. Only a refused merge leaves a timestamp in
    /// this state: an accepted one moves the clock past it.
    /// </summary>
    public bool IsBehind(HLCTimestamp timestamp) => timestamp.L > clock.CurrentL;

    /// <summary>
    /// Merges <paramref name="received"/> into the clock. <paramref name="merged"/> is the clock event, later
    /// than the timestamp. Returns false, with the clock unchanged, when the timestamp leads the wall clock by
    /// more than the limit; the refusal is counted, and logged at most once per second. A timestamp with no time
    /// merges nothing, and the answer is then a local event. This method does not throw for any timestamp,
    /// because a commit that is already durable calls it.
    /// </summary>
    /// <param name="received">The timestamp of another node.</param>
    /// <param name="source">What carried it: a <see cref="ServerDiagnostics.Tags.ClockSource"/> value.</param>
    /// <param name="merged">The clock event, or zero when the timestamp was refused.</param>
    public bool TryMerge(HLCTimestamp received, string source, out HLCTimestamp merged)
    {
        if (received.L <= 0)
        {
            merged = Now();
            return true;
        }

        if (clock.TryReceiveEvent(nodeId, received, maxLead, out merged))
            return true;

        // The status holds a list of the peers, so it is read only for a timestamp that is past the limit.
        if (isLimitSuspended())
        {
            merged = clock.ReceiveEvent(nodeId, received);
            return true;
        }

        ReportRefusal(received, source);
        return false;
    }

    private void ReportRefusal(HLCTimestamp received, string source)
    {
        ServerDiagnostics.RecordClockRefusal(source);

        if (logger is null)
            return;

        long tick = ValueStopwatch.GetTimestamp();
        long lastTick = Volatile.Read(ref lastWarningTick);

        if ((lastTick == 0 || ValueStopwatch.GetElapsedTime(lastTick, tick).TotalMilliseconds >= WarningSpacingMs)
            && Interlocked.CompareExchange(ref lastWarningTick, tick, lastTick) == lastTick)
            Log.LogClockMergeRefused(logger, source, received, received.L - clock.PhysicalTimeMs, (long)maxLead.TotalMilliseconds);
    }
}
