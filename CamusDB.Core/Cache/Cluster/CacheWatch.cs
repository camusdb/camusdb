/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Diagnostics;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Cache.Cluster;

/// <summary>
/// One watch of the result cache, on one keyspace of the publish gate. It evicts the entries of this node when any
/// node commits a write to the keyspace.
///
/// <para><b>Order of a miss.</b> A statement asks for the watch, then takes its snapshot, then takes the fence of the
/// keyspace, then reads. The opening of a watch counts as a commit to the whole keyspace, at a time that is not below
/// any commit from before the registration (<see cref="CacheWatchOpening.OpenedAt"/>). A statement with an older
/// snapshot cannot store its result, because a write that this node applied before the registration can be in neither
/// its rows nor the watch.</para>
///
/// <para><b>Commit time.</b> An event evicts the entries whose snapshot is below its commit time. An entry at or
/// above it holds the write, so a repeated event and the late event of a write of this node evict nothing.</para>
///
/// <para><b>Loss of continuity.</b> A watch ends when its reader is too slow, when the node replaces the state of the
/// partition, when a range moves, and when the node stops. A write can be missing from its events in each case.
/// So the end refuses every running statement and evicts every entry of the keyspace
/// (<see cref="CachePublishGate.EndWatch"/>). No entry is left that needs a watch, and the next miss opens a new
/// one.</para>
///
/// <para><b>No watch.</b> A node that hosts no replica of the partition cannot open one. The statement then stores its
/// result as if the cache were on one node: a write of this node evicts it, and a write of another node is seen
/// after the TTL. The entry says so (<see cref="CachedQueryResult.SeesEveryWrite"/>). The watch is asked for again
/// after a pause that grows, up to <see cref="MaxRetryPauseMs"/>. A miss asks for it, and so does a hit on an entry
/// that has no watch. A watch that opens evicts the entry, and the next miss stores one that sees every write.</para>
///
/// <para><b>Concurrency.</b> <c>sync</c> guards the state. The changes of the gate that belong to a change of state run
/// under it, so the end of an old watch cannot reach the gate after the begin of a new one. The order of the locks is
/// <c>sync</c>, the gate, the cache. The reader applies its events with no <c>sync</c>: an event that arrives after
/// the end evicts more than necessary and nothing else.</para>
/// </summary>
internal abstract class CacheWatch
{
    private enum WatchState
    {
        Closed,

        Opening,

        Open,

        /// <summary>The node refused the watch. It is asked for again after a pause.</summary>
        Refused,

        /// <summary>The subscriber let go of this object. A caller that still has it asks the subscriber again.</summary>
        Retired
    }

    /// <summary>How many events the reader applies under one hold of the lock of the gate.</summary>
    private const int BatchSize = 256;

    private const int MinRetryPauseMs = 100;

    internal const int MaxRetryPauseMs = 10_000;

    private readonly KeyValueWatchScope scope;

    private readonly ICacheWatchSource source;

    private readonly ILogger logger;

    private readonly Lock sync = new();

    private WatchState state;

    private ICacheWatchStream? stream;

    private Task opening = Task.CompletedTask;

    private Task reading = Task.CompletedTask;

    private long lastUsedMs;

    private long retryAtMs;

    private int refusals;

    protected CacheWatch(string keyspace, KeyValueWatchScope scope, QueryResultCache cache, ICacheWatchSource source, ILogger logger)
    {
        Keyspace = keyspace;
        Cache = cache;
        this.scope = scope;
        this.source = source;
        this.logger = logger;
    }

    /// <summary>The keyspace of the publish gate that the watched writes fence.</summary>
    internal string Keyspace { get; }

    protected QueryResultCache Cache { get; }

    /// <summary>The label of this kind of watch in the metrics.</summary>
    protected abstract string Kind { get; }

    /// <summary>Removes every entry that depends on the keyspace. Runs inside the lock of the gate.</summary>
    protected abstract void EvictAll();

    /// <summary>
    /// Removes the entries that <paramref name="writes"/> make stale, and returns their number. Runs inside the lock of
    /// the gate.
    /// </summary>
    protected abstract int Evict(List<WatchedWrite> writes);

    /// <summary>
    /// Tells the publish gate about reported writes and runs <paramref name="evict"/> under its lock. The commit time and
    /// the key decide here which running statements lack a write. It can decide because the statements read the keyspace: a
    /// write that commits after a read of its key has a commit time above the snapshot of the read, also when the clock
    /// of the reader is ahead.
    /// </summary>
    protected virtual void Fence(List<WatchedWrite> writes, HLCTimestamp highestCommit, Action evict) =>
        Cache.PublishGate.ApplyWatchedWrites(Keyspace, writes, highestCommit, evict);

    /// <summary>True when an event of this kind can make an entry stale.</summary>
    protected virtual bool Concerns(KeyValueWatchEventKind kind) => true;

    /// <summary>True while the watch reports the writes of the keyspace.</summary>
    internal bool IsOpen
    {
        get { lock (sync) return state == WatchState.Open; }
    }

    /// <summary>
    /// Asks for the watch. The task ends when the watch is open or was refused; it does not fail. Callers that ask at
    /// the same time share one opening.
    /// </summary>
    /// <returns>False when this object is retired, so the caller must get a new one.</returns>
    internal bool TryEnsureOpen(int openTimeoutMs, out Task pending)
    {
        lock (sync)
        {
            pending = Task.CompletedTask;
            lastUsedMs = Environment.TickCount64;

            switch (state)
            {
                case WatchState.Retired:
                    return false;

                case WatchState.Open:
                case WatchState.Refused when lastUsedMs < retryAtMs:
                    return true;

                case WatchState.Opening:
                    pending = opening;
                    return true;
            }

            state = WatchState.Opening;
            pending = opening = RunDetached(() => OpenAsync(openTimeoutMs));
            return true;
        }
    }

    /// <summary>
    /// Closes the watch and retires this object when no statement asked for it and no entry needed it for
    /// <paramref name="idleMs"/>. The close evicts and refuses like every other end, so an entry that was stored
    /// after <paramref name="inUse"/> was read cannot stay without a watch.
    /// </summary>
    internal bool TryRetire(long nowMs, int idleMs, bool inUse)
    {
        ICacheWatchStream? closing;

        lock (sync)
        {
            if (inUse)
                lastUsedMs = nowMs;

            if (state == WatchState.Opening || nowMs - lastUsedMs < idleMs)
                return false;

            closing = RetireLocked("Idle");
        }

        _ = CloseAsync(closing);
        return true;
    }

    /// <summary>Closes the watch and retires this object. The task ends when the reader stopped.</summary>
    internal Task RetireAsync()
    {
        ICacheWatchStream? closing;

        lock (sync)
            closing = RetireLocked("Stopped");

        return CloseAsync(closing);
    }

    private ICacheWatchStream? RetireLocked(string reason)
    {
        ICacheWatchStream? closing = stream;

        if (closing is not null)
            EndLocked(reason);

        state = WatchState.Retired;
        return closing;
    }

    private async Task CloseAsync(ICacheWatchStream? closing)
    {
        if (closing is null)
            return;

        await closing.DisposeAsync().ConfigureAwait(false);
        await reading.ConfigureAwait(false);
    }

    // The request of a client starts an opening, and the reader outlives that request. It must not keep the ambient
    // state of the request: its trace, its transaction and its schema edition.
    private static Task RunDetached(Func<Task> work)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Task.Run(work);

        using (ExecutionContext.SuppressFlow())
            return Task.Run(work);
    }

    private async Task OpenAsync(int timeoutMs)
    {
        KeyValueResponseType answer = KeyValueResponseType.MustRetry;

        try
        {
            using CancellationTokenSource limit = new(timeoutMs);

            for (int attempt = 0; answer == KeyValueResponseType.MustRetry; attempt++)
            {
                if (attempt > 0)
                    await Task.Delay(Math.Min(5 << Math.Min(attempt, 5), 100), limit.Token).ConfigureAwait(false);

                (answer, ICacheWatchStream? opened, HLCTimestamp openedAt) = await source.OpenAsync(scope, limit.Token).ConfigureAwait(false);

                if (opened is null)
                    continue;

                if (!TryAdopt(opened, openedAt))
                    await opened.DisposeAsync().ConfigureAwait(false);

                return;
            }
        }
        catch (OperationCanceledException)
        {
            // The time ran out. The last answer is the reason.
        }
        catch (Exception ex)
        {
            Log.LogCacheWatchOpenFailed(logger, Keyspace, ex);
        }

        Refuse(answer);
    }

    private bool TryAdopt(ICacheWatchStream opened, HLCTimestamp openedAt)
    {
        lock (sync)
        {
            if (state != WatchState.Opening)
                return false;

            // The later of the two. The clock alone can be behind a write that the watch does not report, and a snapshot
            // from before that write would then give an entry that nothing evicts.
            HLCTimestamp now = source.ReadClock();
            Cache.PublishGate.BeginWatch(Keyspace, openedAt > now ? openedAt : now, EvictAll);
            stream = opened;
            state = WatchState.Open;
            refusals = 0;
            reading = Task.Run(() => ReadAsync(opened));
        }

        ServerDiagnostics.RecordCacheWatchOpened(Kind);
        return true;
    }

    private void Refuse(KeyValueResponseType answer)
    {
        lock (sync)
        {
            if (state != WatchState.Opening)
                return;

            state = WatchState.Refused;
            retryAtMs = Environment.TickCount64 + Math.Min(MinRetryPauseMs << Math.Min(refusals++, 10), MaxRetryPauseMs);
        }

        // These two are the normal answers of a node that does not host the partition or has its limit of watches.
        if (answer is not (KeyValueResponseType.DoesNotExist or KeyValueResponseType.WatchLimitReached))
            Log.LogCacheWatchRefused(logger, Keyspace, answer);

        ServerDiagnostics.RecordCacheWatchRefused(Kind, answer.ToString());
    }

    private async Task ReadAsync(ICacheWatchStream opened)
    {
        string reason;

        try
        {
            reason = await ApplyFramesAsync(opened).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            reason = "ReaderFailed";
            Log.LogCacheWatchReaderFailed(logger, Keyspace, ex);
        }

        lock (sync)
        {
            // The one who closed the watch ended it in the gate already.
            if (ReferenceEquals(stream, opened))
            {
                EndLocked(reason);
                state = WatchState.Closed;
            }
        }

        await opened.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Applies the events until the watch ends, and returns the reason of the end. The events that are ready go to the
    /// gate together. The reader waits for no storage, so it falls behind only when the lock of the gate is busy.
    /// </summary>
    private async Task<string> ApplyFramesAsync(ICacheWatchStream opened)
    {
        List<WatchedWrite> batch = new(BatchSize);

        await using IAsyncEnumerator<KeyValueWatchFrame> frames = opened.ReadFramesAsync().GetAsyncEnumerator();

        while (true)
        {
            ValueTask<bool> next = frames.MoveNextAsync();

            if (batch.Count > 0 && (batch.Count == BatchSize || !next.IsCompleted))
            {
                Apply(batch);
                batch.Clear();
            }

            if (!await next.ConfigureAwait(false))
                return "Closed";

            KeyValueWatchFrame frame = frames.Current;

            // The events of the batch are dropped here. The end evicts every entry that they could evict.
            if (frame.IsTerminal)
                return frame.Type == KeyValueWatchFrameType.Lagged ? frame.LagReason.ToString() : frame.Type.ToString();

            if (frame.Event is { } written && Concerns(written.Kind))
                batch.Add(new(written.Key, written.CommitTimestamp));
        }
    }

    /// <summary>
    /// Tells the gate about the events of <paramref name="batch"/> and evicts. The events are sorted first, because every
    /// commit and every cached read of the node waits while the eviction runs. The delay in the metric is the one of the
    /// oldest event, up to the end of the eviction: a hit could return the row from before that write until then.
    /// </summary>
    private void Apply(List<WatchedWrite> batch)
    {
        HLCTimestamp now = source.ReadClock();
        HLCTimestamp highest = HLCTimestamp.Zero;
        HLCTimestamp oldest = now;

        for (int i = 0; i < batch.Count; i++)
        {
            // A write that reports no commit time counts as a write of this moment.
            if (batch[i].CommitTime.IsNull())
                batch[i] = batch[i] with { CommitTime = now };

            if (batch[i].CommitTime > highest)
                highest = batch[i].CommitTime;

            if (batch[i].CommitTime < oldest)
                oldest = batch[i].CommitTime;
        }

        batch.Sort(WatchedWrite.CompareForEviction);

        int evicted = 0;
        Fence(batch, highest, () => evicted = Evict(batch));

        ServerDiagnostics.RecordCacheWatchEvents(Kind, batch.Count, evicted, source.ReadClock().L - oldest.L);
    }

    private void EndLocked(string reason)
    {
        Cache.PublishGate.EndWatch(Keyspace, source.ReadClock(), EvictAll);
        stream = null;
        ServerDiagnostics.RecordCacheWatchClosed(Kind, reason);
    }
}
