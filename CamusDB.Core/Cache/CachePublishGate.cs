
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// Enforces the commit-safe publish ordering contract between write transactions and
/// cache entries so a same-node committed write can never be followed by a stale cache hit.
///
/// <para><b>Keyspace granularity — table-bucket, not row-key.</b>
/// Every keyspace string passed to this gate must be a coarse table-bucket identifier
/// such as <c>"{dbId}:{tableId}|r"</c> or <c>"{dbId}:{tableId}|i:{indexId}"</c>.
/// The gate's two dictionaries (<c>_writes</c> and <c>_inFlight</c>) grow
/// monotonically and are never reclaimed. Their size is bounded only when the set of
/// distinct keyspace strings is bounded — which holds at table-bucket granularity (one
/// entry per open table/index) but <em>not</em> at row-key or index-entry granularity
/// (one entry per row = unbounded leak). Never pass a per-row or per-entry key to this gate.</para>
///
/// <para><b>Required read-path call ordering.</b> A cached statement takes the fence of each table before
/// it reads the first row of that table, and publishes after its last read:</para>
/// <list type="number">
///   <item><description>
///     <see cref="Observe"/> — reads the generation of the row keyspace of the table together with its
///     highest commit time, and then the in-flight marks. A write that marks itself between the two reads
///     gives a mark, so the statement does not publish. A write that marks itself and commits between
///     them leaves no mark, but it raised the generation, and step 3 refuses the token.
///     <see cref="QueryDependencyCollector.TouchTable(CamusDB.Core.Storage.Kv.KvTableStore)"/> makes the
///     call and keeps the answer.
///   </description></item>
///   <item><description>
///     Read the table from live storage.
///   </description></item>
///   <item><description>
///     <see cref="TryPublishUnderGeneration"/> — atomically re-checks the generation and the
///     highest commit time of every table, and stores the entry. This is the only correct publish API.
///   </description></item>
/// </list>
///
/// <para><b>Write protocol</b> (must be followed by every write path):</para>
/// <list type="number">
///   <item><description>
///     <see cref="MarkWriteInFlight"/> — call with the transaction's modified keyspaces
///     <em>before</em> <c>LocateAndCommitTransaction</c>. Concurrent probes seeing this mark
///     will bypass rather than race to publish.
///   </description></item>
///   <item><description>
///     On successful commit: <see cref="CommitWrite"/> — bumps generation, records the commit
///     time, calls the invalidation callback, and clears in-flight marks, all inside
///     <c>_writeLock</c>.
///   </description></item>
///   <item><description>
///     On an <b>unknown</b> outcome — an unresolved finalize retry, a lost/errored response, a
///     cancellation or exception after a commit request was issued — <see cref="FenceAndInvalidate"/>:
///     the write may already be visible, so it must be fenced exactly like a commit.
///   </description></item>
///   <item><description>
///     Only on a <b>definite</b> non-commit (coordinator abort, confirmed rollback, or a failure
///     before any commit request): <see cref="AbortWrite"/> — clears in-flight marks without
///     bumping generations. False invalidations are acceptable; a stale hit is not.
///   </description></item>
/// </list>
///
/// <para><b>Writes of other nodes.</b> The write protocol runs on the node that commits. On every other node
/// a watch on the table reports the write (<see cref="Cluster.CacheWatch"/>), and only the commit time decides:</para>
/// <list type="bullet">
///   <item><description>
///     <see cref="BeginWatch"/> when the watch is registered. It counts as a commit at that moment, because the
///     watch reports no earlier one. A result read at or after that moment holds the earlier ones.
///   </description></item>
///   <item><description>
///     <see cref="ApplyWatchedWrites"/> for the writes that the watch reports. An entry read at or above the
///     commit time holds the write and stays, so the late report of a write of this node evicts nothing new.
///   </description></item>
///   <item><description>
///     <see cref="EndWatch"/> when the watch ends for any reason. It can have missed a write, so it counts as a
///     write with no known commit time.
///   </description></item>
/// </list>
///
/// <para><b>Why <c>CanPublish</c> alone is insufficient</b>: <c>CanPublish → insert</c>
/// is a check-then-act sequence. Between the check returning <c>true</c> and the insert,
/// <see cref="CommitWrite"/> can bump the generation and run the invalidation callback —
/// which finds no entry yet — after which the now-stale entry is inserted and survives
/// to TTL. <see cref="TryPublishUnderGeneration"/> eliminates this window by holding the
/// write lock across both operations.</para>
///
/// <para><b>Thread safety:</b> all public methods are safe to call concurrently from
/// multiple query and write threads/tasks. <see cref="Observe"/>, <see cref="SnapshotGenerations"/> and
/// <see cref="HasInFlightWrite"/> are lock-free advisory reads; their accuracy outside
/// the critical section is intentional and correct by monotonicity of generation counters.</para>
///
/// <para><b>False invalidation contract:</b> the gate may cause a query to re-execute when
/// no write actually changed its result (e.g. a write to a different row in the same
/// keyspace). This is acceptable. What is never acceptable is serving a result whose read
/// set overlaps a keyspace that received a committed write after the scan began.</para>
/// </summary>
public sealed class CachePublishGate
{
    /// <summary>
    /// What the gate knows about the writes of one keyspace: how many were fenced, the highest commit time
    /// among them, and whether a watch reports the writes of the other nodes. One value, so that a reader
    /// with no lock never pairs the generation of one write with the commit time of another.
    /// </summary>
    private readonly record struct KeyspaceWrites(long Generation, HLCTimestamp HighestCommit, bool Watched)
    {
        /// <summary>The state after one more fenced write.</summary>
        public KeyspaceWrites After(HLCTimestamp commitTimestamp) => UpTo(commitTimestamp) with { Generation = Generation + 1 };

        /// <summary>
        /// The state after a write whose commit time alone decides who saw it. Commits reach the gate in any
        /// order, so the time keeps the highest.
        /// </summary>
        public KeyspaceWrites UpTo(HLCTimestamp commitTimestamp) =>
            commitTimestamp > HighestCommit ? this with { HighestCommit = commitTimestamp } : this;

        /// <summary>
        /// True when a result read at <paramref name="readTimestamp"/> with <paramref name="generation"/>
        /// observed before the read holds every fenced write of the keyspace. A read of the latest values has
        /// no time to compare with a write that a watch reports, so its result is never complete there.
        /// </summary>
        public bool AreAllVisibleTo(long generation, HLCTimestamp readTimestamp) =>
            Generation == generation && (readTimestamp.IsNull() ? !Watched : HighestCommit <= readTimestamp);
    }

    // The fenced writes per keyspace. The generation and the time only grow. Changed inside _writeLock;
    // read lock-free by Observe and SnapshotGenerations (safe by monotonicity).
    private readonly ConcurrentDictionary<string, KeyspaceWrites> _writes = new(StringComparer.Ordinal);

    // Count of active in-flight write marks per keyspace.
    // Lock-free reads by Observe and HasInFlightWrite (advisory only).
    private readonly ConcurrentDictionary<string, int> _inFlight = new(StringComparer.Ordinal);

    // Guards the critical section: generation bump + invalidation + entry insert.
    // CommitWrite and TryPublishUnderGeneration both acquire this lock so they are
    // mutually exclusive — closing the TOCTOU race between check and store.
    private readonly Lock _writeLock = new();

    /// <summary>
    /// What a statement learns about one keyspace when it takes the fence, before it reads the keyspace.
    /// </summary>
    /// <param name="Generation">The generation that must still hold when the statement publishes.</param>
    /// <param name="WriteInProgress">A write to the keyspace was between its mark and its outcome.</param>
    /// <param name="CommittedAfterRead">
    /// A write that is fenced already committed above the snapshot of the statement, so its rows are not in
    /// the result. The generation is current and cannot show it.
    /// </param>
    internal readonly record struct Observation(long Generation, bool WriteInProgress, bool CommittedAfterRead);

    /// <summary>
    /// Takes the fence of one keyspace for a statement that is about to read it at
    /// <paramref name="readTimestamp"/> (Zero when it reads the latest committed values).
    ///
    /// <para>The writes are read before the marks. A write raises its mark, commits, raises the generation and
    /// only then clears its mark. A write that completes between the two reads shows no mark here, but the
    /// generation in the answer is the older one, so the publish is refused.</para>
    ///
    /// <para>The three answers are advisory for the statement, which can stop its work for the cache early.
    /// <see cref="TryPublishUnderGeneration"/> checks the generation and the commit time again under the
    /// lock. A mark is not checked there, so a statement that saw one must not publish.</para>
    /// </summary>
    internal Observation Observe(string keyspace, HLCTimestamp readTimestamp)
    {
        KeyspaceWrites writes = _writes.GetValueOrDefault(keyspace);
        bool writeInProgress = _inFlight.TryGetValue(keyspace, out int count) && count > 0;

        return new Observation(
            writes.Generation, writeInProgress, !writes.AreAllVisibleTo(writes.Generation, readTimestamp));
    }

    /// <summary>
    /// Captures the current generation counter for every keyspace in <paramref name="keyspaces"/>, for a
    /// caller that names all its keyspaces before it reads one. A statement uses <see cref="Observe"/> for
    /// each table that it reaches; the tests of the gate use this form. Keyspaces that have never had a committed write are recorded at generation 0, so any
    /// future commit (which sets generation ≥ 1) will be detected.
    ///
    /// <para>This read is lock-free. It is safe by monotonicity: generation counters only increase,
    /// so a snapshot taken before a write always records a value ≤ the post-write generation.
    /// <see cref="TryPublishUnderGeneration"/> re-checks inside the lock to close the race.</para>
    ///
    /// <para><b>Must be called before <see cref="HasInFlightWrite"/>.</b> See the class-level
    /// "Required read-path call ordering" section for the full ordering rationale.</para>
    ///
    /// <para><b>Keyspace granularity:</b> pass table-bucket strings only
    /// (e.g. <c>"{dbId}:{tableId}|r"</c>). Per-row or per-entry keys will cause unbounded
    /// dictionary growth. See the class-level "Keyspace granularity" note.</para>
    ///
    /// <para>Pass the returned token to <see cref="TryPublishUnderGeneration"/> when the query
    /// finishes. Do not use <see cref="CanPublish"/> as a publish gate — it is advisory only.</para>
    /// </summary>
    /// <param name="readTimestamp">
    /// The snapshot every read of the query uses, or Zero when the query reads the latest committed
    /// values. The snapshot is chosen before this call, so a write can commit above it and be fenced
    /// before the generations are read; the token then carries the new generation for rows from before
    /// the write. The snapshot in the token is what finds that case. With Zero every read runs after
    /// this call and shows each write that was fenced before it, so the generation alone decides.
    /// </param>
    public CacheGenerationToken SnapshotGenerations(IReadOnlyCollection<string> keyspaces, HLCTimestamp readTimestamp = default)
    {
        Dictionary<string, long> snapshot = new Dictionary<string, long>(keyspaces.Count, StringComparer.Ordinal);
        foreach (string ks in keyspaces)
            snapshot[ks] = _writes.GetValueOrDefault(ks).Generation;
        return new CacheGenerationToken(snapshot, readTimestamp);
    }

    /// <summary>
    /// Advisory check: returns <c>true</c> if any keyspace in <paramref name="keyspaces"/>
    /// currently has at least one in-flight write mark (a transaction called
    /// <see cref="MarkWriteInFlight"/> but has not yet called <see cref="CommitWrite"/> or
    /// <see cref="AbortWrite"/>). Callers should treat this as
    /// <see cref="QueryCacheBypassReason.InFlightWrite"/> and bypass the cache entirely.
    ///
    /// <para><b>Must be called after <see cref="SnapshotGenerations"/>.</b> If called before,
    /// a write that marks itself in-flight after the check (but before the snapshot) would be
    /// invisible to both checks, letting a query snapshot a generation that the write is about
    /// to supersede. Calling snapshot first means the worst case is a false bypass (the write
    /// commits between the two calls), which is acceptable.</para>
    ///
    /// <para>This check is lock-free and advisory. A write that completes entirely between
    /// <see cref="SnapshotGenerations"/> and this call is handled by the generation fence in
    /// <see cref="TryPublishUnderGeneration"/>.</para>
    /// </summary>
    public bool HasInFlightWrite(IReadOnlyCollection<string> keyspaces)
    {
        foreach (string ks in keyspaces)
        {
            if (_inFlight.TryGetValue(ks, out int count) && count > 0)
                return true;
        }
        return false;
    }

    /// <summary>
    /// Marks <paramref name="keyspaces"/> as having an in-flight write.
    /// Must be called <em>before</em> <c>LocateAndCommitTransaction</c> so concurrent probes
    /// see the mark and bypass rather than racing to publish against an uncommitted write.
    ///
    /// <para>Every call must be paired with exactly one call to either
    /// <see cref="CommitWrite"/> or <see cref="AbortWrite"/> for the same keyspaces.</para>
    /// </summary>
    public void MarkWriteInFlight(IReadOnlyCollection<string> keyspaces)
    {
        foreach (string ks in keyspaces)
            _inFlight.AddOrUpdate(ks, 1, (_, c) => c + 1);
    }

    /// <summary>
    /// Fences <paramref name="keyspaces"/> against every pre-existing cached result and clears their
    /// in-flight marks. Inside <c>_writeLock</c>, bumps the generation counter for each keyspace and
    /// raises its highest commit time to <paramref name="commitTimestamp"/>, invokes
    /// <paramref name="invalidate"/> (so the cache can evict stale entries while no concurrent publish
    /// can insert a new one), then clears the in-flight marks.
    ///
    /// <para>Call this whenever the write <b>may</b> have become visible — that is, both for a
    /// confirmed commit and for an <b>unknown</b> finalize outcome (an unresolved retry, a lost
    /// response, a transport error, or an exception raised after a commit request was issued). Only
    /// a <em>definite</em> non-commit may use <see cref="AbortWrite"/> instead. Fencing a write that
    /// turns out never to have committed costs a false eviction, which the cache contract permits;
    /// skipping the fence for a write that did commit serves stale rows, which it does not.</para>
    ///
    /// <para>Fencing the same keyspaces twice (e.g. once when a finalize is left unresolved and again
    /// when the same handle later resolves) is harmless: generations only move forward and evicting
    /// already-evicted entries is a no-op.</para>
    ///
    /// <para>The <paramref name="invalidate"/> callback is called <em>inside the lock</em>
    /// so eviction and generation bump are atomic with respect to
    /// <see cref="TryPublishUnderGeneration"/>. Any concurrent publish attempt that passed the
    /// advisory <see cref="HasInFlightWrite"/> check but has not yet entered
    /// <see cref="TryPublishUnderGeneration"/> will re-check the generation inside the lock
    /// and be rejected.</para>
    ///
    /// <para><b>Lock order.</b> The <paramref name="invalidate"/> callback takes the lock of
    /// <see cref="QueryResultCache"/>, and so does the store action of <see cref="TryPublishUnderGeneration"/>. The
    /// order is always the lock of the gate first and the lock of the cache second. Code that holds the lock of the
    /// cache must not call a method of the gate that takes its lock. A watch calls the gate under its own lock
    /// (<see cref="Cluster.CacheWatch"/>), so a callback must not call a watch.</para>
    ///
    /// <para>Every commit and every publish of the node waits for the callback. Do the work that needs no lock
    /// before this call.</para>
    /// </summary>
    /// <param name="commitTimestamp">
    /// The commit time of the write: a result read at an older snapshot does not hold the write and is
    /// refused. For an unknown outcome pass a new reading of the local clock, which is above every
    /// snapshot this node chose before the call.
    /// </param>
    public void FenceAndInvalidate(
        IReadOnlyCollection<string> keyspaces,
        HLCTimestamp commitTimestamp,
        Action<IReadOnlyCollection<string>>? invalidate = null)
    {
        lock (_writeLock)
        {
            foreach (string ks in keyspaces)
                _writes[ks] = _writes.GetValueOrDefault(ks).After(commitTimestamp);

            invalidate?.Invoke(keyspaces);

            foreach (string ks in keyspaces)
                _inFlight.AddOrUpdate(ks, 0, (_, c) => Math.Max(0, c - 1));
        }
    }

    /// <summary>
    /// Confirmed-commit spelling of <see cref="FenceAndInvalidate"/>, kept because a successful
    /// commit is the common case and reads better at the call site. Identical behavior.
    /// </summary>
    public void CommitWrite(
        IReadOnlyCollection<string> keyspaces,
        HLCTimestamp commitTimestamp,
        Action<IReadOnlyCollection<string>>? invalidate = null)
        => FenceAndInvalidate(keyspaces, commitTimestamp, invalidate);

    /// <summary>
    /// Called after a <b>definite</b> non-commit: a coordinator abort, a confirmed rollback, or a
    /// failure raised before any commit request reached the coordinator. Clears the in-flight marks
    /// without bumping generation counters. Such a transaction's writes were never visible, so no
    /// existing entries need evicting. False invalidations (unnecessary re-executions of concurrent
    /// misses) are acceptable.
    ///
    /// <para><b>Never use this for an unknown outcome.</b> An unresolved retry, a lost or errored
    /// response, or an exception after a commit request was issued may all follow a write that
    /// actually landed; those must go through <see cref="FenceAndInvalidate"/>.</para>
    ///
    /// <para>Does not acquire <c>_writeLock</c> — no cache entry needs to be evicted and
    /// no generation needs updating, so no mutual exclusion with
    /// <see cref="TryPublishUnderGeneration"/> is required.</para>
    /// </summary>
    public void AbortWrite(IReadOnlyCollection<string> keyspaces)
    {
        foreach (string ks in keyspaces)
            _inFlight.AddOrUpdate(ks, 0, (_, c) => Math.Max(0, c - 1));
    }

    /// <summary>
    /// A watch on the keyspace is registered, and reports every write that this node applies from now on.
    /// <paramref name="since"/> is a reading of the local clock from after the registration: the node applied
    /// each write that the watch did not report before it, and moved its clock past the commit time. A result
    /// read at <paramref name="since"/> or later therefore holds those writes, and an older one is refused.
    /// </summary>
    /// <param name="evict">Removes the entries that depend on the keyspace. All of them are older than the watch.</param>
    internal void BeginWatch(string keyspace, HLCTimestamp since, Action evict)
    {
        lock (_writeLock)
        {
            _writes[keyspace] = _writes.GetValueOrDefault(keyspace).UpTo(since) with { Watched = true };
            evict();
        }
    }

    /// <summary>
    /// Applies writes that a watch reported. It raises the highest commit time and leaves the generation, so a
    /// statement that reads at or above <paramref name="highestCommit"/> can still store its result. It leaves
    /// the in-flight marks too: those belong to the commits of this node.
    /// </summary>
    /// <param name="evict">Removes each dependent entry that is older than the write it depends on.</param>
    internal void ApplyWatchedWrites(string keyspace, HLCTimestamp highestCommit, Action evict)
    {
        lock (_writeLock)
        {
            _writes[keyspace] = _writes.GetValueOrDefault(keyspace).UpTo(highestCommit);
            evict();
        }
    }

    /// <summary>
    /// The watch on the keyspace ended, so a write of another node can go unreported from now on or went
    /// unreported already. Refuses every statement that took its fence before this call, and every statement
    /// that reads below <paramref name="fenceTimestamp"/>.
    /// </summary>
    /// <param name="fenceTimestamp">A new reading of the local clock.</param>
    /// <param name="evict">Removes the entries that depend on the keyspace.</param>
    internal void EndWatch(string keyspace, HLCTimestamp fenceTimestamp, Action evict)
    {
        lock (_writeLock)
        {
            _writes[keyspace] = _writes.GetValueOrDefault(keyspace).After(fenceTimestamp) with { Watched = false };
            evict();
        }
    }

    /// <summary>
    /// True when a watch reports the writes of other nodes to every keyspace of <paramref name="token"/>. Call it
    /// from the store action of <see cref="TryPublishUnderGeneration"/>: the lock of the gate is held there, so no
    /// watch can end between the answer and the insert. An entry that is stored without a watch is removed when
    /// one begins.
    /// </summary>
    internal bool AreAllWatched(CacheGenerationToken token)
    {
        foreach (string keyspace in token.Generations.Keys)
        {
            if (!_writes.GetValueOrDefault(keyspace).Watched)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Atomically re-checks the generation token and, if still valid, invokes
    /// <paramref name="storeAction"/> to insert the entry into the cache dictionary.
    ///
    /// <para>The token is valid when, for each of its keyspaces, no write was fenced since the token was
    /// taken and no fenced write has a commit time above the snapshot of the query. The second half
    /// refuses rows that were read at a snapshot from before a write whose fence ran before the token
    /// was taken. It relies on the store: a read at a snapshot shows every commit at or below it, and a
    /// write that follows the read commits above it.</para>
    ///
    /// <para>Both the re-check and the store happen inside <c>_writeLock</c>, which
    /// <see cref="CommitWrite"/> also holds when bumping generations. This mutual exclusion
    /// closes the TOCTOU race: no write can bump a generation and invalidate entries between
    /// the check and the insert.</para>
    ///
    /// <para>Returns <c>true</c> if the entry was stored; <c>false</c> if a write that the query did not
    /// see was fenced in one of the keyspaces.</para>
    ///
    /// <para><b>This is the only correct way to publish a cache entry.</b> Using
    /// <see cref="CanPublish"/> followed by a separate insert is a TOCTOU race and
    /// must not be done.</para>
    /// </summary>
    public bool TryPublishUnderGeneration(CacheGenerationToken token, Action storeAction)
    {
        lock (_writeLock)
        {
            // Re-check inside the lock so CommitWrite cannot interleave.
            if (!CanPublish(token))
                return false;

            storeAction();
            return true;
        }
    }

    /// <summary>
    /// Advisory check. Returns <c>true</c> only if every keyspace in <paramref name="token"/> still has
    /// the generation it had when the token was minted, and none has a commit above the snapshot of the
    /// token (see <see cref="TryPublishUnderGeneration"/>).
    ///
    /// <para><b>WARNING — not sufficient for a safe publish.</b> This method is lock-free,
    /// so a concurrent <see cref="CommitWrite"/> can bump a generation and run
    /// <see cref="CommitWrite"/>'s invalidation callback between this check returning
    /// <c>true</c> and the caller inserting the entry. Use
    /// <see cref="TryPublishUnderGeneration"/> instead, which closes this race by holding
    /// the same lock as <see cref="CommitWrite"/>.</para>
    ///
    /// <para>Intended use: early-exit filtering before expensive serialization work — if
    /// <c>CanPublish</c> already returns <c>false</c>, skip serialization and skip the
    /// <see cref="TryPublishUnderGeneration"/> call entirely. A <c>true</c> result here is
    /// a necessary but not sufficient condition for a successful publish.</para>
    /// </summary>
    public bool CanPublish(CacheGenerationToken token)
    {
        foreach (KeyValuePair<string, long> kv in token.Generations)
        {
            if (!_writes.GetValueOrDefault(kv.Key).AreAllVisibleTo(kv.Value, token.ReadTimestamp))
                return false;
        }
        return true;
    }
}
