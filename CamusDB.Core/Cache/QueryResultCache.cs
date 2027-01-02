
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache.Cluster;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// Per-node in-memory query result cache. Implements <see cref="IQueryResultCache"/> with
/// an LRU entry dictionary, byte accounting, TTL expiry, and a background sweep.
///
/// <para><b>Concurrency model:</b> all mutations to <c>_entries</c>, <c>_lru*</c>, byte
/// counters, and <c>_depIndex</c> are protected by <c>_lock</c>. Read-path probe and LRU
/// promotion also hold <c>_lock</c> so LRU order stays correct under concurrent access.
/// The lock is held for short operations only; it is never held across Kahuna calls or I/O.</para>
///
/// <para><b>Publish protocol:</b> <see cref="TryPublishAsync"/> gives the insert to
/// <see cref="CachePublishGate.TryPublish"/>, which runs it under the lock of the gate. No write can begin or
/// end between the check of the gate and the insert. The insert takes <c>_lock</c>.</para>
///
/// <para><b>Write protocol:</b> a commit holds the entries that it makes stale before its request leaves the node, and
/// removes or releases them at its outcome (<see cref="CommitCacheFence"/>). The walk from the keys of the write to
/// the entries takes <c>_lock</c> for <see cref="KeysPerWalk"/> keys at a time, so a commit with many keys does
/// not stop the readers.</para>
///
/// <para><b>Byte estimation:</b> per-entry byte cost is approximated at store time by
/// <see cref="EstimateBytes"/>. The estimate is deliberately coarse (over-estimate rather
/// than under-estimate) so the byte cap is never silently violated. The limit of one entry
/// applies to its rows and columns, which is what a user can predict from the statement. The
/// limit of the cache also applies to the dependencies (<see cref="EstimateDependencyBytes"/>):
/// an aggregate with one row can rest on thousands of row keys.</para>
/// </summary>
public sealed class QueryResultCache : IQueryResultCache, IDisposable
{
    private sealed class CacheEntry
    {
        public string EntryId        { get; }
        public string Fingerprint    { get; }
        public string CacheName      { get; }
        public string DatabaseId     { get; }
        public CachedQueryResult Result { get; }
        public QueryDependencySet Deps { get; }
        public long ByteSize         { get; }
        public long ExpiresAtMs      { get; }  // Environment.TickCount64 ticks

        public LinkedListNode<string>? LruNode;  // node in _lruList; null if evicted

        /// <summary>
        /// How many commits of this node that have no outcome yet make the entry stale. No reader gets the entry while
        /// it is above zero.
        /// </summary>
        public int Holds;

        public CacheEntry(
            string entryId,
            string fingerprint,
            string cacheName,
            string databaseId,
            CachedQueryResult result,
            QueryDependencySet deps,
            long byteSize,
            long expiresAtMs)
        {
            EntryId     = entryId;
            Fingerprint = fingerprint;
            CacheName   = cacheName;
            DatabaseId  = databaseId;
            Result      = result;
            Deps        = deps;
            ByteSize    = byteSize;
            ExpiresAtMs = expiresAtMs;
        }
    }

    public CachePublishGate PublishGate { get; } = new();

    private readonly Lock _lock = new();

    // Primary lookup: fingerprint → entry
    private readonly Dictionary<string, CacheEntry> _entries =
        new(StringComparer.Ordinal);

    // Secondary index: "{databaseId}:{cacheName}" → set of fingerprints
    private readonly Dictionary<string, HashSet<string>> _byCacheName =
        new(StringComparer.Ordinal);

    // Secondary index: databaseId → set of fingerprints
    private readonly Dictionary<string, HashSet<string>> _byDatabaseId =
        new(StringComparer.Ordinal);

    // LRU: head = most-recently-used, tail = least-recently-used
    private readonly LinkedList<string> _lruList = new();

    private long _totalBytes;

    private readonly DependencyIndex _depIndex = new();

    /// <summary>
    /// One execution that is in progress. The completion carries only whether the owner published, never the
    /// result object, so a waiter must probe again. The count of waiters lets a test poll until one waits.
    /// </summary>
    private sealed class Flight
    {
        internal TaskCompletionSource<bool> Completion { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int Waiters { get; set; }

        internal long StartedAtMs { get; } = Environment.TickCount64;
    }

    // The flight of each fingerprint that a statement computes now. Protected by _lock.
    private readonly Dictionary<string, Flight> _inFlight = new(StringComparer.Ordinal);

    /// <summary>How many keys of a write are looked up under one hold of <c>_lock</c>.</summary>
    private const int KeysPerWalk = 256;

    /// <summary>
    /// How long a statement that can have no entry runs with no attempt to store its result. Its data can change in
    /// that time, so the answer is asked for again after it.
    /// </summary>
    internal const int RefusalMemoryMs = 30_000;

    private const int MaxRefusals = 1_024;

    /// <summary>A flight that is older than this belongs to a cursor that nobody reads.</summary>
    internal const int MaxFlightAgeMs = CachePublishGate.MaxReadAgeMs;

    /// <summary>
    /// The statements whose result was refused for a reason that the next run meets again
    /// (<see cref="RememberRefusal"/>). Protected by _lock.
    /// </summary>
    private readonly Dictionary<string, (QueryCacheBypassReason Reason, long UntilMs)> _refusals = new(StringComparer.Ordinal);

    private readonly Timer _sweepTimer;

    /// <summary>The watches that report the writes of other nodes, or null when there are none.</summary>
    private WatchEvictionSubscriber? _watches;

    /// <summary>True when other nodes write to the tables of this cache.</summary>
    private volatile bool _hasOtherWriters;

    /// <param name="sweepIntervalMs">
    /// How often the background sweep removes expired entries.
    /// Pass a negative value (or omit) to disable the automatic sweep — the timer is created but
    /// never fires (<see cref="Timeout.Infinite"/>). Tests that call <see cref="Sweep"/> manually
    /// should pass -1 so the background timer does not race with their assertions.
    /// Pass 0 to use <see cref="CamusDBOptions.QueryResultCacheSweepIntervalMs"/>.
    /// </param>
    /// <summary>
    /// Configuration for the engine this cache serves; injected, never ambient. Swapped by
    /// <see cref="ApplyOptions"/>, which then trims the cache down to the new bounds. A publish reads
    /// one snapshot for its TTL and its bounds under <see cref="_lock"/>, which the trim takes too. It
    /// therefore finds the new bounds or comes before the trim, and never adds an entry above them
    /// after the trim. An entry keeps the expiry it was stamped with,
    /// so a lower TTL shortens new entries only.
    /// </summary>
    private CamusDBOptions options;

    /// <summary>
    /// True when the constructor was asked to read the sweep interval from configuration
    /// (<c>sweepIntervalMs == 0</c>). Only such instances retune the timer on a configuration swap:
    /// an explicit interval was a deliberate caller choice, and -1 (disabled, tests) must stay
    /// disabled so manual <see cref="Sweep"/> calls never race a background timer.
    /// </summary>
    private readonly bool sweepIntervalFromOptions;

    public QueryResultCache(CamusDBOptions options, int sweepIntervalMs = -1)
    {
        this.options = options;
        sweepIntervalFromOptions = sweepIntervalMs == 0;

        int interval = sweepIntervalMs > 0
            ? sweepIntervalMs
            : sweepIntervalMs == 0
                ? options.QueryResultCacheSweepIntervalMs
                : Timeout.Infinite;

        _sweepTimer = new Timer(_ => Sweep(), null, interval, interval);
    }

    /// <summary>
    /// Swaps in a newly published configuration snapshot, retunes the background sweep timer when
    /// this instance reads its interval from configuration, and evicts LRU entries until the cache
    /// fits the new entry/byte bounds. The trim is what makes a shrink real: without it a smaller
    /// cap would only be enforced by future publishes, leaving the oversized population resident
    /// until natural churn drained it.
    /// </summary>
    public void ApplyOptions(CamusDBOptions next)
    {
        Volatile.Write(ref options, next);

        if (sweepIntervalFromOptions)
        {
            int interval = next.QueryResultCacheSweepIntervalMs > 0
                ? next.QueryResultCacheSweepIntervalMs
                : Timeout.Infinite;
            _sweepTimer.Change(interval, interval);
        }

        TrimToBounds();

        // A limit that changed can admit what the old one refused.
        lock (_lock)
            _refusals.Clear();

        Volatile.Read(ref _watches)?.ApplyOptions(next);
    }

    /// <summary>
    /// Tells the cache that its node is a member of a cluster, so a write can commit with no call to the publish gate
    /// of this cache. The engine calls it before the first statement.
    /// </summary>
    /// <param name="watches">
    /// The watches that report such a write, or null when <see cref="CamusDBOptions.QueryResultCacheClusterEvictionEnabled"/>
    /// is off. An entry is then as old as its TTL allows.
    /// </param>
    internal void JoinCluster(WatchEvictionSubscriber? watches)
    {
        _hasOtherWriters = true;
        Volatile.Write(ref _watches, watches);
    }

    /// <summary>The watches of this cache, or null when it has none. For tests.</summary>
    internal WatchEvictionSubscriber? Watches => Volatile.Read(ref _watches);

    /// <inheritdoc />
    public ValueTask WatchTablesAsync(string databaseId, IReadOnlyList<string> rowKeySpaces, CancellationToken cancellationToken) =>
        Volatile.Read(ref _watches) is { } watches
            ? watches.EnsureOpenAsync(databaseId, rowKeySpaces, cancellationToken)
            : ValueTask.CompletedTask;

    /// <inheritdoc />
    public void RequestTableWatches(string databaseId, IReadOnlyList<string> rowKeySpaces) =>
        Volatile.Read(ref _watches)?.RequestOpen(databaseId, rowKeySpaces);

    /// <summary>
    /// Evicts LRU entries until the cache is within the configured entry and byte caps, mirroring
    /// the publish path's LRU-drain convention. Called on a configuration swap so lowering
    /// <see cref="CamusDBOptions.QueryResultCacheMaxEntries"/> or
    /// <see cref="CamusDBOptions.QueryResultCacheMaxBytes"/> actually frees memory.
    /// </summary>
    private void TrimToBounds()
    {
        CamusDBOptions bounds = Volatile.Read(ref options);

        lock (_lock)
        {
            while ((_entries.Count > bounds.QueryResultCacheMaxEntries
                    || _totalBytes > bounds.QueryResultCacheMaxBytes)
                   && _lruList.Count > 0)
            {
                EvictLruLocked();
            }
        }
    }

    // ──────────────────────────────────────────────────────────────────────────
    // IQueryResultCache implementation
    // ──────────────────────────────────────────────────────────────────────────

    /// <inheritdoc />
    public CacheProbe Probe(string fingerprint)
    {
        long now = Environment.TickCount64;

        lock (_lock)
        {
            if (!_entries.TryGetValue(fingerprint, out CacheEntry? entry))
                return CacheProbe.Nothing with { Bypass = RememberedRefusalLocked(fingerprint, now) };

            if (now > entry.ExpiresAtMs)
            {
                RemoveEntryLocked(entry);
                return CacheProbe.Nothing;
            }

            if (entry.Holds > 0)
                return CacheProbe.Nothing with { Bypass = QueryCacheBypassReason.InFlightWrite };

            // Promote to MRU
            if (entry.LruNode is not null)
            {
                _lruList.Remove(entry.LruNode);
                _lruList.AddFirst(entry.LruNode);
            }

            return new(entry.Result, entry.Deps, QueryCacheBypassReason.None);
        }
    }

    /// <inheritdoc />
    public void RememberRefusal(string fingerprint, QueryCacheBypassReason reason)
    {
        long now = Environment.TickCount64;

        lock (_lock)
        {
            if (_refusals.Count >= MaxRefusals)
                ForgetRefusalsLocked(now);

            // A full memory gives its place to the newest statements. A statement that is forgotten is refused again.
            if (_refusals.Count >= MaxRefusals)
                _refusals.Clear();

            _refusals[fingerprint] = (reason, now + RefusalMemoryMs);
        }
    }

    private QueryCacheBypassReason RememberedRefusalLocked(string fingerprint, long nowMs) =>
        _refusals.TryGetValue(fingerprint, out (QueryCacheBypassReason Reason, long UntilMs) refusal) && nowMs <= refusal.UntilMs
            ? refusal.Reason
            : QueryCacheBypassReason.None;

    private void ForgetRefusalsLocked(long nowMs)
    {
        foreach ((string fingerprint, (_, long untilMs)) in _refusals)
        {
            if (nowMs > untilMs)
                _refusals.Remove(fingerprint);
        }
    }

    /// <inheritdoc />
    public void InvalidateEntry(CachedQueryResult observed)
    {
        lock (_lock)
        {
            if (EntryOfLocked(observed) is { } entry)
                RemoveEntryLocked(entry);
        }
    }

    /// <summary>The entry that has exactly this result, or null when it is gone or another one has its place.</summary>
    private CacheEntry? EntryOfLocked(CachedQueryResult result) =>
        _entries.TryGetValue(result.ResultFingerprint, out CacheEntry? entry) && ReferenceEquals(entry.Result, result) ? entry : null;

    /// <inheritdoc />
    public Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> TryPublishAsync(
        CachedQueryResult result,
        CacheGenerationToken generationToken,
        QueryDependencySet? deps = null,
        CancellationToken cancellationToken = default)
    {
        deps ??= QueryDependencySet.Empty;

        long resultBytes = EstimateBytes(result);
        long entryBytes = resultBytes + EstimateDependencyBytes(deps);

        // The answer of a gate that refuses: the result can lack a write.
        QueryCacheBypassReason refusal = QueryCacheBypassReason.InFlightWrite;

        PublishGate.TryPublish(generationToken, () =>
        {
            // The lock of the gate is held, so no watch can end before the entry is in the index that the end evicts.
            bool seesEveryWrite = !_hasOtherWriters || PublishGate.AreAllWatched(generationToken);

            lock (_lock)
                refusal = StoreLocked(result with { SeesEveryWrite = seesEveryWrite }, deps, resultBytes, entryBytes);
        });

        return Task.FromResult((
            refusal == QueryCacheBypassReason.None ? QueryCacheStatus.Miss : QueryCacheStatus.EvictedBeforePublish, refusal));
    }

    /// <summary>
    /// Stores an entry that the gate accepted, or returns the reason that it must not be stored. Every limit is read
    /// here, under the lock that <see cref="TrimToBounds"/> takes.
    ///
    /// <para><b>When the TTL begins.</b> On a single node every write reaches the gate, and the gate accepted the rows, so
    /// they are current and the TTL counts from now. It counts from now for a strict entry too, because each hit checks
    /// it. In a cluster, any other entry can miss a write of another node from the moment of its snapshot. A watch does
    /// not change that: its events come after the commits, and a node that is cut off gets none. The TTL is then the only
    /// certain limit on the age of the rows, so it counts from the read.</para>
    /// </summary>
    /// <param name="resultBytes">The size of the rows and the columns.</param>
    /// <param name="entryBytes">The size with the dependencies.</param>
    private QueryCacheBypassReason StoreLocked(CachedQueryResult result, QueryDependencySet deps, long resultBytes, long entryBytes)
    {
        CamusDBOptions limits = Volatile.Read(ref options);

        // An entry that never fits is refused before it can evict the entries that do.
        if (result.Rows.Count > limits.QueryResultCacheMaxEntryRows
            || resultBytes > limits.QueryResultCacheMaxEntryBytes
            || entryBytes > limits.QueryResultCacheMaxBytes
            || limits.QueryResultCacheMaxEntries <= 0)
            return QueryCacheBypassReason.OversizedResult;

        long now = Environment.TickCount64;

        if (result.ReadAtMs == 0)
            result = result with { ReadAtMs = now };

        long expiresAtMs = (result.HintIsStrict || !_hasOtherWriters ? now : result.ReadAtMs)
            + (result.HintTtlMs ?? limits.QueryResultCacheDefaultTtlMs);

        if (expiresAtMs < now)
            return QueryCacheBypassReason.TtlElapsed;

        if (_entries.TryGetValue(result.ResultFingerprint, out CacheEntry? existing))
        {
            // A concurrent miss of the same statement stored its result. It stays when it is as new as this one. One
            // that a commit holds is going away, and the gate accepted this one.
            if (now <= existing.ExpiresAtMs && existing.Holds == 0 && result.CachedAt <= existing.Result.CachedAt)
                return QueryCacheBypassReason.None;

            RemoveEntryLocked(existing);
        }

        while (_lruList.Count > 0
               && (_totalBytes + entryBytes > limits.QueryResultCacheMaxBytes || _entries.Count >= limits.QueryResultCacheMaxEntries))
        {
            EvictLruLocked();
        }

        InsertEntryLocked(new CacheEntry(
            entryId:     result.ResultFingerprint,
            fingerprint: result.ResultFingerprint,
            cacheName:   result.CacheName,
            databaseId:  result.DatabaseId,
            result:      result,
            deps:        deps,
            byteSize:    entryBytes,
            expiresAtMs: expiresAtMs));

        return QueryCacheBypassReason.None;
    }

    /// <inheritdoc />
    public IReadOnlyCollection<CachedQueryResult> HoldByModifiedKeys(
        IReadOnlyCollection<string> keyspaces, IReadOnlyCollection<(string key, KeyValueDurability durability)> modifiedKeys)
    {
        HashSet<CachedQueryResult>? held = null;

        lock (_lock)
        {
            // A node that caches nothing commits writes too.
            if (_entries.Count == 0)
                return [];

            foreach (string keyspace in keyspaces)
                HoldLocked(_depIndex.FindByKeyspace(keyspace), ref held);

            if (!_depIndex.HasPoints)
                return held ?? [];
        }

        using IEnumerator<(string key, KeyValueDurability durability)> keys = modifiedKeys.GetEnumerator();
        bool more = keys.MoveNext();

        while (more)
        {
            lock (_lock)
            {
                for (int i = 0; more && i < KeysPerWalk; i++, more = keys.MoveNext())
                    HoldLocked(_depIndex.FindByPoint(keys.Current.key), ref held);
            }
        }

        return held ?? [];
    }

    /// <inheritdoc />
    public IReadOnlyCollection<CachedQueryResult> HoldByTables(IReadOnlyCollection<string> rowKeySpaces)
    {
        HashSet<CachedQueryResult>? held = null;

        lock (_lock)
        {
            if (_entries.Count == 0 || rowKeySpaces.Count == 0)
                return [];

            HashSet<string> dependents = new(StringComparer.Ordinal);

            foreach (string rowKeySpace in rowKeySpaces)
                _depIndex.CollectByTable(rowKeySpace, dependents);

            HoldLocked(dependents, ref held);
        }

        return held ?? [];
    }

    // One commit holds an entry once, however many of its keys find it.
    private void HoldLocked(IEnumerable<string> entryIds, ref HashSet<CachedQueryResult>? held)
    {
        foreach (string id in entryIds)
        {
            // By reference: two results with the same rows are two entries.
            if (_entries.TryGetValue(id, out CacheEntry? entry)
                && (held ??= new(ReferenceEqualityComparer.Instance)).Add(entry.Result))
                entry.Holds++;
        }
    }

    /// <inheritdoc />
    public void RemoveHeld(IReadOnlyCollection<CachedQueryResult> held)
    {
        if (held.Count == 0)
            return;

        lock (_lock)
        {
            foreach (CachedQueryResult result in held)
            {
                if (EntryOfLocked(result) is { } entry)
                    RemoveEntryLocked(entry);
            }
        }
    }

    /// <inheritdoc />
    public void ReleaseHeld(IReadOnlyCollection<CachedQueryResult> held)
    {
        if (held.Count == 0)
            return;

        lock (_lock)
        {
            foreach (CachedQueryResult result in held)
            {
                if (EntryOfLocked(result) is { } entry)
                    entry.Holds--;
            }
        }
    }

    /// <summary>
    /// Removes each entry that depends on the key of a write and that is older than the write, and returns the number
    /// of entries removed. An entry whose snapshot is at or above the commit time was read after the commit and stays.
    /// An entry with no snapshot is always removed.
    ///
    /// <para>For the writes that a watch reports (<see cref="CacheWatch"/>). A write of this node uses
    /// <see cref="HoldByModifiedKeys"/>, which needs no time: no entry can be newer than a commit that has no outcome
    /// yet.</para>
    /// </summary>
    /// <param name="writes">
    /// The writes in any order. The order decides the cost: the entries of a bucket are read once for each run of its
    /// keys, so the caller sorts them (<see cref="WatchedWrite.CompareForEviction"/>).
    /// </param>
    internal int InvalidateOlderThan(List<WatchedWrite> writes)
    {
        lock (_lock)
        {
            int before = _entries.Count;

            if (before == 0)
                return 0;

            HashSet<string> dependents = new(StringComparer.Ordinal);
            List<CacheEntry> stale = [];

            // All the writes of a run of one bucket are one write at the highest of their times, as far as the entries
            // with a range on the bucket are concerned.
            string bucket = "";
            HLCTimestamp bucketTime = HLCTimestamp.Zero;
            WatchedWrite previous = default;

            foreach (WatchedWrite write in writes)
            {
                // An earlier write of the same key evicts nothing that the later one left.
                if (write.CommitTime <= previous.CommitTime && write.Key == previous.Key)
                    continue;

                previous = write;

                if (bucket.Length > 0 && KvKeyBuilder.IsInKeySpace(write.Key, bucket))
                {
                    if (write.CommitTime > bucketTime)
                        bucketTime = write.CommitTime;
                }
                else
                {
                    RemoveOlder(_depIndex.FindByKeyspace(bucket), bucketTime);
                    bucket = ExtractKeyspaceBucket(write.Key);
                    bucketTime = write.CommitTime;
                }

                RemoveOlder(_depIndex.FindByPoint(write.Key), write.CommitTime);

                // A large value is written with its row, and the key of the row finds the entries. Any other key with
                // no bucket has a form that this code does not know, so the whole table goes.
                if (bucket.Length == 0 && !KvKeyBuilder.IsLargeValueKey(write.Key))
                {
                    ServerDiagnostics.RecordCacheWatchUnknownKey();
                    dependents.Clear();
                    _depIndex.CollectByTable(write.Key, dependents);
                    RemoveOlder(dependents, write.CommitTime);
                }
            }

            RemoveOlder(_depIndex.FindByKeyspace(bucket), bucketTime);
            return before - _entries.Count;

            void RemoveOlder(IEnumerable<string> entryIds, HLCTimestamp commitTime)
            {
                stale.Clear();

                foreach (string id in entryIds)
                {
                    if (_entries.TryGetValue(id, out CacheEntry? entry) && IsOlderThan(entry, commitTime))
                        stale.Add(entry);
                }

                // After the loop, because a removal changes the set that the loop reads.
                foreach (CacheEntry entry in stale)
                    RemoveEntryLocked(entry);
            }
        }
    }

    /// <summary>
    /// The keyspaces of the publish gate that an entry depends on: the row keyspace of each table that it read, and
    /// the eviction markers of its database. A watch on any other keyspace serves no entry.
    /// </summary>
    internal HashSet<string> WatchedKeyspacesInUse()
    {
        HashSet<string> keyspaces = new(StringComparer.Ordinal);

        lock (_lock)
        {
            _depIndex.CollectTables(keyspaces);

            foreach (string databaseId in _byDatabaseId.Keys)
                keyspaces.Add(MetaKeys.CacheEvictionKeyPrefix(databaseId));
        }

        return keyspaces;
    }

    /// <inheritdoc />
    public void InvalidateByTables(IReadOnlyCollection<string> rowKeySpaces)
    {
        if (rowKeySpaces.Count == 0)
            return;

        lock (_lock)
        {
            HashSet<string> toRemove = new(StringComparer.Ordinal);

            foreach (string rowKeySpace in rowKeySpaces)
                _depIndex.CollectByTable(rowKeySpace, toRemove);

            foreach (string fp in toRemove)
            {
                if (_entries.TryGetValue(fp, out CacheEntry? entry))
                    RemoveEntryLocked(entry);
            }
        }
    }

    /// <inheritdoc />
    public void InvalidateByTableId(string databaseId, string tableId)
    {
        lock (_lock)
        {
            List<string> toRemove = new(
                _depIndex.FindByTableSchema(databaseId, tableId));

            foreach (string fp in toRemove)
            {
                if (_entries.TryGetValue(fp, out CacheEntry? entry))
                    RemoveEntryLocked(entry);
            }
        }
    }

    /// <inheritdoc />
    public void InvalidateDatabase(string databaseId) => EvictFamily(databaseId, cacheName: null);

    /// <inheritdoc />
    public void InvalidateCacheName(string databaseId, string cacheName) => EvictFamily(databaseId, cacheName);

    /// <summary>
    /// Removes every entry of one cache name of a database, or every entry of the database when
    /// <paramref name="cacheName"/> is null, and returns their number.
    /// </summary>
    internal int EvictFamily(string databaseId, string? cacheName)
    {
        lock (_lock)
        {
            HashSet<string>? family = cacheName is null
                ? _byDatabaseId.GetValueOrDefault(databaseId)
                : _byCacheName.GetValueOrDefault(databaseId + ":" + cacheName);

            if (family is null)
                return 0;

            int before = _entries.Count;

            // A copy, because a removal changes the set.
            foreach (string fingerprint in family.ToArray())
            {
                if (_entries.TryGetValue(fingerprint, out CacheEntry? entry))
                    RemoveEntryLocked(entry);
            }

            return before - _entries.Count;
        }
    }

    /// <summary>True when the snapshot of the entry is below <paramref name="commitTime"/>, or when it has none.</summary>
    private static bool IsOlderThan(CacheEntry entry, HLCTimestamp commitTime) =>
        entry.Result.CachedAt.IsNull() || entry.Result.CachedAt < commitTime;

    // ──────────────────────────────────────────────────────────────────────────
    // Internal helpers — all must be called while holding _lock
    // ──────────────────────────────────────────────────────────────────────────

    private void InsertEntryLocked(CacheEntry entry)
    {
        LinkedListNode<string> node = _lruList.AddFirst(entry.Fingerprint);
        entry.LruNode = node;
        _entries[entry.Fingerprint] = entry;
        _totalBytes += entry.ByteSize;

        // Update secondary indexes
        string compositeKey = entry.DatabaseId + ":" + entry.CacheName;
        if (!_byCacheName.TryGetValue(compositeKey, out HashSet<string>? byName))
            _byCacheName[compositeKey] = byName = new HashSet<string>(StringComparer.Ordinal);
        byName.Add(entry.Fingerprint);

        if (!_byDatabaseId.TryGetValue(entry.DatabaseId, out HashSet<string>? byDb))
            _byDatabaseId[entry.DatabaseId] = byDb = new HashSet<string>(StringComparer.Ordinal);
        byDb.Add(entry.Fingerprint);

        // Dep index
        _depIndex.Add(entry.EntryId, entry.Deps, entry.DatabaseId);
    }

    private void RemoveEntryLocked(CacheEntry entry)
    {
        if (!_entries.Remove(entry.Fingerprint))
            return; // already removed

        _totalBytes -= entry.ByteSize;
        if (entry.LruNode is not null)
        {
            _lruList.Remove(entry.LruNode);
            entry.LruNode = null;
        }

        // Secondary indexes
        RemoveFromFamilyLocked(_byCacheName, entry.DatabaseId + ":" + entry.CacheName, entry.Fingerprint);
        RemoveFromFamilyLocked(_byDatabaseId, entry.DatabaseId, entry.Fingerprint);

        // Dep index
        _depIndex.Remove(entry.EntryId, entry.Deps, entry.DatabaseId);
    }

    // An empty set is removed: a statement can choose any cache name, so the names have no limit of their own.
    private static void RemoveFromFamilyLocked(Dictionary<string, HashSet<string>> families, string family, string fingerprint)
    {
        if (families.TryGetValue(family, out HashSet<string>? members) && members.Remove(fingerprint) && members.Count == 0)
            families.Remove(family);
    }

    /// <summary>The number of cache names and databases that have an entry. For tests.</summary>
    internal int FamilyCount
    {
        get { lock (_lock) return _byCacheName.Count + _byDatabaseId.Count; }
    }

    private void EvictLruLocked()
    {
        LinkedListNode<string>? tail = _lruList.Last;
        if (tail is null) return;

        if (_entries.TryGetValue(tail.Value, out CacheEntry? entry))
            RemoveEntryLocked(entry);
        else
            _lruList.RemoveLast();
    }

    // ──────────────────────────────────────────────────────────────────────────
    // TTL sweep
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Removes all entries whose TTL has elapsed, the flights of cursors that nobody reads and the refusals that are out
    /// of date. Then it closes the watches that no entry needs, and cleans the gate. Called by the background timer and
    /// may be called manually in tests.
    /// </summary>
    public void Sweep() => Sweep(Environment.TickCount64);

    /// <inheritdoc cref="Sweep()"/>
    /// <param name="now">A reading of <see cref="Environment.TickCount64"/>. A test passes a later one.</param>
    internal void Sweep(long now)
    {
        List<CacheEntry>? expired = null;

        lock (_lock)
        {
            foreach (CacheEntry entry in _entries.Values)
            {
                if (now > entry.ExpiresAtMs)
                    (expired ??= new()).Add(entry);
            }

            if (expired is not null)
                foreach (CacheEntry e in expired)
                    RemoveEntryLocked(e);

            // Its waiters are gone: each of them took the flight over or ran on its own long ago.
            foreach ((string fingerprint, Flight flight) in _inFlight)
            {
                if (now - flight.StartedAtMs > MaxFlightAgeMs)
                    _inFlight.Remove(fingerprint);
            }

            ForgetRefusalsLocked(now);
        }

        PublishGate.Sweep(now);
        Volatile.Read(ref _watches)?.CloseIdle();
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Byte estimation
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Estimates the memory cost of a single <see cref="QueryResultRow"/> in bytes. Used by
    /// <see cref="CachedQueryRunner"/> to detect a cap breach row-by-row during accumulation,
    /// and by <see cref="EstimateBytes"/> for the final per-entry check. Intentionally
    /// over-estimates to ensure the byte cap is never silently violated.
    /// </summary>
    internal static long EstimateRowBytes(QueryResultRow row)
    {
        const int RowOverhead = 128;  // Dictionary, QueryResultRow struct, GC header, etc.

        long total = RowOverhead;
        foreach (KeyValuePair<string, ColumnValue> col in row.Row)
        {
            total += col.Key.Length * 2 + 32;  // column name
            total += EstimateColumnValueBytes(col.Value);
        }
        return total;
    }

    private static long EstimateBytes(CachedQueryResult result)
    {
        const int ColumnOverhead = 96;  // the record and its references

        long total = 0;

        foreach (DerivedColumnSchema column in result.Columns ?? [])
            total += ColumnOverhead + (column.Name.Length + column.RowKey.Length) * 2;

        foreach (QueryResultRow row in result.Rows)
            total += EstimateRowBytes(row);

        return total;
    }

    private static long EstimateColumnValueBytes(ColumnValue v)
    {
        return v.Type switch
        {
            ColumnType.Null      => 16,
            ColumnType.Bool      => 16,
            ColumnType.Integer64 => 24,
            ColumnType.Float64   => 24,
            ColumnType.Float32   => 24,
            ColumnType.Date      => 24,
            ColumnType.DateTime  => 24,
            ColumnType.Id        => 48,  // 24-char hex + object overhead
            ColumnType.Uuid      => 32,  // two 64-bit halves + object overhead
            ColumnType.Numeric   => 32,  // two 64-bit halves + object overhead
            ColumnType.String    => 16 + ((long)(v.StrValue?.Length ?? 0)) * 2,
            ColumnType.Bytes     => 32 + (long)(v.BytesValue?.Length ?? 0),
            ColumnType.Jsonb     => 32 + (long)(v.BytesValue?.Length ?? 0),
            ColumnType.Array     => EstimateArrayBytes(v.ArrayValues),
            _                    => 32,
        };
    }

    private static long EstimateArrayBytes(IReadOnlyList<ColumnValue>? elements)
    {
        const int ArrayOverhead = 32;
        const int ElementOverhead = 32;

        if (elements is null)
            return ArrayOverhead;

        long total = ArrayOverhead + (long)ElementOverhead * elements.Count;

        for (int i = 0; i < elements.Count; i++)
        {
            if (elements[i] is { Type: ColumnType.String or ColumnType.Bytes or ColumnType.Array } element)
                total += EstimateColumnValueBytes(element);
        }

        return total;
    }

    /// <summary>
    /// Estimates what the dependencies of an entry keep in memory: each key, its place in the entry, and its set in the
    /// <see cref="DependencyIndex"/>. A key that several entries depend on is counted for each of them.
    /// </summary>
    private static long EstimateDependencyBytes(QueryDependencySet deps)
    {
        // The string object, the reference of the entry, the slot of the dictionary, and a set with one member.
        const int KeyOverhead = 250;

        long total = 0;

        foreach (string range in deps.RangeDeps)
            total += KeyOverhead + range.Length * 2;

        foreach (string point in deps.PointDeps)
            total += KeyOverhead + point.Length * 2;

        foreach ((string tableId, _, _) in deps.SchemaDeps)
            total += KeyOverhead + tableId.Length * 2;

        // Two string objects and the interval itself.
        const int IntervalOverhead = 90;

        foreach (IReadOnlyList<KeyInterval> intervals in deps.IndexReads.Values)
        {
            foreach (KeyInterval interval in intervals)
                total += IntervalOverhead + 2L * ((interval.Start?.Length ?? 0) + (interval.End?.Length ?? 0));
        }

        return total;
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Keyspace extraction
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Derives the keyspace bucket prefix from a full KV key so it can be matched against
    /// <see cref="CachePublishGate"/> keyspaces and <see cref="DependencyIndex"/> range deps.
    ///
    /// <para>Real KV key formats (from <c>KvTableStore</c>):</para>
    /// <list type="bullet">
    ///   <item><description>Row:   <c>{dbId}:{tableId}|r/{rowIdHex24}</c>
    ///     → bucket <c>{dbId}:{tableId}|r</c></description></item>
    ///   <item><description>Index: <c>{dbId}:{tableId}|i:{indexId}/{encodedKey}</c>
    ///     → bucket <c>{dbId}:{tableId}|i:{indexId}</c></description></item>
    /// </list>
    ///
    /// <para>The <c>'|'</c> is the anchor: it is Kahuna's placement-group separator, it appears in
    /// no other CamusDB key family (meta keys, statistics keys and the system registry carry none),
    /// and the database and table ids before it never contain one. The character after it names the
    /// segment kind, and the bucket ends before the first <c>'/'</c> that follows.</para>
    ///
    /// <para>Returns an empty string if the key does not match either pattern.</para>
    ///
    /// <para>Internal (not private) so the mapping can be unit-tested directly against the real
    /// <c>KvTableStore</c> key formats without populating dependency sets.</para>
    /// </summary>
    internal static string ExtractKeyspaceBucket(string key) => KeyspaceBucketOf(key).ToString();

    /// <inheritdoc cref="ExtractKeyspaceBucket"/>
    internal static ReadOnlySpan<char> KeyspaceBucketOf(ReadOnlySpan<char> key)
    {
        int group = key.IndexOf(KvKeyBuilder.GroupSeparator);
        if (group < 0 || group + 1 >= key.Length)
            return [];

        // The rows are "|r" and an index is "|i:{indexId}". Each ends before the first slash.
        int idStart = key[group + 1] switch
        {
            'r' => group + 2,
            'i' when group + 2 < key.Length && key[group + 2] == ':' => group + 3,
            _ => -1,
        };

        if (idStart < 0)
            return [];

        int slash = key[idStart..].IndexOf('/');

        if (slash >= 0)
            return key[..(idStart + slash)];

        return key[group + 1] == 'r' ? key[..idStart] : key;
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Diagnostic helpers (test access)
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>Current count of live (non-expired) entries in the cache.</summary>
    internal int EntryCount { get { lock (_lock) return _entries.Count; } }

    /// <summary>
    /// Returns <c>true</c> when <paramref name="fingerprint"/> is currently registered as an
    /// in-flight owner (i.e. <see cref="EnterSingleFlight"/> was called and
    /// <see cref="ExitSingleFlight"/> has not yet been called for it).
    /// </summary>
    internal bool HasInFlightSlot(string fingerprint)
    {
        lock (_lock)
            return _inFlight.ContainsKey(fingerprint);
    }

    /// <summary>
    /// Returns the number of callers that have called <see cref="EnterSingleFlight"/> as a
    /// waiter (IsOwner == false) for <paramref name="fingerprint"/> and have not yet been
    /// signalled. Used by tests to poll until at least one waiter has reached
    /// <see cref="SingleFlightSlot.WaitAsync"/>, eliminating the fixed-delay race.
    /// </summary>
    internal int WaiterCount(string fingerprint)
    {
        lock (_lock)
            return _inFlight.TryGetValue(fingerprint, out Flight? flight) ? flight.Waiters : 0;
    }

    /// <summary>
    /// Returns the fingerprint of any live entry stored under <paramref name="cacheName"/> for
    /// <paramref name="databaseId"/>, or <c>null</c> if none exists. Used by tests to discover
    /// the fingerprint after an initial cold miss so they can pre-occupy the in-flight slot for
    /// the same fingerprint in subsequent single-flight tests.
    /// </summary>
    internal string? GetFirstFingerprintByCacheName(string databaseId, string cacheName)
    {
        string compositeKey = databaseId + ":" + cacheName;
        lock (_lock)
        {
            if (!_byCacheName.TryGetValue(compositeKey, out HashSet<string>? fps))
                return null;
            foreach (string fp in fps)
                return fp;
            return null;
        }
    }

    /// <summary>Current total byte estimate across all live entries.</summary>
    internal long TotalBytes { get { lock (_lock) return _totalBytes; } }

    /// <summary>
    /// Directly inserts an entry into the cache, bypassing normal publish-gate and fingerprint
    /// checks. Used by strict-validation tests to inject stale entries that could not have been
    /// produced by the normal miss path (e.g. an entry with <see cref="HLCTimestamp.Zero"/> as
    /// <c>CachedAt</c> simulating a cross-node stale hit).
    /// </summary>
    internal void InjectEntryForTest(CachedQueryResult result, QueryDependencySet deps, int ttlMs = 60_000)
    {
        CacheEntry entry = new(
            entryId:     result.ResultFingerprint,
            fingerprint: result.ResultFingerprint,
            cacheName:   result.CacheName,
            databaseId:  result.DatabaseId,
            result:      result,
            deps:        deps,
            byteSize:    EstimateBytes(result) + EstimateDependencyBytes(deps),
            expiresAtMs: Environment.TickCount64 + ttlMs);

        lock (_lock)
        {
            if (!_entries.ContainsKey(entry.Fingerprint))
                InsertEntryLocked(entry);
        }
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Single-flight
    // ──────────────────────────────────────────────────────────────────────────

    /// <inheritdoc />
    public SingleFlightSlot EnterSingleFlight(string fingerprint)
    {
        lock (_lock)
            return EnterFlightLocked(fingerprint);
    }

    private SingleFlightSlot EnterFlightLocked(string fingerprint)
    {
        if (!_inFlight.TryGetValue(fingerprint, out Flight? flight))
            return BeginFlightLocked(fingerprint);

        flight.Waiters++;
        return new SingleFlightSlot(fingerprint, isOwner: false, flight.Completion);
    }

    /// <inheritdoc />
    public SingleFlightSlot TakeOverSingleFlight(SingleFlightSlot waiter)
    {
        lock (_lock)
            return IsCurrentLocked(waiter) ? BeginFlightLocked(waiter.Fingerprint) : EnterFlightLocked(waiter.Fingerprint);
    }

    /// <inheritdoc />
    public void ExitSingleFlight(SingleFlightSlot slot, bool published)
    {
        if (!slot.IsOwner)
            return;

        Flight? ended = null;

        lock (_lock)
        {
            // An entry serves the waiters of the next owner too, so they do not wait for its run.
            if (published || IsCurrentLocked(slot))
                _inFlight.Remove(slot.Fingerprint, out ended);
        }

        // Signalled outside the lock. The continuations run asynchronously, so they cannot enter _lock
        // on this thread.
        slot.Completion.TrySetResult(published);
        ended?.Completion.TrySetResult(published);
    }

    private SingleFlightSlot BeginFlightLocked(string fingerprint)
    {
        Flight flight = new();
        _inFlight[fingerprint] = flight;
        return new SingleFlightSlot(fingerprint, isOwner: true, flight.Completion);
    }

    private bool IsCurrentLocked(SingleFlightSlot slot) =>
        _inFlight.TryGetValue(slot.Fingerprint, out Flight? flight) && ReferenceEquals(flight.Completion, slot.Completion);

    // ──────────────────────────────────────────────────────────────────────────
    // Dispose
    // ──────────────────────────────────────────────────────────────────────────

    public void Dispose()
    {
        _sweepTimer.Dispose();
    }
}
