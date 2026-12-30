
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
/// <para><b>Publish protocol:</b> <see cref="TryPublishAsync"/> delegates the final insert to
/// <see cref="CachePublishGate.TryPublishUnderGeneration"/>, which holds its own write lock
/// to be mutually exclusive with <see cref="CachePublishGate.CommitWrite"/>. The store action
/// passed to the gate acquires <c>_lock</c> to update the dictionary and LRU list.</para>
///
/// <para><b>Byte estimation:</b> per-entry byte cost is approximated at store time by
/// <see cref="EstimateBytes"/>. The estimate is deliberately coarse (over-estimate rather
/// than under-estimate) so the byte cap is never silently violated.</para>
/// </summary>
public sealed class QueryResultCache : IQueryResultCache, IDisposable
{
    private sealed class CacheEntry
    {
        public string EntryId        { get; }
        public string Fingerprint    { get; }
        public string CacheName      { get; }
        public string DatabaseId     { get; }
        public CachedQueryResult Result { get; private set; }
        public QueryDependencySet Deps { get; }
        public long ByteSize         { get; }
        public long ExpiresAtMs      { get; }  // Environment.TickCount64 ticks

        public LinkedListNode<string>? LruNode;  // node in _lruList; null if evicted

        /// <summary>Set once, before the entry is visible. See <see cref="CachedQueryResult.SeesEveryWrite"/>.</summary>
        public bool SeesEveryWrite { set => Result = Result with { SeesEveryWrite = value }; }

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
    }

    // The flight of each fingerprint that a statement computes now. Protected by _lock.
    private readonly Dictionary<string, Flight> _inFlight = new(StringComparer.Ordinal);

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
    /// <see cref="ApplyOptions"/>: each publish pins one snapshot for its TTL and its entry/byte
    /// bounds, so a published change governs the next publish, and <see cref="ApplyOptions"/> trims
    /// the cache down to the new bounds immediately. An entry keeps the expiry it was stamped with,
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
    public Task<CachedQueryResult?> TryGetAsync(
        string databaseId,
        string cacheName,
        string fingerprint,
        CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            if (!_entries.TryGetValue(fingerprint, out CacheEntry? entry))
                return Task.FromResult<CachedQueryResult?>(null);

            // TTL check
            if (Environment.TickCount64 > entry.ExpiresAtMs)
            {
                RemoveEntryLocked(entry);
                return Task.FromResult<CachedQueryResult?>(null);
            }

            // Promote to MRU
            if (entry.LruNode is not null)
            {
                _lruList.Remove(entry.LruNode);
                _lruList.AddFirst(entry.LruNode);
            }

            return Task.FromResult<CachedQueryResult?>(entry.Result);
        }
    }

    /// <inheritdoc />
    public Task<(CachedQueryResult Result, QueryDependencySet Deps)?> TryGetWithDepsAsync(
        string databaseId,
        string cacheName,
        string fingerprint,
        CancellationToken cancellationToken = default)
    {
        lock (_lock)
        {
            if (!_entries.TryGetValue(fingerprint, out CacheEntry? entry))
                return Task.FromResult<(CachedQueryResult, QueryDependencySet)?>(null);

            if (Environment.TickCount64 > entry.ExpiresAtMs)
            {
                RemoveEntryLocked(entry);
                return Task.FromResult<(CachedQueryResult, QueryDependencySet)?>(null);
            }

            if (entry.LruNode is not null)
            {
                _lruList.Remove(entry.LruNode);
                _lruList.AddFirst(entry.LruNode);
            }

            return Task.FromResult<(CachedQueryResult, QueryDependencySet)?>((entry.Result, entry.Deps));
        }
    }

    /// <inheritdoc />
    public void InvalidateEntry(string databaseId, string cacheName, string fingerprint)
    {
        lock (_lock)
        {
            if (_entries.TryGetValue(fingerprint, out CacheEntry? entry))
                RemoveEntryLocked(entry);
        }
    }

    /// <inheritdoc />
    public Task<(QueryCacheStatus Status, QueryCacheBypassReason Reason)> TryPublishAsync(
        CachedQueryResult result,
        CacheGenerationToken generationToken,
        QueryDependencySet? deps = null,
        CancellationToken cancellationToken = default)
    {
        // One snapshot for the whole publish, so a concurrent ApplyOptions cannot give this entry
        // the TTL of one configuration and the caps of another.
        CamusDBOptions options = Volatile.Read(ref this.options);

        // Per-entry row and byte caps — belt-and-suspenders; CachedQueryRunner's _capBreached
        // flag catches these before TryPublishAsync is called in normal usage.
        if (result.Rows.Count > options.QueryResultCacheMaxEntryRows)
            return Task.FromResult((QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.OversizedResult));

        long estimatedBytes = EstimateBytes(result);
        if (estimatedBytes > options.QueryResultCacheMaxEntryBytes)
            return Task.FromResult((QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.OversizedResult));

        int ttlMs = result.HintTtlMs ?? options.QueryResultCacheDefaultTtlMs;

        long now = Environment.TickCount64;
        long expiresAtMs = now + ttlMs;

        // Stamp creation time for age computation in the response envelope.
        result = result with { CreatedAtMs = now };

        var entry = new CacheEntry(
            entryId:    result.ResultFingerprint,
            fingerprint: result.ResultFingerprint,
            cacheName:  result.CacheName,
            databaseId: result.DatabaseId,
            result:     result,
            deps:       deps ?? QueryDependencySet.Empty,
            byteSize:   estimatedBytes,
            expiresAtMs: expiresAtMs);

        bool stored = false;

        bool gateAllowed = PublishGate.TryPublishUnderGeneration(generationToken, () =>
        {
            // The lock of the gate is held, so no watch can end before the entry is in the index that the end evicts.
            entry.SeesEveryWrite = !_hasOtherWriters || PublishGate.AreAllWatched(generationToken);

            lock (_lock)
            {
                // Idempotent: if a concurrent miss already stored this fingerprint, skip.
                if (_entries.ContainsKey(entry.Fingerprint))
                {
                    stored = true; // treat as stored (caller gets Miss = was published)
                    return;
                }

                // Global byte cap: evict LRU until we have room.
                // This eviction path (total bytes exceeded → drain LRU) is not directly
                // tested; only the per-entry byte cap is. A dedicated test that fills the
                // cache past QueryResultCacheMaxBytes and asserts the oldest entry is
                // evicted is still missing.
                while (_totalBytes + entry.ByteSize > options.QueryResultCacheMaxBytes
                       && _lruList.Count > 0)
                {
                    EvictLruLocked();
                }

                // Global entry cap
                while (_entries.Count >= options.QueryResultCacheMaxEntries
                       && _lruList.Count > 0)
                {
                    EvictLruLocked();
                }

                // If caps still exceeded after draining all LRU, bypass
                if (_totalBytes + entry.ByteSize > options.QueryResultCacheMaxBytes)
                    return;
                if (_entries.Count >= options.QueryResultCacheMaxEntries)
                    return;

                InsertEntryLocked(entry);
                stored = true;
            }
        });

        if (stored)
            return Task.FromResult((QueryCacheStatus.Miss, QueryCacheBypassReason.None));

        // Generation fence rejected: a write committed into this keyspace during the query.
        if (!gateAllowed)
            return Task.FromResult((QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.InFlightWrite));

        // Gate allowed but caps still exceeded after LRU drain.
        return Task.FromResult((QueryCacheStatus.EvictedBeforePublish, QueryCacheBypassReason.OversizedResult));
    }

    /// <inheritdoc />
    public void InvalidateByModifiedKeys(
        IReadOnlyCollection<string> keyspaces, IReadOnlyCollection<(string key, KeyValueDurability durability)> modifiedKeys)
    {
        lock (_lock)
        {
            // A node that caches nothing commits writes too. No entry can appear after this check: a publish needs
            // the lock of the gate, and the caller holds it.
            if (_entries.Count == 0)
                return;

            HashSet<string>? stale = null;

            foreach (string keyspace in keyspaces)
                AddAll(_depIndex.FindByKeyspace(keyspace));

            if (_depIndex.HasPoints)
            {
                foreach ((string key, _) in modifiedKeys)
                    AddAll(_depIndex.FindByPoint(key));
            }

            if (stale is null)
                return;

            // After the lookups, because a removal changes the sets that they read.
            foreach (string id in stale)
            {
                if (_entries.TryGetValue(id, out CacheEntry? entry))
                    RemoveEntryLocked(entry);
            }

            void AddAll(IEnumerable<string> entryIds)
            {
                foreach (string id in entryIds)
                    (stale ??= new(StringComparer.Ordinal)).Add(id);
            }
        }
    }

    /// <summary>
    /// Removes each entry that depends on the key of a write and that is older than the write, and returns the number
    /// of entries removed. An entry whose snapshot is at or above the commit time was read after the commit and stays.
    /// An entry with no snapshot is always removed.
    ///
    /// <para>For the writes that a watch reports (<see cref="CacheWatch"/>). A write of this node uses
    /// <see cref="InvalidateByModifiedKeys"/>, which needs no time: no entry can be newer than a commit that is still
    /// under the lock of the gate.</para>
    /// </summary>
    internal int InvalidateOlderThan(List<WatchedWrite> writes)
    {
        lock (_lock)
        {
            int before = _entries.Count;

            if (before == 0)
                return 0;

            HashSet<string> dependents = new(StringComparer.Ordinal);
            List<CacheEntry> stale = [];

            // The keys of one statement come in runs of one bucket. All the writes of a run are one write at the
            // highest of their times, as far as the entries with a range on the bucket are concerned.
            string bucket = "";
            HLCTimestamp bucketTime = HLCTimestamp.Zero;

            foreach (WatchedWrite write in writes)
            {
                if (IsInBucket(write.Key, bucket))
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

    private static bool IsInBucket(string key, string bucket) =>
        bucket.Length > 0 && key.Length > bucket.Length && key[bucket.Length] == '/' && key.StartsWith(bucket, StringComparison.Ordinal);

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

            foreach ((string databaseId, HashSet<string> entries) in _byDatabaseId)
            {
                if (entries.Count > 0)
                    keyspaces.Add(MetaKeys.CacheEvictionKeyPrefix(databaseId));
            }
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
        string compositeKey = entry.DatabaseId + ":" + entry.CacheName;
        if (_byCacheName.TryGetValue(compositeKey, out HashSet<string>? byName))
            byName.Remove(entry.Fingerprint);

        if (_byDatabaseId.TryGetValue(entry.DatabaseId, out HashSet<string>? byDb))
            byDb.Remove(entry.Fingerprint);

        // Dep index
        _depIndex.Remove(entry.EntryId, entry.Deps, entry.DatabaseId);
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
    /// Removes all entries whose TTL has elapsed, then closes the watches that no entry needs. Called by the
    /// background timer and may be called manually in tests.
    /// </summary>
    public void Sweep()
    {
        long now = Environment.TickCount64;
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
        }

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
            ColumnType.Array     => 32 + (v.ArrayValues?.Count ?? 0) * 32,
            _                    => 32,
        };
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
    internal static string ExtractKeyspaceBucket(string key)
    {
        int group = key.IndexOf(KvKeyBuilder.GroupSeparator);
        if (group < 0 || group + 1 >= key.Length)
            return "";

        char segment = key[group + 1];

        if (segment == 'r')
        {
            // Row key: "{dbId}:{tableId}|r/{rowIdHex24}"
            // Bucket is everything up to and including "|r" (the slash is NOT part of the bucket).
            int slashPos = key.IndexOf('/', group + 2);
            return slashPos >= 0 ? key[..slashPos] : key[..(group + 2)];
        }

        if (segment == 'i')
        {
            // Index key: "{dbId}:{tableId}|i:{indexId}/{encodedKey}"
            // There is a colon immediately after "|i", then the indexId, then "/".
            // Bucket = "{dbId}:{tableId}|i:{indexId}" — up to but not including the first "/".
            int colonAfterI = group + 2;   // points at ':' before indexId
            if (colonAfterI >= key.Length || key[colonAfterI] != ':') return "";

            int slashAfterIndexId = key.IndexOf('/', colonAfterI + 1);
            return slashAfterIndexId >= 0 ? key[..slashAfterIndexId] : key;
        }

        return "";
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
        long byteSize = EstimateBytes(result);
        long expiresAtMs = Environment.TickCount64 + ttlMs;

        var entry = new CacheEntry(
            entryId:     result.ResultFingerprint,
            fingerprint: result.ResultFingerprint,
            cacheName:   result.CacheName,
            databaseId:  result.DatabaseId,
            result:      result,
            deps:        deps,
            byteSize:    byteSize,
            expiresAtMs: expiresAtMs);

        lock (_lock)
        {
            if (_entries.ContainsKey(entry.Fingerprint))
                return;

            entry.LruNode = _lruList.AddFirst(entry.Fingerprint);
            _entries[entry.Fingerprint] = entry;
            _totalBytes += byteSize;

            if (!_byCacheName.TryGetValue(entry.CacheName, out HashSet<string>? byName))
                _byCacheName[entry.CacheName] = byName = [];
            byName.Add(entry.Fingerprint);

            if (!_byDatabaseId.TryGetValue(entry.DatabaseId, out HashSet<string>? byDb))
                _byDatabaseId[entry.DatabaseId] = byDb = [];
            byDb.Add(entry.Fingerprint);
        }
    }

    // ──────────────────────────────────────────────────────────────────────────
    // Single-flight
    // ──────────────────────────────────────────────────────────────────────────

    /// <inheritdoc />
    public SingleFlightSlot EnterSingleFlight(string fingerprint)
    {
        lock (_lock)
        {
            if (!_inFlight.TryGetValue(fingerprint, out Flight? flight))
                return BeginFlightLocked(fingerprint);

            flight.Waiters++;
            return new SingleFlightSlot(fingerprint, isOwner: false, flight.Completion);
        }
    }

    /// <inheritdoc />
    public SingleFlightSlot TakeOverSingleFlight(SingleFlightSlot waiter)
    {
        lock (_lock)
            return IsCurrentLocked(waiter) ? BeginFlightLocked(waiter.Fingerprint) : waiter;
    }

    /// <inheritdoc />
    public void ExitSingleFlight(SingleFlightSlot slot, bool published)
    {
        if (!slot.IsOwner)
            return;

        lock (_lock)
        {
            if (IsCurrentLocked(slot))
                _inFlight.Remove(slot.Fingerprint);
        }

        // Signalled outside the lock. The continuations run asynchronously, so they cannot enter _lock
        // on this thread.
        slot.Completion.TrySetResult(published);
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
