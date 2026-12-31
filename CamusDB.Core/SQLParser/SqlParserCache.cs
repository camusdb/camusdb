
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.SQLParser;

/// <summary>
/// A single entry in the SQL parser AST cache.
/// </summary>
/// <remarks>
/// A hit writes <see cref="ExpirationTicks"/> and the flag of <see cref="MarkUsed"/> with no lock. The two links
/// belong to <see cref="ParsedSqlRing"/> and change under the lock of the cache. The other members do not change.
/// </remarks>
internal sealed class ParsedSqlCacheEntry
{
    // Set by a hit, cleared by the hand of the ring. A hit that the hand overwrites costs the entry one turn.
    private bool _used;

    /// <summary>The key of the entry in the dictionary, so that the ring can remove an entry it selects.</summary>
    public string Sql { get; }

    public NodeAst Ast { get; }

    /// <summary>
    /// Estimated bytes this entry retains — the AST, its literal strings and the SQL text used as
    /// the key. Stored on the entry so a removal can decrement the running total without deriving
    /// the estimate a second time, and so the total stays consistent if the estimate changes.
    /// </summary>
    public long EstimatedBytes { get; }

    /// <summary>
    /// Absolute expiry expressed as <see cref="Environment.TickCount64"/> milliseconds.
    /// A monotonic source avoids wall-clock adjustment surprises.
    /// </summary>
    public long ExpirationTicks { get; set; }

    internal ParsedSqlCacheEntry? Next { get; set; }

    internal ParsedSqlCacheEntry? Previous { get; set; }

    public ParsedSqlCacheEntry(string sql, NodeAst ast, long expirationTicks, long estimatedBytes)
    {
        Sql = sql;
        Ast = ast;
        ExpirationTicks = expirationTicks;
        EstimatedBytes = estimatedBytes;
    }

    /// <summary>Tells the hand of the ring to pass this entry one time.</summary>
    public void MarkUsed()
    {
        if (!_used)
            _used = true;
    }

    /// <summary>Whether a lookup used the entry since the last call. Clears the flag.</summary>
    public bool TakeUsed()
    {
        bool used = _used;
        _used = false;
        return used;
    }
}

/// <summary>
/// Per-<see cref="CommandsExecutor.CommandExecutor"/> cache of parsed SQL ASTs, keyed by the
/// exact SQL string.
/// </summary>
/// <remarks>
/// Entries use a sliding TTL: each cache hit extends <see cref="ParsedSqlCacheEntry.ExpirationTicks"/>
/// by the configured TTL, so a statement in use does not expire. It can still leave a cache that is full.
/// <para>
/// Thread safety: a lookup reads the dictionary and takes no lock. Each change of the set of entries runs under
/// <see cref="_ringLock"/>, so the dictionary and the <see cref="ParsedSqlRing"/> always hold the same entries.
/// Two threads can parse the same new text at the same time. The first one to store it wins, and both trees
/// are structurally equal. No lock is held during a parse.
/// </para>
/// <para>
/// Caching is correct because a <see cref="NodeAst"/> returned by
/// <see cref="SQLParserProcessor.Parse(string)"/> is immutable after it is returned — see the invariant
/// documented on <see cref="NodeAst"/> and <see cref="SQLParserProcessor"/>.
/// </para>
/// <para>
/// <b>Bounds:</b> the cache has a limit on its entries and a limit on its estimated bytes. A new statement
/// always gets an entry: the cache evicts others until the new one fits, in the order of
/// <see cref="ParsedSqlRing"/>. A refusal would cost more than the eviction. One request looks up the same text
/// two to four times (the transport reads the root node type, then the engine parses the text to run it), and
/// only a cached entry makes the repeats free. A flood of unique ad-hoc SQL would also keep a new statement
/// that repeats out of the cache until old entries expire. The one statement that gets no entry is one that is
/// larger than the whole byte limit. <see cref="Retune"/> changes the limits at runtime.
/// </para>
/// <para>
/// <b>Lifecycle:</b> the background sweep task starts lazily on the first <see cref="Store"/>
/// call and is stopped cleanly via <see cref="DisposeAsync"/>, which is called from
/// <see cref="CommandsExecutor.CommandExecutor.DisposeAsync"/>.
/// </para>
/// </remarks>
public sealed class SqlParserCache : IAsyncDisposable
{
    private readonly ConcurrentDictionary<string, ParsedSqlCacheEntry> _cache = new();

    // Not readonly: Retune swaps these at runtime. _ttlMs is read/written via Volatile so a torn
    // read of the 64-bit value is impossible on 32-bit runtimes. The two limits are guarded by _ringLock.
    private long _ttlMs;
    private volatile int _sweepSeconds;
    private int _maxEntries;
    private long _maxBytes;

    // The entries of _cache again, in eviction order, with their count and their bytes. Guarded by _ringLock.
    private readonly ParsedSqlRing _ring = new();
    private readonly Lock _ringLock = new();

    private readonly ILogger? _logger;

    // Background sweeper state — one per instance, started lazily on first Store() call.
    private CancellationTokenSource? _sweepCts;
    private Task? _sweepTask;
    private readonly Lock _sweepLock = new();

    // ── Observable counters ────────────────────────────────────────────────────

    private long _hits;
    private long _misses;
    private long _evictions;

    // Counters as of the last line the sweep loop logged, so an idle cache stops repeating itself.
    // Touched only by the single sweep task, hence no synchronization.
    private long _loggedHits = -1;
    private long _loggedMisses = -1;
    private long _loggedEvictions = -1;
    private int _loggedCount = -1;

    public long Hits => Interlocked.Read(ref _hits);
    public long Misses => Interlocked.Read(ref _misses);
    public long Evictions => Interlocked.Read(ref _evictions);

    /// <summary>Number of entries in the cache, with the expired ones that no lookup and no sweep removed yet.</summary>
    public int Count
    {
        get
        {
            lock (_ringLock)
                return _ring.Count;
        }
    }

    /// <summary>
    /// Estimated bytes the entries retain. Approximate: see <see cref="EstimatedBytesPerSqlChar"/> for how
    /// an entry's cost is derived and why it is an estimate rather than a measurement.
    /// </summary>
    public long ApproxBytes
    {
        get
        {
            lock (_ringLock)
                return _ring.Bytes;
        }
    }

    /// <summary>
    /// The entries that a lookup can find. Test-only: a test compares them with <see cref="Count"/> and
    /// <see cref="ApproxBytes"/>, which come from the ring.
    /// </summary>
    internal ICollection<ParsedSqlCacheEntry> Entries => _cache.Values;

    /// <summary>
    /// Multiplier from SQL text length to retained bytes. A parsed statement retains far more than
    /// its text: one <see cref="NodeAst"/> per token with nine child references, plus a string per
    /// literal, plus the text itself as the dictionary key.
    ///
    /// <para>Derived on 2026-09-15 by filling a cache with unique INSERT statements and reading the
    /// managed heap. Before this bound existed, 2,048 statements of 500 rows each held about
    /// 1,348 MiB; with a 64 MiB budget the same load holds about 79 MiB. The per-entry ratio implied
    /// by those two runs differs (about 20x and about 40x), because a whole-heap delta also counts
    /// transient garbage, and that noise is a larger share once few entries survive. So treat 32 as
    /// an order-of-magnitude constant: the budget is a bound on growth, not an accounting of bytes,
    /// and the heap will sit somewhat above it rather than below.</para>
    /// </summary>
    private const long EstimatedBytesPerSqlChar = 32;

    /// <summary>Estimated retained bytes for a statement of this text length.</summary>
    private static long EstimateBytes(string sql) => (long)sql.Length * EstimatedBytesPerSqlChar;

    /// <summary>Volatile view of the sliding TTL so a concurrent <see cref="Retune"/> is never torn.</summary>
    private long TtlMs => Volatile.Read(ref _ttlMs);

    /// <summary>
    /// Returns <see langword="true"/> when the cache is active (TTL &gt; 0).
    /// When <see langword="false"/> every <see cref="TryGet"/> returns a miss and every
    /// <see cref="Store"/> is a no-op; parsing behaviour is identical to pre-cache.
    /// </summary>
    public bool IsEnabled => TtlMs > 0;

    // ── Construction ───────────────────────────────────────────────────────────

    /// <summary>
    /// Creates a new cache instance.
    /// </summary>
    /// <param name="logger">
    /// Optional logger; receives a <c>Debug</c> line after a sweep whose counters differ from the
    /// previously logged ones, so an idle cache does not repeat an identical line every interval.
    /// </param>
    /// <param name="ttlSeconds">
    /// Sliding TTL in seconds. <c>0</c> or negative disables the cache entirely (every parse
    /// re-lexes from scratch). Maps to <see cref="CamusDBOptions.SqlParserCacheTtlSeconds"/>.
    /// </param>
    /// <param name="maxEntries">
    /// Maximum entries the cache may hold. <c>0</c> = unbounded.
    /// Maps to <see cref="CamusDBOptions.SqlParserCacheMaxEntries"/>.
    /// </param>
    /// <param name="sweepSeconds">
    /// Interval between background eviction sweeps in seconds; 60 if &lt;= 0.
    /// Maps to <see cref="CamusDBOptions.SqlParserCacheSweepSeconds"/>.
    /// </param>
    /// <param name="maxBytes">
    /// Maximum estimated bytes the entries may retain. <c>0</c> = unbounded.
    /// Maps to <see cref="CamusDBOptions.SqlParserCacheMaxBytes"/>.
    /// </param>
    public SqlParserCache(ILogger? logger, int ttlSeconds, int maxEntries, int sweepSeconds, long maxBytes = 0)
    {
        _logger = logger;
        _ttlMs = (long)ttlSeconds * 1000;
        _maxEntries = maxEntries;
        _sweepSeconds = sweepSeconds > 0 ? sweepSeconds : 60;
        _maxBytes = maxBytes;
    }

    /// <summary>
    /// Applies a newly published configuration to a live cache: swaps the TTL, the two limits and the sweep
    /// cadence, then evicts until the entries fit the new limits, in the order of <see cref="ParsedSqlRing"/>.
    /// The sweep loop reads <c>_sweepSeconds</c> at the top of each iteration, so a new cadence takes effect
    /// after the currently running delay elapses. This method starts no sweeper, so a disposed cache stays
    /// without one.
    /// </summary>
    internal void Retune(int ttlSeconds, int maxEntries, int sweepSeconds, long maxBytes)
    {
        Volatile.Write(ref _ttlMs, (long)ttlSeconds * 1000);
        _sweepSeconds = sweepSeconds > 0 ? sweepSeconds : 60;

        lock (_ringLock)
        {
            _maxEntries = maxEntries;
            _maxBytes = maxBytes;
            MakeRoomFor(entries: 0, bytes: 0);
        }
    }

    // ── Lookup ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Tries to retrieve a live (non-expired) cached AST for <paramref name="sql"/>.
    /// On a hit the entry's expiration is slid forward by the configured TTL.
    /// Always returns <see langword="false"/> when the cache is disabled.
    /// </summary>
    public bool TryGet(string sql, out NodeAst? ast)
    {
        long ttlMs = TtlMs;
        if (ttlMs <= 0)
        {
            ast = null;
            Interlocked.Increment(ref _misses);
            return false;
        }

        if (_cache.TryGetValue(sql, out ParsedSqlCacheEntry? entry))
        {
            long now = Environment.TickCount64;
            if (entry.ExpirationTicks >= now)
            {
                entry.ExpirationTicks = now + ttlMs;
                entry.MarkUsed();
                ast = entry.Ast;
                Interlocked.Increment(ref _hits);
                return true;
            }

            // Expired — remove it now, so that the store after the parse adds a new entry.
            RemoveExpired(entry);
        }

        ast = null;
        Interlocked.Increment(ref _misses);
        return false;
    }

    // ── Insert ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Inserts a successfully-parsed AST into the cache using the configured TTL, and evicts other entries
    /// when the cache is full. No-op when the cache is disabled, or when the statement alone is larger than
    /// the byte limit.
    /// </summary>
    public void Store(string sql, NodeAst ast) => Store(sql, ast, TtlMs);

    /// <summary>
    /// Inserts a successfully-parsed AST with an explicit TTL in milliseconds.
    /// Intended for tests that need precise expiry control; production code uses
    /// <see cref="Store(string, NodeAst)"/>.
    /// </summary>
    public void Store(string sql, NodeAst ast, long ttlMs)
    {
        if (ttlMs <= 0)
            return;  // disabled — no-op

        long cost = EstimateBytes(sql);
        long expiresAt = Environment.TickCount64 + ttlMs;
        ParsedSqlCacheEntry entry = new(sql, ast, expiresAt, cost);

        lock (_ringLock)
        {
            if (_maxBytes > 0 && cost > _maxBytes)
                return;  // no eviction can make it fit

            if (_cache.TryAdd(sql, entry))
            {
                // The entry joins the ring after the evictions, so the hand cannot select it.
                MakeRoomFor(entries: 1, cost);
                _ring.Add(entry);
            }
            else if (_cache.TryGetValue(sql, out ParsedSqlCacheEntry? existing))
            {
                // Another thread stored the same text first. This is a second use of it.
                existing.ExpirationTicks = expiresAt;
                existing.MarkUsed();
            }
        }

        EnsureSweepRunning();
    }

    /// <summary>
    /// Evicts entries until <paramref name="entries"/> more entries with <paramref name="bytes"/> more bytes fit
    /// inside both limits. The caller holds <see cref="_ringLock"/>.
    /// </summary>
    private void MakeRoomFor(int entries, long bytes)
    {
        while ((_maxEntries > 0 && _ring.Count + entries > _maxEntries) || (_maxBytes > 0 && _ring.Bytes + bytes > _maxBytes))
        {
            if (_ring.NextVictim() is not { } victim)
                return;

            RemoveEntry(victim);
        }
    }

    /// <summary>
    /// Removes an entry that expired. A thread that found the entry can come here late: another thread can have
    /// replaced it or extended its life since. The check runs again under the lock, so neither is lost.
    /// </summary>
    internal void RemoveExpired(ParsedSqlCacheEntry entry)
    {
        lock (_ringLock)
        {
            if (entry.ExpirationTicks < Environment.TickCount64)
                RemoveEntry(entry);
        }
    }

    /// <summary>
    /// Removes an entry from the dictionary and from the ring, and counts an eviction. It does nothing when the
    /// dictionary holds another entry under the same text, or none. The caller holds <see cref="_ringLock"/>.
    /// </summary>
    private void RemoveEntry(ParsedSqlCacheEntry entry)
    {
        if (!_cache.TryRemove(KeyValuePair.Create(entry.Sql, entry)))
            return;

        _ring.Remove(entry);
        Interlocked.Increment(ref _evictions);
    }

    // ── Background sweeper ─────────────────────────────────────────────────────

    private void EnsureSweepRunning()
    {
        if (_sweepTask is not null)
            return;

        lock (_sweepLock)
        {
            if (_sweepTask is not null)
                return;

            CancellationTokenSource cts = new();
            _sweepCts = cts;
            CancellationToken token = cts.Token;   // extract struct while cts is alive
            _sweepTask = Task.Run(() => SweepLoopAsync(token));
        }
    }

    private async Task SweepLoopAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(_sweepSeconds), ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            Sweep();

            if (_logger is not null)
                LogSweepIfChanged();
        }
    }

    /// <summary>
    /// Emits the sweep line only when a counter moved since the last one emitted.
    /// </summary>
    /// <remarks>
    /// The counters are cumulative, so an unchanged tuple means no lookup, insert or eviction
    /// happened during the whole interval — a line that says nothing but repeats forever on an
    /// idle server, drowning the debug log. Suppressing the repeats keeps every line meaningful:
    /// a line appearing at all now means the cache saw traffic since the previous one.
    /// </remarks>
    private void LogSweepIfChanged()
    {
        int count = Count;
        long hits = Hits, misses = Misses, evictions = Evictions;

        if (count == _loggedCount && hits == _loggedHits && misses == _loggedMisses && evictions == _loggedEvictions)
            return;

        _loggedCount = count;
        _loggedHits = hits;
        _loggedMisses = misses;
        _loggedEvictions = evictions;

        Log.LogParserCacheSweep(_logger!, count, hits, misses, evictions);
    }

    /// <summary>
    /// Removes all entries whose <see cref="ParsedSqlCacheEntry.ExpirationTicks"/> is in the past.
    /// Called by the background sweeper; also exposed for tests.
    /// </summary>
    public void Sweep()
    {
        long now = Environment.TickCount64;

        foreach (KeyValuePair<string, ParsedSqlCacheEntry> pair in _cache)
        {
            if (pair.Value.ExpirationTicks < now)
                RemoveExpired(pair.Value);
        }
    }

    // ── Lifecycle ──────────────────────────────────────────────────────────────

    /// <summary>
    /// Stops the background sweep task and waits for it to exit cleanly.
    /// Called automatically by <see cref="DisposeAsync"/>.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        Task? task;
        CancellationTokenSource? cts;

        lock (_sweepLock)
        {
            task = _sweepTask;
            cts = _sweepCts;
            _sweepTask = null;
            _sweepCts = null;
        }

        if (cts is not null)
            await cts.CancelAsync().ConfigureAwait(false);

        if (task is not null)
        {
            try { await task.ConfigureAwait(false); }
            catch (OperationCanceledException) { }
        }

        // Dispose only after the task has exited — the task's lambda captures the CTS token struct,
        // but the CTS itself must outlive the task to avoid ObjectDisposedException on finalisation.
        cts?.Dispose();
    }

    /// <summary>
    /// Removes all entries and resets counters. Useful for deterministic test setup.
    /// Does not stop the background sweeper.
    /// </summary>
    public void Clear()
    {
        lock (_ringLock)
        {
            _cache.Clear();
            _ring.Clear();
        }

        Interlocked.Exchange(ref _hits, 0);
        Interlocked.Exchange(ref _misses, 0);
        Interlocked.Exchange(ref _evictions, 0);
    }
}
