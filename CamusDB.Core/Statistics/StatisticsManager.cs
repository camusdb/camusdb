
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Linq;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Statistics;

/// <summary>
/// Manages lightweight advisory table statistics.
///
/// Row count per table.
/// Per-index entry counts and per-column (indexed columns only) running min/max.
///
/// Per-column values are keyed by column id (<see cref="StatisticsColumnKeys"/>), and callers pass
/// column names: each public method translates a name with the layout of the table descriptor it gets.
///
/// All values are best-effort estimates — the planner uses them as hints and never relies
/// on them for correctness.
///
/// Thread-safety:
///   <see cref="Entry.RowCount"/> and <see cref="Entry.IndexEntries"/> values are updated
///   with <see cref="Interlocked"/> operations.
///   <see cref="Entry.ColumnStats"/> is protected by <see cref="Entry.ColumnStatsLock"/>
///   (read-modify-write on struct fields requires a lock).
///   Flushes are fire-and-forget; at most one runs per table at a time.
///
/// Key layout in Kahuna: <c>{dbId}:stats:{tableId}</c> where <c>dbId</c> is
/// <see cref="CamusDB.Core.CommandsExecutor.Models.DatabaseDescriptor.Id"/> — the opaque
/// identifier, not the user-facing name, so keys are stable across future renames.
/// </summary>
public sealed class StatisticsManager
{
    // Holds the mutable in-memory snapshot for one table.
    private sealed class Entry
    {
        // Semantics depend on Loaded:
        //   Loaded=false: accumulated DML delta since entry creation (pending base merge).
        //   Loaded=true:  absolute count (base + all deltas applied so far).
        public long RowCount;

        // true once the Kahuna base has been merged into RowCount.
        public bool Loaded;

        // Serializes the Kahuna base load for this table. A concurrent caller waits for the
        // in-flight load instead of returning early: returning while Loaded is still false would
        // let the caller mutate and flush an entry whose base has not been merged yet, and
        // FlushInternalAsync silently drops writes for a not-yet-loaded entry.
        public readonly SemaphoreSlim LoadLock = new(1, 1);

        // Environment.TickCount64 of the last completed flush. 0 = never flushed.
        public long LastFlushTicks;

        // 1 while a flush cycle owns this table; 0 otherwise.
        public int FlushPending;

        // The last background load started for this entry, with its start time (see StartLoadIfDue).
        // Rate-limits load retries: without it, a persistently failing Kahuna load (all attempts
        // serialized on LoadLock) becomes a per-query task storm. A caller that waits for the load
        // joins this one instead of starting another. Written under LoadStartLock.
        public volatile LoadAttempt? LastLoadAttempt;

        // Elects the one caller that starts the next background load.
        public readonly object LoadStartLock = new();

        // Per-index entry counts. Same Loaded/delta semantics as RowCount.
        // Key = index name; value = entry count (or pending delta if !Loaded).
        public readonly ConcurrentDictionary<string, long> IndexEntries = new(StringComparer.Ordinal);

        // Per-column min/max. Only indexed columns are tracked.
        // Key = column key (StatisticsColumnKeys: the column id, so a rename keeps it); value = running min/max.
        public readonly Dictionary<string, ColumnMinMax> ColumnStats = new(StringComparer.Ordinal);
        public readonly object ColumnStatsLock = new();

        // Per-column equi-depth histograms. Set wholesale by ANALYZE; not maintained
        // incrementally. Protected by ColumnStatsLock (same lock as ColumnStats for simplicity).
        public Dictionary<string, ColumnHistogram>? Histograms;

        // Per-column NDV and per-key-tuple NDV. Set wholesale by ANALYZE.
        // Protected by ColumnStatsLock.
        public Dictionary<string, long>? ColumnNdv;
        public Dictionary<string, long>? KeyNdv;

        // Per-column NULL share. Set wholesale by ANALYZE. Protected by ColumnStatsLock.
        public Dictionary<string, double>? ColumnNullFraction;

        // Row mutations (insert/update/delete) accumulated since the last completed ANALYZE.
        // Updated with Interlocked; drives auto-analyze staleness. Same Loaded/delta merge
        // semantics as RowCount: pre-load increments are added to the persisted base on load.
        public long MutationsSinceAnalyze;

        // HLC timestamp the last successful ANALYZE read (advisory). Guarded by ColumnStatsLock.
        public Kommander.Time.HLCTimestamp LastAnalyzedAt;

        // Generation of the last histogram/NDV publish on this node (see GetAnalyzeGeneration).
        public long AnalyzeGeneration;

        // Set when the table is dropped: fences a background flush already holding this entry
        // reference so it cannot re-create the persisted stats key after the drop deleted it.
        public volatile bool Dropped;

        // The relation's ContentsGeneration when this entry was loaded — i.e. which physical
        // contents these counters describe. Stamped into every flush and compared against the live
        // relation, so a blob written for a generation that has since been replaced is ignored
        // rather than believed.
        public long ContentsGeneration;

        // Serializes flushes for this entry so the delta baselines below have a single writer.
        public readonly SemaphoreSlim FlushLock = new(1, 1);

        // Counter values already reflected in the persisted blob as of the last successful load
        // or flush BY THIS NODE. The difference between the live counters and these baselines is
        // this node's unflushed local delta — the only part a flush may add to the persisted
        // value. Writing the absolute local view instead would last-writer-wins clobber deltas
        // flushed by other nodes tracking DML on the same table. Guarded by FlushLock.
        public long FlushedRowCount;
        public long FlushedMutations;
        public Dictionary<string, long> FlushedIndexEntries = new(StringComparer.Ordinal);

        // 1 after an ANALYZE publish: the next flush writes this node's absolute view instead of
        // delta-merging, because the scan already reconciled the true counts (and the correction
        // arithmetic in PublishAsync preserved concurrent DML). Consumed with Interlocked.
        public int ForceAbsoluteFlush;
    }

    /// <summary>
    /// Process-wide counter backing <see cref="Entry.AnalyzeGeneration"/>. Global (static) so a
    /// generation value can never repeat after an entry is evicted and rebuilt — a per-entry
    /// counter restarting at zero could coincidentally match a stale cached value.
    /// </summary>
    private static long globalAnalyzeGeneration;

    private readonly ConcurrentDictionary<string, Entry> _cache = new(StringComparer.Ordinal);

    private readonly ILogger<ICamusDB> _logger;

    public StatisticsManager(ILogger<ICamusDB> logger)
    {
        _logger = logger;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Public query API
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Returns this node's generation of the last statistics change for <paramref name="table"/>:
    /// a histogram/NDV publish, or the completion of the background load of the persisted blob
    /// (0 when neither happened on this node). The plan cache includes this value in its
    /// dependency fingerprint so that an ANALYZE — and the arrival of a table's first real row
    /// estimate — invalidates cached access-path and join-shape decisions; without it, the first
    /// plan per query shape would be frozen forever regardless of stats refreshes. Per-node by
    /// design: caches and stats entries are both node-local.
    /// </summary>
    public long GetAnalyzeGeneration(DatabaseDescriptor database, TableDescriptor table)
    {
        return _cache.TryGetValue(CacheKey(database.Id, table.Id), out Entry? entry)
            ? Volatile.Read(ref entry.AnalyzeGeneration)
            : 0;
    }

    /// <summary>
    /// True once this table carries column statistics produced by a real ANALYZE — histograms
    /// published in-process or loaded from the persisted blob, or a recorded analyze timestamp.
    /// Cost-based access-path selection keys off this rather than the DML-maintained row count:
    /// a bare row count engages the cost model with fixed fallback selectivities, which is enough
    /// to wrongly abandon a correct index or covered path on small, never-analyzed tables (and
    /// auto-analyze staleness thresholds mean a small table may never earn histograms at all).
    /// Returns false while the load of the persisted statistics is still pending. The first open of a
    /// table waits for that load (<see cref="WaitForLoadAsync"/>), so this happens only when the load
    /// ran past the wait or failed; the caller's preceding <see cref="GetRowCountEstimate"/> call then
    /// starts the load again, and the answer converges.
    /// </summary>
    public bool HasAnalyzedStatistics(DatabaseDescriptor database, TableDescriptor table)
    {
        if (!_cache.TryGetValue(CacheKey(database.Id, table.Id), out Entry? entry))
            return false;

        lock (entry.ColumnStatsLock)
            return entry.Histograms is { Count: > 0 } || !entry.LastAnalyzedAt.IsNull();
    }

    // Minimum interval between the starts of two background loads for one table. It guards against
    // retry storms; a successful load makes the check moot (Loaded=true).
    private const int LoadRetryBackoffMs = 1_000;

    /// <summary>A background load of one table's persisted statistics and the time it started.</summary>
    private sealed record LoadAttempt(Task Load, long StartedTicks);

    /// <summary>
    /// Returns the estimated row count, or null while this node has not loaded the table's persisted
    /// statistics. A null answer starts a background load (<see cref="StartLoadIfDue"/>). The first
    /// open of a table waits for that load (<see cref="WaitForLoadAsync"/>), so the planner gets null
    /// only when the load ran past the wait or failed.
    /// </summary>
    public long? GetRowCountEstimate(DatabaseDescriptor database, TableDescriptor table)
    {
        string key = CacheKey(database.Id, table.Id);
        Entry entry = _cache.GetOrAdd(key, _ => new Entry());

        if (entry.Loaded)
            return entry.RowCount >= 0 ? entry.RowCount : null;

        _ = StartLoadIfDue(entry, database, table);

        return null;
    }

    /// <summary>
    /// Starts the load of the persisted statistics of <paramref name="table"/> on this node and waits
    /// for it, for at most <paramref name="limit"/> counted from the start of the load. Returns true
    /// when the statistics are loaded on return.
    ///
    /// <para>The first open of a table calls this, so the first plan after a restart uses the
    /// persisted statistics instead of the planner's defaults. The wait is bounded because the load is
    /// a Kahuna read that can be slow or fail: the caller then plans with the defaults, and the load
    /// goes on in the background. When it ends it bumps <see cref="GetAnalyzeGeneration"/>, which
    /// drops the plans cached without the statistics.</para>
    ///
    /// <para>The limit counts from the start of the load, so callers that join a slow load wait for
    /// what is left of the limit, and none waits once the limit has passed. A load that failed is not
    /// started again within <see cref="LoadRetryBackoffMs"/>, and a caller in that window does not
    /// wait.</para>
    /// </summary>
    public async ValueTask<bool> WaitForLoadAsync(DatabaseDescriptor database, TableDescriptor table, TimeSpan limit)
    {
        Entry entry = _cache.GetOrAdd(CacheKey(database.Id, table.Id), static _ => new Entry());

        if (entry.Loaded)
            return true;

        if (StartLoadIfDue(entry, database, table) is not { Load.IsCompleted: false } attempt)
            return entry.Loaded;

        long remainingMs = (long)limit.TotalMilliseconds - (Environment.TickCount64 - attempt.StartedTicks);
        if (remainingMs <= 0)
            return entry.Loaded;

        using CancellationTokenSource timeout = new();
        Task delay = Task.Delay(TimeSpan.FromMilliseconds(remainingMs), timeout.Token);

        // The load task does not fault (EnsureLoadedAsync logs and swallows a failure), and the delay is
        // never awaited, so neither can throw here.
        if (await Task.WhenAny(attempt.Load, delay).ConfigureAwait(false) == attempt.Load)
            timeout.Cancel();

        return entry.Loaded;
    }

    /// <summary>
    /// Starts a background load of the persisted statistics of <paramref name="table"/>, unless the
    /// entry is loaded, a load is running, or the last load started less than
    /// <see cref="LoadRetryBackoffMs"/> ago. Returns the load that is running or was just started, the
    /// last finished load while the retry interval runs, or null when the entry is loaded.
    ///
    /// <para>Every path that starts a background load comes through here. Each planner call on an
    /// unloaded table does, so a load started on every call would pile up tasks serialized on the
    /// entry's <see cref="Entry.LoadLock"/>, a per-query storm when the load keeps failing. The checks
    /// run first without the lock, so a running load or a failed one inside its retry interval costs
    /// no lock; the lock elects one caller to start the next load.</para>
    /// </summary>
    private LoadAttempt? StartLoadIfDue(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        if (entry.Loaded)
            return null;

        LoadAttempt? last = entry.LastLoadAttempt;
        if (last is not null && !IsLoadDue(last, Environment.TickCount64))
            return last;

        lock (entry.LoadStartLock)
        {
            if (entry.Loaded)
                return null;

            long now = Environment.TickCount64;
            last = entry.LastLoadAttempt;
            if (last is not null && !IsLoadDue(last, now))
                return last;

            LoadAttempt attempt = new(Task.Run(() => LoadAndCacheAsync(database, table)), now);
            entry.LastLoadAttempt = attempt;
            return attempt;
        }

        static bool IsLoadDue(LoadAttempt last, long now) =>
            last.Load.IsCompleted && now - last.StartedTicks >= LoadRetryBackoffMs;
    }

    /// <summary>
    /// Returns the estimated entry count for <paramref name="indexName"/> in <paramref name="table"/>,
    /// or null if no statistics have been collected yet.
    /// </summary>
    public long? GetIndexEntryCount(DatabaseDescriptor database, TableDescriptor table, string indexName)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        return entry.IndexEntries.TryGetValue(indexName, out long count) && count >= 0 ? count : null;
    }

    /// <summary>
    /// Returns the persisted min/max bounds for <paramref name="columnName"/> in <paramref name="table"/>,
    /// or null if no statistics have been observed for that column.
    /// </summary>
    public ColumnMinMax? GetColumnMinMax(DatabaseDescriptor database, TableDescriptor table, string columnName)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        if (StatisticsColumnKeys.KeyOf(table.Schema.Columns, columnName) is not { } columnKey)
            return null;

        lock (entry.ColumnStatsLock)
        {
            return entry.ColumnStats.GetValueOrDefault(columnKey);
        }
    }

    /// <summary>
    /// Returns the equi-depth histogram for <paramref name="columnName"/>, or null if no
    /// <c>ANALYZE</c> has been run for that column yet.
    /// </summary>
    public ColumnHistogram? GetColumnHistogram(DatabaseDescriptor database, TableDescriptor table, string columnName)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        if (StatisticsColumnKeys.KeyOf(table.Schema.Columns, columnName) is not { } columnKey)
            return null;

        lock (entry.ColumnStatsLock)
        {
            return entry.Histograms is not null &&
                   entry.Histograms.TryGetValue(columnKey, out ColumnHistogram? h) ? h : null;
        }
    }

    /// <summary>
    /// Returns the canonical column-tuple signature used as a key in <see cref="GetKeyNdv"/>.
    /// </summary>
    public static string KeyTupleSignature(IReadOnlyList<string> columns)
    {
        foreach (string col in columns)
        {
            if (col.Contains(',', StringComparison.Ordinal))
                throw new ArgumentException(
                    $"Column name '{col}' contains the key-tuple delimiter ',' — cannot build an unambiguous signature.",
                    nameof(columns));
        }
        
        return string.Join(",", columns);
    }

    /// <summary>
    /// Returns the approximate distinct-value count for <paramref name="columnName"/>, or null
    /// if <c>ANALYZE</c> has not been run for that column yet.
    /// </summary>
    public long? GetColumnNdv(DatabaseDescriptor database, TableDescriptor table, string columnName)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        if (StatisticsColumnKeys.KeyOf(table.Schema.Columns, columnName) is not { } columnKey)
            return null;

        lock (entry.ColumnStatsLock)
        {
            return entry.ColumnNdv is not null &&
                   entry.ColumnNdv.TryGetValue(columnKey, out long ndv) ? ndv : null;
        }
    }

    /// <summary>
    /// The share of the rows of <paramref name="table"/> in which <paramref name="columnName"/> is
    /// NULL, as the last <c>ANALYZE</c> counted it (<see cref="TableStatistics.ColumnNullFraction"/>),
    /// or null when the column was not analyzed or the statistics predate the count.
    /// </summary>
    public double? GetColumnNullFraction(DatabaseDescriptor database, TableDescriptor table, string columnName)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        if (StatisticsColumnKeys.KeyOf(table.Schema.Columns, columnName) is not { } columnKey)
            return null;

        lock (entry.ColumnStatsLock)
        {
            return entry.ColumnNullFraction is not null &&
                   entry.ColumnNullFraction.TryGetValue(columnKey, out double fraction) ? fraction : null;
        }
    }

    /// <summary>
    /// Returns the approximate distinct-value count for a multi-column key prefix, or null if
    /// not available. <paramref name="columns"/> must be in index-key order.
    /// </summary>
    public long? GetKeyNdv(DatabaseDescriptor database, TableDescriptor table, IReadOnlyList<string> columns)
    {
        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return null;

        if (StatisticsColumnKeys.KeyTupleSignature(table.Schema.Columns, columns) is not { } sig)
            return null;

        lock (entry.ColumnStatsLock)
        {
            return entry.KeyNdv is not null &&
                   entry.KeyNdv.TryGetValue(sig, out long ndv) ? ndv : null;
        }
    }

    /// <summary>
    /// Replaces the in-memory NDV sets for <paramref name="table"/> and persists them.
    /// Called by <c>ANALYZE</c> after rebuilding all column and key-tuple NDV counts.
    /// </summary>
    public async Task SetNdvAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        Dictionary<string, long>? columnNdv,
        Dictionary<string, long>? keyNdv,
        Dictionary<string, double>? columnNullFraction = null)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        List<TableColumnSchema>? columns = table.Schema.Columns;
        Dictionary<string, long>? ndvByKey = columnNdv is null ? null : StatisticsColumnKeys.ToKeys(columns, columnNdv);
        Dictionary<string, long>? keyNdvByKey = keyNdv is null ? null : StatisticsColumnKeys.SignaturesToKeys(columns, keyNdv);
        Dictionary<string, double>? nullFractionByKey = columnNullFraction is null ? null : StatisticsColumnKeys.ToKeys(columns, columnNullFraction);

        lock (entry.ColumnStatsLock)
        {
            if (ndvByKey is not null) entry.ColumnNdv = ndvByKey;
            if (keyNdvByKey is not null) entry.KeyNdv = keyNdvByKey;
            if (nullFractionByKey is not null) entry.ColumnNullFraction = nullFractionByKey;

            Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));
        }

        await FlushAsync(database, table).ConfigureAwait(false);
    }

    /// <summary>
    /// Replaces the in-memory histogram set for <paramref name="table"/> and persists it.
    /// Called by <c>ANALYZE</c> after rebuilding all column histograms.
    /// </summary>
    public async Task SetHistogramsAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        Dictionary<string, ColumnHistogram> histograms)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        Dictionary<string, ColumnHistogram> histogramsByKey = StatisticsColumnKeys.ToKeys(table.Schema.Columns, histograms);

        lock (entry.ColumnStatsLock)
        {
            entry.Histograms = histogramsByKey;

            Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));
        }

        await FlushAsync(database, table).ConfigureAwait(false);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Auto-analyze staleness API
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Number of row mutations accumulated since the last completed <c>ANALYZE</c>, or 0 if the
    /// table's statistics are not loaded. The background auto-analyze scheduler reads this to
    /// decide whether a table is stale; it is also the baseline an in-flight ANALYZE captures so
    /// concurrent churn during the (throttled) scan is preserved on completion.
    /// </summary>
    public long GetMutationsSinceAnalyze(DatabaseDescriptor database, TableDescriptor table)
    {
        string key = CacheKey(database.Id, table.Id);
        return _cache.TryGetValue(key, out Entry? entry) ? Interlocked.Read(ref entry.MutationsSinceAnalyze) : 0;
    }

    /// <summary>
    /// Returns true when <paramref name="table"/>'s statistics are stale enough to warrant a
    /// background <c>ANALYZE</c>, using the CockroachDB-style rule
    /// <c>mutations &gt;= fractionStaleRows · rowCount + minStaleRows</c>:
    ///
    /// <list type="bullet">
    ///   <item>A never-analyzed table with tracked data (<c>RowCount &lt; 0</c>) is stale.</item>
    ///   <item>Below <paramref name="minStaleRows"/> mutations is never stale — small tables and
    ///         light churn don't trigger constant re-analysis.</item>
    ///   <item>An empty, never-mutated table is not stale.</item>
    /// </list>
    ///
    /// Returns false when statistics are not yet loaded (the caller shouldn't force a load just to
    /// test staleness — an unopened/untouched table has nothing worth analyzing).
    /// </summary>
    public bool IsStale(DatabaseDescriptor database, TableDescriptor table, double fractionStaleRows, long minStaleRows) =>
        IsStaleByKey(CacheKey(database.Id, table.Id), fractionStaleRows, minStaleRows);

    /// <summary>
    /// Staleness test keyed by table id, for the cluster-visible discovery path: the elected leader
    /// loads persisted staleness for a table it may not have a <see cref="TableDescriptor"/> for yet
    /// (via <see cref="LoadByIdAsync"/>) and asks whether it is worth opening and analyzing.
    /// </summary>
    public bool IsStale(DatabaseDescriptor database, string tableId, double fractionStaleRows, long minStaleRows) =>
        IsStaleByKey(CacheKey(database.Id, tableId), fractionStaleRows, minStaleRows);

    private bool IsStaleByKey(string key, double fractionStaleRows, long minStaleRows)
    {
        if (!_cache.TryGetValue(key, out Entry? entry) || !entry.Loaded)
            return false;

        return EvaluateStaleness(
            Interlocked.Read(ref entry.RowCount),
            Interlocked.Read(ref entry.MutationsSinceAnalyze),
            fractionStaleRows,
            minStaleRows);
    }

    /// <summary>
    /// The staleness arithmetic itself, over a row count and a mutation count from any source. Shared
    /// by the cached test and the cache-free probe so the two can never drift into disagreeing about
    /// what "stale" means — a probe that answered differently from the cache would make a table's
    /// eligibility for ANALYZE depend on whether this node happened to have it open.
    /// </summary>
    private static bool EvaluateStaleness(long rowCount, long mutations, double fractionStaleRows, long minStaleRows)
    {
        // Has tracked data but no histograms/NDV have ever been built for it.
        if (rowCount < 0)
            return true;

        if (mutations < minStaleRows)
            return false;

        return mutations >= (long)(fractionStaleRows * rowCount) + minStaleRows;
    }

    /// <summary>
    /// Answers "is this table stale enough to analyze?" for a table this node may never have opened,
    /// <b>without creating a cache entry</b> — background discovery must be able to look at every table
    /// in the cluster without that inspection itself becoming resident state.
    ///
    /// <para><b>Being cache-neutral is the point, not an implementation detail.</b> The obvious
    /// alternative — load the table's statistics and then ask <see cref="IsStale(DatabaseDescriptor,
    /// string, double, long)"/> — allocates an <c>Entry</c> (two semaphores and several dictionaries)
    /// for every table merely being <em>checked</em>. Across a cluster of thousands of databases that
    /// turns a periodic freshness poll into an unbounded memory leak. Do not "simplify" this back onto
    /// the loading path.</para>
    ///
    /// <para>A table this node already tracks is answered from the live entry, which is both free and
    /// strictly more accurate: it includes mutations this node has not flushed yet. Only a table with
    /// no entry pays a point read of the persisted blob, and that read leaves no trace.</para>
    /// </summary>
    public async Task<bool> IsStaleWithoutCachingAsync(
        EmbeddedKahuna node,
        string dbId,
        string tableId,
        double fractionStaleRows,
        long minStaleRows,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(node);

        // Already tracked here: use it. Reading the persisted blob instead would ignore this node's
        // unflushed mutations and under-report staleness for exactly the tables that are busiest.
        if (_cache.TryGetValue(CacheKey(dbId, tableId), out Entry? cached) && cached.Loaded)
        {
            return EvaluateStaleness(
                Interlocked.Read(ref cached.RowCount),
                Interlocked.Read(ref cached.MutationsSinceAnalyze),
                fractionStaleRows,
                minStaleRows);
        }

        TableStatistics? persisted;
        try
        {
            persisted = await ReadPersistedStatisticsAsync(node, dbId, tableId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Advisory metadata: an unreadable blob means "no evidence this table is stale", never a
            // failed discovery tick.
            _logger.LogWarning(ex, "Stats freshness probe failed for table id {TableId}", tableId);
            return false;
        }

        if (persisted is null)
            return false; // never persisted: nothing has been tracked, so nothing is stale

        // Mirrors what the cache would hold after a load with no local deltas: the merge clamps both
        // values at zero (see MergeBaseIntoEntry / MergeStaleness).
        return EvaluateStaleness(
            Math.Max(0, persisted.RowCount),
            Math.Max(0, persisted.MutationsSinceAnalyze),
            fractionStaleRows,
            minStaleRows);
    }

    /// <summary>
    /// Point-reads a table's persisted statistics blob straight off the shared node, given only its
    /// database and table ids. Deliberately takes no <see cref="DatabaseDescriptor"/>: the caller is
    /// discovery, and requiring a descriptor is what would force the database open.
    /// </summary>
    private static async Task<TableStatistics?> ReadPersistedStatisticsAsync(
        EmbeddedKahuna node, string dbId, string tableId, CancellationToken cancellationToken)
    {
        // HLCTimestamp.Zero is the synthetic read-only context used elsewhere for advisory reads: a
        // non-transactional read-committed point read, with no START/ROLLBACK round-trips.
        (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) = await node.Kahuna.LocateAndTryGetValue(
            Kommander.Time.HLCTimestamp.Zero,
            KahunaKey(dbId, tableId),
            -1,
            Kommander.Time.HLCTimestamp.Zero,
            KeyValueDurability.Persistent,
            cancellationToken
        ).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(getType);

        if (getType == KeyValueResponseType.Get && entry?.Value is not null)
            return MetaJsonSerializer.DeserializeCompat(entry.Value, MetaJsonContext.Default.TableStatistics);

        return null;
    }

    /// <summary>
    /// Test-only seam: how many tables currently hold a cache entry. Exposed so a test can assert that
    /// a discovery sweep left no residue (see <see cref="IsStaleWithoutCachingAsync"/>).
    /// </summary>
    internal int CachedTableCount => _cache.Count;

    /// <summary>
    /// Marks a completed <c>ANALYZE</c>: records the snapshot timestamp it read and subtracts the
    /// mutation baseline it consumed so any churn that happened <em>during</em> the scan remains
    /// counted (the table is not falsely reported fresh). Persists the update.
    ///
    /// <paramref name="mutationsConsumed"/> must be the value <see cref="GetMutationsSinceAnalyze"/>
    /// returned at the <b>start</b> of the scan — not a re-read at the end — so concurrent mutations
    /// survive. Passing 0 leaves the counter untouched (used by callers that don't track a baseline).
    /// </summary>
    public async Task MarkAnalyzedAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        Kommander.Time.HLCTimestamp analyzedAt,
        long mutationsConsumed)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        if (mutationsConsumed > 0)
        {
            long current, next;
            do
            {
                current = Interlocked.Read(ref entry.MutationsSinceAnalyze);
                next = Math.Max(0, current - mutationsConsumed);
            } while (Interlocked.CompareExchange(ref entry.MutationsSinceAnalyze, next, current) != current);
        }

        if (!analyzedAt.IsNull())
        {
            lock (entry.ColumnStatsLock)
                entry.LastAnalyzedAt = analyzedAt;
        }

        await FlushAsync(database, table).ConfigureAwait(false);
    }

    /// <summary>
    /// Snapshot of a table's live tracked counters at the moment an <c>ANALYZE</c> scan starts. The
    /// scan reads a fixed MVCC snapshot, so writes that commit while it runs update these same live
    /// counters underneath it; <see cref="PublishAsync"/> uses this baseline to apply only the scan's
    /// <em>correction</em> (scanned − baseline) to the current live value, preserving that concurrent
    /// churn instead of clobbering it back to snapshot-time values.
    /// </summary>
    public sealed class AnalyzeBaseline
    {
        public required long RowCount { get; init; }
        public required Dictionary<string, long> IndexCounts { get; init; }
        public required long Mutations { get; init; }
    }

    /// <summary>
    /// Captures the live counter baseline for a table before an <c>ANALYZE</c> scan. Forces the entry
    /// loaded first so <see cref="AnalyzeBaseline.RowCount"/> is the absolute tracked count (not a raw
    /// pre-load delta), which is what <see cref="PublishAsync"/>'s correction arithmetic requires.
    /// </summary>
    public async Task<AnalyzeBaseline> CaptureAnalyzeBaselineAsync(DatabaseDescriptor database, TableDescriptor table)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);
        Entry entry = GetOrCreateEntry(database, table, CacheKey(database.Id, table.Id));

        var indexCounts = new Dictionary<string, long>(StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in entry.IndexEntries)
            indexCounts[kv.Key] = kv.Value;

        return new AnalyzeBaseline
        {
            RowCount = Interlocked.Read(ref entry.RowCount),
            IndexCounts = indexCounts,
            Mutations = Interlocked.Read(ref entry.MutationsSinceAnalyze),
        };
    }

    /// <summary>
    /// Atomically publishes one complete statistics generation from a finished <c>ANALYZE</c> scan,
    /// replacing the three-flush <c>Seed</c>/<c>SetHistograms</c>/<c>SetNdv</c> sequence. Two guarantees:
    ///
    /// <list type="bullet">
    ///   <item><b>Post-snapshot deltas survive.</b> Row and per-index counts are updated by the scan's
    ///   <em>correction</em> (<paramref name="scannedRowCount"/> − <see cref="AnalyzeBaseline.RowCount"/>)
    ///   applied to the current live value, so a write that committed after the scan snapshot but before
    ///   publication is preserved rather than lost. Min/max is <em>widened</em>, never replaced.
    ///   Histograms and NDV are rebuilt wholesale (they are not tracked incrementally, so there is no
    ///   delta to preserve). Index counts for indexes neither scanned nor currently writable
    ///   (dropped/unreadable) are removed.</item>
    ///   <item><b>One generation, one transaction.</b> All fields are mutated under the entry lock and
    ///   persisted in a single flush, so a concurrent planner and the persisted blob never observe a
    ///   mixture of old and new fields.</item>
    /// </list>
    ///
    /// <paramref name="scannedRowCount"/> and <paramref name="scannedIndexCounts"/> must come from a scan
    /// of the whole table. They correct the live counts, so the counts of a partial scan would replace
    /// the size of the table with the size of the part.
    /// </summary>
    public async Task PublishAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        long scannedRowCount,
        Dictionary<string, ColumnMinMax> scannedMinMax,
        Dictionary<string, long> scannedIndexCounts,
        Dictionary<string, ColumnHistogram> histograms,
        Dictionary<string, long> columnNdv,
        Dictionary<string, long>? keyNdv,
        AnalyzeBaseline baseline,
        Kommander.Time.HLCTimestamp analyzedAt,
        Dictionary<string, double>? columnNullFraction = null)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);
        Entry entry = GetOrCreateEntry(database, table, CacheKey(database.Id, table.Id));

        var writableIndexNames = new HashSet<string>(StringComparer.Ordinal);
        foreach (TableIndexSchema ix in GetWritableIndexes(table))
            writableIndexNames.Add(ix.Name);

        // The scan reports column names; the maps hold column keys (StatisticsColumnKeys).
        List<TableColumnSchema>? columns = table.Schema.Columns;
        Dictionary<string, ColumnMinMax> scannedMinMaxByKey = StatisticsColumnKeys.ToKeys(columns, scannedMinMax);
        Dictionary<string, ColumnHistogram> histogramsByKey = StatisticsColumnKeys.ToKeys(columns, histograms);
        Dictionary<string, long> columnNdvByKey = StatisticsColumnKeys.ToKeys(columns, columnNdv);
        Dictionary<string, long>? keyNdvByKey = keyNdv is null ? null : StatisticsColumnKeys.SignaturesToKeys(columns, keyNdv);
        Dictionary<string, double>? nullFractionByKey = columnNullFraction is null ? null : StatisticsColumnKeys.ToKeys(columns, columnNullFraction);

        lock (entry.ColumnStatsLock)
        {
            // Row count: apply the scan's correction to the live count (preserving concurrent DML).
            ApplyDelta(ref entry.RowCount, scannedRowCount - baseline.RowCount);

            // Per-index counts: same correction, then prune counts for dropped/unreadable indexes.
            foreach ((string name, long scanned) in scannedIndexCounts)
            {
                baseline.IndexCounts.TryGetValue(name, out long baseCount);
                long correction = scanned - baseCount;
                entry.IndexEntries.AddOrUpdate(name, Math.Max(0, scanned), (_, live) => Math.Max(0, live + correction));
            }
            foreach (string name in entry.IndexEntries.Keys.ToList())
            {
                if (!scannedIndexCounts.ContainsKey(name) && !writableIndexNames.Contains(name))
                    entry.IndexEntries.TryRemove(name, out _);
            }

            // Min/max: replace with the freshly scanned truth. Correcting delete-drift (a deleted
            // extreme that DML tracking never lowers) is the whole point of recomputing bounds, so a
            // merge that only ever widens would defeat it. Bounds are advisory and self-healing, so the
            // rare case of a concurrent insert committing outside the scanned range after the snapshot
            // is re-captured by the next DML that touches that column — unlike row/index counts above,
            // there is no cardinality correctness riding on it.
            entry.ColumnStats.Clear();
            foreach ((string col, ColumnMinMax mm) in scannedMinMaxByKey)
                entry.ColumnStats[col] = new ColumnMinMax { Min = mm.Min, Max = mm.Max };

            // Histograms / NDV / NULL shares: rebuilt wholesale by ANALYZE (no incremental delta to preserve).
            entry.Histograms = histogramsByKey;
            entry.ColumnNdv = columnNdvByKey;
            if (keyNdvByKey is not null)
                entry.KeyNdv = keyNdvByKey;
            if (nullFractionByKey is not null)
                entry.ColumnNullFraction = nullFractionByKey;

            // Staleness: subtract the baseline consumed (so churn during the scan is not lost), record ts.
            ApplyDelta(ref entry.MutationsSinceAnalyze, -baseline.Mutations);

            if (!analyzedAt.IsNull())
                entry.LastAnalyzedAt = analyzedAt;

            entry.Loaded = true;

            // New histogram/NDV generation published: cached plan decisions made against the
            // old statistics are now invalid (the plan cache carries this generation in its deps).
            Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));

            // The scan reconciled the true counts, so the flush below must overwrite the
            // persisted counters with this node's view instead of delta-merging onto them.
            Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);
        }

        // One flush → the whole generation reaches Kahuna in a single transaction.
        await FlushAsync(database, table).ConfigureAwait(false);
    }

    // CAS-applies a signed delta to an Interlocked-managed counter, flooring at zero.
    private static void ApplyDelta(ref long counter, long delta)
    {
        long cur, next;
        do
        {
            cur = Interlocked.Read(ref counter);
            next = Math.Max(0, cur + delta);
        } while (Interlocked.CompareExchange(ref counter, next, cur) != cur);
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Public DML tracking API
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Records that <paramref name="delta"/> rows were inserted and fires a background flush.
    /// No index/column tracking — use the overload with <paramref name="rowValues"/> for additional stats.
    /// </summary>
    public void TrackInsert(DatabaseDescriptor database, TableDescriptor table, int delta)
    {
        if (delta <= 0) return;
        ApplyRowDelta(database, table, delta);
        AddMutations(database, table, delta);
        ScheduleFlush(database, table);
    }

    /// <summary>
    /// Records that <paramref name="delta"/> rows were inserted, tracking per-index entry
    /// counts and per-column min/max for all indexed columns.
    /// </summary>
    public void TrackInsert(
        DatabaseDescriptor database,
        TableDescriptor table,
        int delta,
        IReadOnlyList<Dictionary<string, ColumnValue>> rowValues)
    {
        if (delta <= 0) return;

        ApplyRowDelta(database, table, delta);
        AddMutations(database, table, delta);

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        // Collect the set of writable indexes once to avoid repeated dict lookup.
        IReadOnlyList<TableIndexSchema> writableIndexes = GetWritableIndexes(table);

        List<TableColumnSchema>? columns = table.Schema.Columns;
        foreach (Dictionary<string, ColumnValue> row in rowValues)
            ApplyInsertStats(entry, writableIndexes, columns, row);

        ScheduleFlush(database, table);
    }

    /// <summary>
    /// Records that <paramref name="delta"/> rows were deleted and schedules a background flush.
    /// Decrements entry counts for all writable indexes by <paramref name="delta"/> (approximate —
    /// null-column rows may not have had entries for all indexes).
    /// Min/max is not recomputed on delete (let drift; advisory only).
    /// </summary>
    public void TrackDelete(DatabaseDescriptor database, TableDescriptor table, int delta)
    {
        if (delta <= 0) return;

        ApplyRowDelta(database, table, -delta);
        AddMutations(database, table, delta);

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        foreach (TableIndexSchema index in GetWritableIndexes(table))
        {
            entry.IndexEntries.AddOrUpdate(
                index.Name,
                addValue: -delta,
                updateValueFactory: (_, cur) => Math.Max(0, cur - delta));
        }

        ScheduleFlush(database, table);
    }

    /// <summary>
    /// Records that rows were updated.
    /// Updates min/max for any indexed columns present in <paramref name="updatedValues"/>.
    /// Entry counts are not changed: a non-null→non-null update keeps the same index entry.
    /// (Updates from null→non-null or non-null→null require the old row value which is not
    /// available at this call site; the count drift is acceptable for advisory stats.)
    /// </summary>
    public void TrackUpdate(
        DatabaseDescriptor database,
        TableDescriptor table,
        int delta,
        IReadOnlyDictionary<string, ColumnValue>? updatedValues)
    {
        // Every updated row is a mutation for staleness purposes, even when no indexed column
        // changed (so no min/max work happens below). Count before the early return.
        if (delta > 0)
            AddMutations(database, table, delta);

        if (updatedValues is null || updatedValues.Count == 0)
            return;

        string key = CacheKey(database.Id, table.Id);
        Entry entry = GetOrCreateEntry(database, table, key);

        IReadOnlyList<TableIndexSchema> writableIndexes = GetWritableIndexes(table);

        lock (entry.ColumnStatsLock)
        {
            foreach (TableIndexSchema index in writableIndexes)
            {
                if (index.Columns is not { Length: > 0 })
                    continue;

                string col = index.Columns[0];
                if (!updatedValues.TryGetValue(col, out ColumnValue? newVal))
                    continue;

                if (newVal.Type is ColumnType.Null)
                    continue; // null does not produce an index entry; don't expand range

                if (StatisticsColumnKeys.KeyOf(table.Schema.Columns, col) is { } columnKey)
                    UpdateMinMax(entry.ColumnStats, columnKey, newVal);
            }
        }

        ScheduleFlush(database, table);
    }

    // Keep old no-op overload signature for callers that don't supply updated values.
    public void TrackUpdate(DatabaseDescriptor database, TableDescriptor table, int delta) { }

    /// <summary>Explicitly flushes statistics for one table to Kahuna, awaiting completion.</summary>
    public async Task FlushAsync(DatabaseDescriptor database, TableDescriptor table)
    {
        try
        {
            await FlushInternalAsync(database, table).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Explicit stats flush failed for table {Table}", table.Name);
        }
    }

    /// <summary>Flushes in-memory statistics for every opened table before closing a database.</summary>
    public async Task FlushAllAsync(DatabaseDescriptor database)
    {
        string prefix = string.Concat(database.Id, ":");

        foreach (KeyValuePair<string, Entry> kv in _cache)
        {
            if (!kv.Key.StartsWith(prefix, StringComparison.Ordinal))
                continue;

            string tableId = kv.Key[prefix.Length..];

            if (!database.TableDescriptors.TryGetValue(tableId, out Nito.AsyncEx.AsyncLazy<TableDescriptor>? lazy))
            {
                lazy = database.TableDescriptors.Values
                    .FirstOrDefault(l => l is { IsStarted: true, Task.IsCompletedSuccessfully: true } && l.Task.Result.Id == tableId);
            }

            if (lazy is null || !lazy.IsStarted || !lazy.Task.IsCompletedSuccessfully)
                continue;

            TableDescriptor table = lazy.Task.Result;
            try
            {
                await FlushInternalAsync(database, table).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Close-hook stats flush failed for table {Table}", table.Name);
            }
        }
    }

    /// <summary>
    /// Loads persisted statistics from Kahuna for the given table ID into the cache. Awaiting this
    /// guarantees the entry is loaded (or the load failed and was logged) — a caller that races an
    /// already-running load waits for it rather than proceeding against an unloaded entry.
    /// </summary>
    public Task LoadByIdAsync(DatabaseDescriptor database, string tableId)
        => EnsureLoadedAsync(database, tableId, tableId);

    /// <summary>
    /// Moves the statistics measured while a materialized-view refresh populated its staging relation
    /// onto the view itself, and publishes them.
    ///
    /// <para>A refresh writes rows into a staging relation with its own id, then swaps that key-space
    /// under the view while the view keeps its identity — "a refresh replaces what a materialized view
    /// holds; it does not replace the materialized view". The swap's apply evicts the view's
    /// statistics, correctly: they describe rows that are no longer there. But the counts the
    /// population just measured are recorded under the staging id, which the swap retires, so without
    /// this the view emerges from a refresh knowing nothing about itself — the planner costs it with
    /// fallback constants, and because its mutation counter is zero against an unknown row count,
    /// automatic ANALYZE never finds it stale either, so it can stay that way indefinitely.</para>
    ///
    /// <para><b>Histograms and distinct-value counts are deliberately not carried over.</b> The
    /// staging relation never had any (only ANALYZE builds them) and the view's own described the
    /// retired contents. Publishing absolutely — which erases them from the persisted blob along with
    /// the analyze timestamp — is the honest outcome: exact counts, no distributions, and a table that
    /// correctly reports itself as never analyzed so the background collector picks it up.</para>
    ///
    /// <para>Runs on the node that performed the refresh, after the swap has been applied. Other nodes
    /// evicted their copy during the same apply and reload from the blob this publishes.</para>
    /// </summary>
    /// <param name="sourceTableId">The staging relation's id — where the population's counts landed.</param>
    /// <param name="target">The materialized view, already swapped onto the new key-space.</param>
    /// <param name="refreshedRowCount">Rows the refresh wrote, used when the population tracked no
    /// entry at all (a <c>WITH NO DATA</c> rebuild writes nothing, and its answer is 0 rows — not
    /// "unknown").</param>
    public async Task AdoptRefreshedRelationAsync(
        DatabaseDescriptor database,
        string sourceTableId,
        TableDescriptor target,
        long refreshedRowCount)
    {
        _cache.TryRemove(CacheKey(database.Id, sourceTableId), out Entry? source);

        Entry adopted = new() { Loaded = true };

        if (source is not null)
        {
            adopted.RowCount = Math.Max(0, Interlocked.Read(ref source.RowCount));
            adopted.MutationsSinceAnalyze = Math.Max(0, Interlocked.Read(ref source.MutationsSinceAnalyze));

            foreach (KeyValuePair<string, long> kv in source.IndexEntries)
                adopted.IndexEntries[kv.Key] = kv.Value;

            lock (source.ColumnStatsLock)
            {
                foreach (KeyValuePair<string, ColumnMinMax> kv in source.ColumnStats)
                    adopted.ColumnStats[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };
            }
        }
        else
        {
            // Nothing was tracked — a rebuild that wrote no rows. Its row count is known and exact.
            adopted.RowCount = Math.Max(0, refreshedRowCount);
            adopted.MutationsSinceAnalyze = Math.Max(0, refreshedRowCount);
        }

        // The rebuild reconciled the true counts by construction, exactly as a completed ANALYZE scan
        // does, so the next flush writes this view absolutely instead of adding a delta onto whatever
        // the blob still holds for the contents the swap retired.
        adopted.ForceAbsoluteFlush = 1;

        // Replace outright rather than merge: any entry created here between the swap and now came
        // from a reader touching the freshly-evicted slot, and holds nothing this does not.
        _cache[CacheKey(database.Id, target.Id)] = adopted;

        await FlushAsync(database, target).ConfigureAwait(false);

        await DiscardRetiredRelationStatisticsAsync(database, sourceTableId).ConfigureAwait(false);
    }

    /// <summary>
    /// Best-effort delete of the persisted statistics of a relation that no longer exists — the
    /// staging relation of a completed refresh, whose blob a debounced flush may have written while
    /// the rebuild ran. Failure is logged and ignored: an orphaned advisory blob costs a key, while
    /// throwing here would fail a refresh that has already published successfully.
    /// </summary>
    private async Task DiscardRetiredRelationStatisticsAsync(DatabaseDescriptor database, string tableId)
    {
        KvTransaction? tx = null;

        try
        {
            tx = await database.Transactions.BeginAsync(
                CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
                priority: TransactionPriority.Background).ConfigureAwait(false);

            await DropTableStatsAsync(database, tableId, tx).ConfigureAwait(false);
            await database.Transactions.CommitAsync(tx).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Discarding retired statistics for relation {TableId} failed", tableId);

            if (tx is not null)
                await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Returns an immutable snapshot of everything known about one table's statistics, for
    /// introspection rather than costing.
    ///
    /// <para><b>Why this exists instead of composing the getters above:</b> every one of them returns
    /// null while the entry is unloaded, and the load they trigger runs in the background. Composing
    /// them would make an introspection statement report "no statistics" on its first call and real
    /// values on the second, which is worse than reporting nothing at all.</para>
    ///
    /// <para><b>Cache-neutral by design.</b> A table this node already tracks is answered from the
    /// live entry — free, and strictly fresher, since it includes mutations not yet flushed. A table
    /// with <b>no</b> entry is answered by a point read of the persisted blob that <b>creates no
    /// entry</b>, for the same reason <see cref="IsStaleWithoutCachingAsync"/> avoids one: making
    /// every inspected table resident turns introspection into unbounded memory growth across a
    /// fleet of databases. Do not "simplify" this onto <see cref="LoadByIdAsync"/> for every table.</para>
    ///
    /// <para>An entry that exists but has not finished its background load is <b>awaited</b> rather
    /// than skipped. Its counters at that moment are unmerged deltas, and the persisted blob does not
    /// contain them either — a table written to but not yet flushed would otherwise report nothing at
    /// all, which is exactly the case a reader is most likely to be checking. Awaiting costs no extra
    /// residency because the entry is already there.</para>
    ///
    /// <para>Returns null when the table has no statistics anywhere, and also when the blob could not
    /// be read or decoded — statistics are advisory, so an unreadable blob is "nothing known", never
    /// a failed statement.</para>
    /// </summary>
    public async Task<TableStatisticsView?> ReadForDisplayAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        CancellationToken cancellationToken)
    {
        string cacheKey = CacheKey(database.Id, table.Id);

        if (_cache.TryGetValue(cacheKey, out Entry? cached))
        {
            if (!cached.Loaded)
                await EnsureLoadedAsync(database, table.Id, table.Name).ConfigureAwait(false);

            // Re-read: the entry can be dropped (table dropped, cache evicted) while the load runs,
            // in which case the persisted read below is the right answer rather than a stale object.
            //
            // Still unloaded means the load failed and was logged. Its counters are then deltas
            // measured from an unmerged base, so reporting them would show a confidently wrong small
            // number; fall through to the blob, which is a correct base missing only this node's
            // recent writes, and to NULLs if that fails too.
            if (_cache.TryGetValue(cacheKey, out Entry? loaded) && loaded.Loaded)
                return WithColumnNames(SnapshotEntry(loaded), table.Schema.Columns);
        }

        TableStatistics? persisted;

        try
        {
            persisted = await ReadPersistedStatisticsAsync(
                database.Kahuna, database.Id, table.Id, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Statistics read for display failed for table {Table}", table.Name);
            return null;
        }

        if (persisted is null || persisted.ContentsGeneration != table.Schema.ContentsGeneration)
            return null;

        List<TableColumnSchema>? columns = table.Schema.Columns;
        return WithColumnNames(FromPersisted(StatisticsColumnKeys.Normalize(persisted, columns)), columns);
    }

    /// <summary>
    /// Copies a live entry under its lock. <see cref="ColumnMinMax"/> is rebuilt rather than shared
    /// because the live instances are updated in place by DML; histograms are shared because ANALYZE
    /// replaces them wholesale and never edits buckets.
    /// </summary>
    private static TableStatisticsView SnapshotEntry(Entry entry)
    {
        Dictionary<string, ColumnMinMax> columnStats = new(StringComparer.Ordinal);
        Dictionary<string, ColumnHistogram> histograms = new(StringComparer.Ordinal);
        Dictionary<string, long> columnNdv = new(StringComparer.Ordinal);
        Dictionary<string, long> keyNdv = new(StringComparer.Ordinal);
        Kommander.Time.HLCTimestamp lastAnalyzedAt;

        lock (entry.ColumnStatsLock)
        {
            foreach (KeyValuePair<string, ColumnMinMax> kv in entry.ColumnStats)
                columnStats[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };

            if (entry.Histograms is not null)
            {
                foreach (KeyValuePair<string, ColumnHistogram> kv in entry.Histograms)
                    histograms[kv.Key] = kv.Value;
            }

            if (entry.ColumnNdv is not null)
            {
                foreach (KeyValuePair<string, long> kv in entry.ColumnNdv)
                    columnNdv[kv.Key] = kv.Value;
            }

            if (entry.KeyNdv is not null)
            {
                foreach (KeyValuePair<string, long> kv in entry.KeyNdv)
                    keyNdv[kv.Key] = kv.Value;
            }

            lastAnalyzedAt = entry.LastAnalyzedAt;
        }

        long rowCount = Interlocked.Read(ref entry.RowCount);

        return new TableStatisticsView
        {
            RowCount = rowCount >= 0 ? rowCount : null,
            IndexEntryCounts = new Dictionary<string, long>(entry.IndexEntries, StringComparer.Ordinal),
            ColumnStats = columnStats,
            Histograms = histograms,
            ColumnNdv = columnNdv,
            KeyNdv = keyNdv,
            MutationsSinceAnalyze = Math.Max(0, Interlocked.Read(ref entry.MutationsSinceAnalyze)),
            LastAnalyzedAt = lastAnalyzedAt,
            FromLocalCache = true,
        };
    }

    /// <summary>
    /// The view with each column key replaced by the current name of its column, as <c>SHOW STATISTICS</c>
    /// prints it. A key whose column is gone is left out.
    /// </summary>
    private static TableStatisticsView WithColumnNames(TableStatisticsView view, List<TableColumnSchema>? columns) => new()
    {
        RowCount = view.RowCount,
        IndexEntryCounts = view.IndexEntryCounts,
        ColumnStats = StatisticsColumnKeys.ToNames(columns, view.ColumnStats),
        Histograms = StatisticsColumnKeys.ToNames(columns, view.Histograms),
        ColumnNdv = StatisticsColumnKeys.ToNames(columns, view.ColumnNdv),
        KeyNdv = StatisticsColumnKeys.SignaturesToNames(columns, view.KeyNdv),
        MutationsSinceAnalyze = view.MutationsSinceAnalyze,
        LastAnalyzedAt = view.LastAnalyzedAt,
        FromLocalCache = view.FromLocalCache,
    };

    /// <summary>Projects a persisted blob into the same view shape, for tables this node does not track.</summary>
    private static TableStatisticsView FromPersisted(TableStatistics persisted) => new()
    {
        RowCount = persisted.RowCount >= 0 ? persisted.RowCount : null,
        IndexEntryCounts = persisted.IndexEntryCounts is null
            ? new Dictionary<string, long>(StringComparer.Ordinal)
            : new Dictionary<string, long>(persisted.IndexEntryCounts, StringComparer.Ordinal),
        ColumnStats = persisted.ColumnStats is null
            ? new Dictionary<string, ColumnMinMax>(StringComparer.Ordinal)
            : new Dictionary<string, ColumnMinMax>(persisted.ColumnStats, StringComparer.Ordinal),
        Histograms = persisted.Histograms is null
            ? new Dictionary<string, ColumnHistogram>(StringComparer.Ordinal)
            : new Dictionary<string, ColumnHistogram>(persisted.Histograms, StringComparer.Ordinal),
        ColumnNdv = persisted.ColumnNdv is null
            ? new Dictionary<string, long>(StringComparer.Ordinal)
            : new Dictionary<string, long>(persisted.ColumnNdv, StringComparer.Ordinal),
        KeyNdv = persisted.KeyNdv is null
            ? new Dictionary<string, long>(StringComparer.Ordinal)
            : new Dictionary<string, long>(persisted.KeyNdv, StringComparer.Ordinal),
        MutationsSinceAnalyze = Math.Max(0, persisted.MutationsSinceAnalyze),
        LastAnalyzedAt = persisted.LastAnalyzedAt,
        FromLocalCache = false,
    };

    // ─────────────────────────────────────────────────────────────────────────
    // Internal tracking helpers
    // ─────────────────────────────────────────────────────────────────────────

    private void ApplyRowDelta(DatabaseDescriptor database, TableDescriptor table, long delta)
    {
        string key = CacheKey(database.Id, table.Id);

        bool isFirstEntry = false;
        Entry entry = _cache.GetOrAdd(key, _ =>
        {
            isFirstEntry = true;
            return new Entry();
        });

        Interlocked.Add(ref entry.RowCount, delta);

        if (entry.Loaded)
        {
            long current = Interlocked.Read(ref entry.RowCount);
            if (current < 0)
                Interlocked.CompareExchange(ref entry.RowCount, 0, current);
        }

        if (isFirstEntry)
            _ = StartLoadIfDue(entry, database, table);
    }

    private Entry GetOrCreateEntry(DatabaseDescriptor database, TableDescriptor table, string key) =>
        _cache.GetOrAdd(key, _ => new Entry());

    // Accumulates row mutations since the last ANALYZE. The count is a monotonically-growing
    // total (inserts + updates + deletes) — deletes count as churn too, so a table that is fully
    // rewritten still trips the staleness threshold even though its row count barely moved.
    private void AddMutations(DatabaseDescriptor database, TableDescriptor table, long count)
    {
        if (count <= 0) return;
        Entry entry = GetOrCreateEntry(database, table, CacheKey(database.Id, table.Id));
        Interlocked.Add(ref entry.MutationsSinceAnalyze, count);
    }

    /// <summary>
    /// The indexes whose entries DML writes, by the rule DML uses
    /// (<see cref="SchemaElementStateRules.CollectWritableIndexes"/>): the index and each column it reads are
    /// writable. The state of the index alone is not enough. An index over a column that is on its way out gets
    /// no entries, so it has none to count, and the name of a column that is gone cannot be resolved.
    /// </summary>
    private static IReadOnlyList<TableIndexSchema> GetWritableIndexes(TableDescriptor table) =>
        table.Indexes is { Count: > 0 } indexes
            ? SchemaElementStateRules.CollectWritableIndexes(table.Schema, indexes)
            : [];

    private static void ApplyInsertStats(
        Entry entry,
        IReadOnlyList<TableIndexSchema> writableIndexes,
        List<TableColumnSchema>? columns,
        Dictionary<string, ColumnValue> row)
    {
        lock (entry.ColumnStatsLock)
        {
            foreach (TableIndexSchema index in writableIndexes)
            {
                if (index.Columns is not { Length: > 0 })
                    continue;

                string col = index.Columns[0];
                if (!row.TryGetValue(col, out ColumnValue? val) || val.Type == ColumnType.Null)
                    continue; // null-valued columns don't produce index entries

                // Entry count: +1 for this row's contribution to this index.
                entry.IndexEntries.AddOrUpdate(index.Name, addValue: 1, updateValueFactory: (_, c) => c + 1);

                // Min/max: expand the tracked range, under the column key.
                if (StatisticsColumnKeys.KeyOf(columns, col) is { } columnKey)
                    UpdateMinMax(entry.ColumnStats, columnKey, val);
            }
        }
    }

    // Must be called under entry.ColumnStatsLock.
    private static void UpdateMinMax(Dictionary<string, ColumnMinMax> stats, string col, ColumnValue val)
    {
        if (val.Type is ColumnType.Null or ColumnType.Bool or ColumnType.Jsonb)
            return; // unordered types (for range selectivity): not useful here

        ScalarBound bound = ScalarBound.FromColumnValue(val);

        if (!stats.TryGetValue(col, out ColumnMinMax? mm))
        {
            stats[col] = new ColumnMinMax { Min = bound, Max = bound };
            return;
        }

        if (mm.Min is null || bound.CompareTo(mm.Min) < 0)
            mm.Min = bound;

        if (mm.Max is null || bound.CompareTo(mm.Max) > 0)
            mm.Max = bound;
    }

    private static void MergeBaseIntoEntry(Entry entry, long loadedBase)
    {
        long pending, merged;
        do
        {
            pending = Interlocked.Read(ref entry.RowCount);
            merged = Math.Max(0, loadedBase + pending);
        } while (Interlocked.CompareExchange(ref entry.RowCount, merged, pending) != pending);
    }

    private static void MergeIndexCounts(Entry entry, Dictionary<string, long>? persisted)
    {
        if (persisted is null) return;
        foreach (KeyValuePair<string, long> kv in persisted)
        {
            entry.IndexEntries.AddOrUpdate(
                kv.Key,
                addValue: kv.Value,
                // in-memory delta (accumulated before load) is added to the persisted base
                updateValueFactory: (_, delta) => Math.Max(0, kv.Value + delta));
        }
    }

    private static void MergeColumnStats(Entry entry, Dictionary<string, ColumnMinMax>? persisted)
    {
        if (persisted is null) return;

        lock (entry.ColumnStatsLock)
        {
            foreach (KeyValuePair<string, ColumnMinMax> kv in persisted)
            {
                if (!entry.ColumnStats.TryGetValue(kv.Key, out ColumnMinMax? existing))
                {
                    // No in-memory obs yet — take the persisted value directly.
                    entry.ColumnStats[kv.Key] = new ColumnMinMax
                    {
                        Min = kv.Value.Min,
                        Max = kv.Value.Max,
                    };
                    continue;
                }

                // Merge: take the wider range of persisted vs. in-memory.
                if (kv.Value.Min is not null && (existing.Min is null || kv.Value.Min.CompareTo(existing.Min) < 0))
                    existing.Min = kv.Value.Min;

                if (kv.Value.Max is not null && (existing.Max is null || kv.Value.Max.CompareTo(existing.Max) > 0))
                    existing.Max = kv.Value.Max;
            }
        }
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Flush scheduling
    // ─────────────────────────────────────────────────────────────────────────

    private void ScheduleFlush(DatabaseDescriptor database, TableDescriptor table)
    {
        int interval = database.Options.StatsFlushIntervalMs;
        if (interval < 0)
            return;

        string key = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(key, out Entry? entry))
            return;

        if (Interlocked.CompareExchange(ref entry.FlushPending, 1, 0) != 0)
            return;

        _ = Task.Run(async () =>
        {
            try
            {
                if (interval > 0)
                {
                    long elapsed = Environment.TickCount64 - Interlocked.Read(ref entry.LastFlushTicks);
                    long wait = interval - elapsed;
                    if (wait > 0)
                        await Task.Delay((int)Math.Min(wait, interval)).ConfigureAwait(false);
                }

                await FlushInternalAsync(database, table).ConfigureAwait(false);
                Interlocked.Exchange(ref entry.LastFlushTicks, Environment.TickCount64);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Stats flush failed for table {Table}", table.Name);
            }
            finally
            {
                Interlocked.Exchange(ref entry.FlushPending, 0);
            }
        });
    }

    private async Task FlushInternalAsync(DatabaseDescriptor database, TableDescriptor table)
    {
        string cacheKey = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(cacheKey, out Entry? entry))
            return;

        if (!entry.Loaded || entry.Dropped)
            return;

        // Serialize flushes per entry: the delta baselines (Flushed*) must have a single
        // writer, and an explicit FlushAsync (ANALYZE publish, close hook) can otherwise run
        // concurrently with a scheduled background flush.
        await entry.FlushLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await FlushLockedAsync(database, table, entry).ConfigureAwait(false);
        }
        finally
        {
            entry.FlushLock.Release();
        }
    }

    private async Task FlushLockedAsync(DatabaseDescriptor database, TableDescriptor table, Entry entry)
    {
        // Snapshot all stats under the column-stats lock to avoid partial reads.
        Dictionary<string, long>? indexSnapshot = null;
        Dictionary<string, ColumnMinMax>? colSnapshot = null;
        Dictionary<string, ColumnHistogram>? histSnapshot = null;
        Dictionary<string, long>? colNdvSnapshot = null;
        Dictionary<string, long>? keyNdvSnapshot = null;
        Dictionary<string, double>? nullFractionSnapshot = null;

        lock (entry.ColumnStatsLock)
        {
            if (entry.IndexEntries.Count > 0)
                indexSnapshot = new Dictionary<string, long>(entry.IndexEntries, StringComparer.Ordinal);

            if (entry.ColumnStats.Count > 0)
            {
                colSnapshot = new Dictionary<string, ColumnMinMax>(entry.ColumnStats.Count, StringComparer.Ordinal);
                foreach (KeyValuePair<string, ColumnMinMax> kv in entry.ColumnStats)
                {
                    colSnapshot[kv.Key] = new ColumnMinMax
                    {
                        Min = kv.Value.Min,
                        Max = kv.Value.Max,
                    };
                }
            }

            // Histograms and NDV dicts are replaced wholesale by ANALYZE — shallow copies suffice.
            if (entry.Histograms is { Count: > 0 })
                histSnapshot = new Dictionary<string, ColumnHistogram>(entry.Histograms, StringComparer.Ordinal);

            if (entry.ColumnNdv is { Count: > 0 })
                colNdvSnapshot = new Dictionary<string, long>(entry.ColumnNdv, StringComparer.Ordinal);

            if (entry.KeyNdv is { Count: > 0 })
                keyNdvSnapshot = new Dictionary<string, long>(entry.KeyNdv, StringComparer.Ordinal);

            if (entry.ColumnNullFraction is { Count: > 0 })
                nullFractionSnapshot = new Dictionary<string, double>(entry.ColumnNullFraction, StringComparer.Ordinal);
        }

        TableStatistics snapshot = new()
        {
            RowCount              = Interlocked.Read(ref entry.RowCount),
            IndexEntryCounts      = indexSnapshot,
            ColumnStats           = colSnapshot,
            Histograms            = histSnapshot,
            ColumnNdv             = colNdvSnapshot,
            KeyNdv                = keyNdvSnapshot,
            ColumnNullFraction    = nullFractionSnapshot,
            MutationsSinceAnalyze = Interlocked.Read(ref entry.MutationsSinceAnalyze),
            LastAnalyzedAt        = ReadLastAnalyzedAt(entry),
            ContentsGeneration    = entry.ContentsGeneration,
            ColumnKeyForm         = TableStatistics.ColumnIdKeys,
        };

        // The counters in this entry were measured against a generation the relation has since left.
        // Writing them would republish the very distribution the swap invalidated, under a stamp that
        // makes it look current. The eviction the replicated apply performs normally prevents this;
        // this covers a flush that was already past that point.
        if (entry.ContentsGeneration != LiveContentsGeneration(database, table.Id))
            return;

        // Consume the ANALYZE overwrite flag; restored in the catch so a failed flush retries
        // with the same semantics.
        bool absolute = Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 0) == 1;

        string kahunaKey = KahunaKey(database.Id, table.Id);
        // Background priority: flushing the statistics blob is maintenance, not user work, so it
        // yields the door to foreground traffic on a saturated node. A deferred flush costs only
        // optimizer freshness.
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
            priority: TransactionPriority.Background
        ).ConfigureAwait(false);
        try
        {
            // Fold the write and its lock into the coordinator working set so the commit persists the stats
            // blob; a fresh id per call is sufficient (no retry loop here).
            (KeyValueResponseType lockType, _, _, _) =
                await database.Kahuna.Kahuna.LocateAndTryAcquireExclusiveLock(
                    tx.TransactionId, kahunaKey, 0, KeyValueDurability.Persistent, CancellationToken.None,
                    coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()
                ).ConfigureAwait(false);

            if (lockType != KeyValueResponseType.Locked)
            {
                if (absolute)
                    Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);
                await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
                return;
            }

            // Read-merge-write under the exclusive key lock: another node tracking DML on the
            // same table flushes its own deltas into this blob, and blindly writing our absolute
            // view would last-writer-wins discard them. Instead, add only this node's unflushed
            // delta (live − Flushed* baseline) on top of the current persisted counters. An
            // ANALYZE publish (absolute=true) skips the merge for counters — the scan already
            // reconciled the truth — but still resolves histograms/NDV by newest analyze.
            TableStatistics toWrite = snapshot;
            if (!absolute)
            {
                (KeyValueResponseType getType, ReadOnlyKeyValueEntry? persistedEntry) =
                    await database.Kahuna.Kahuna.LocateAndTryGetValue(
                        tx.TransactionId, kahunaKey, -1,
                        Kommander.Time.HLCTimestamp.Zero,
                        KeyValueDurability.Persistent, CancellationToken.None
                    ).ConfigureAwait(false);
                KahunaRetryPolicy.ThrowIfReadRefused(getType);

                if (getType == KeyValueResponseType.Get && persistedEntry?.Value is not null)
                {
                    TableStatistics? persisted = MetaJsonSerializer.DeserializeCompat(
                        persistedEntry.Value, MetaJsonContext.Default.TableStatistics);

                    // Merging across generations would add this generation's delta onto the previous
                    // generation's base. The stale blob is overwritten wholesale instead.
                    if (persisted is not null && persisted.ContentsGeneration == snapshot.ContentsGeneration)
                        toWrite = MergeForFlush(snapshot, StatisticsColumnKeys.Normalize(persisted, table.Schema.Columns), entry);
                }
            }

            byte[] bytes = MetaJsonSerializer.Serialize(toWrite, MetaJsonContext.Default.TableStatistics);

            KeyValueResponseType setType = tx.NoteWriteAnswer(await database.Kahuna.Kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, kahunaKey, bytes, null, -1,
                KeyValueFlags.Set, 0,
                KeyValueDurability.Persistent, CancellationToken.None,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()
            ).ConfigureAwait(false));

            if (setType == KeyValueResponseType.Set)
            {
                // Test-only: fault after the value is staged but before commit, to prove the publish
                // is a single atomic transaction — the rollback leaves the persisted blob entirely at
                // its prior generation with no partial fields written.
                if (FailFlushForTesting)
                    throw new InvalidOperationException("Injected flush failure (test-only)");

                // Re-check the drop fence as late as possible: a DROP TABLE that raced this flush
                // deleted the persisted key, and committing now would resurrect it as an orphan.
                if (entry.Dropped)
                {
                    await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
                    return;
                }

                tx.TrackModified(kahunaKey, KeyValueDurability.Persistent);
                await database.Transactions.CommitAsync(tx).ConfigureAwait(false);

                // Advance the baselines: everything up to this snapshot is now reflected in the
                // persisted blob and must not be re-added by the next delta-merge.
                entry.FlushedRowCount  = snapshot.RowCount;
                entry.FlushedMutations = snapshot.MutationsSinceAnalyze;
                entry.FlushedIndexEntries = indexSnapshot is not null
                    ? new Dictionary<string, long>(indexSnapshot, StringComparer.Ordinal)
                    : new Dictionary<string, long>(StringComparer.Ordinal);
            }
            else
            {
                if (absolute)
                    Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);
                await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
            }
        }
        catch
        {
            if (absolute)
                Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Merges this node's local statistics snapshot onto the currently persisted blob for the
    /// counter fields (persisted value + this node's unflushed delta, floored at zero), takes
    /// the widest min/max union, and resolves histograms/NDV by whichever side has the newest
    /// <c>LastAnalyzedAt</c>. Runs under the flush's exclusive key lock, so the read-merge-write
    /// is atomic with respect to other nodes' flushes.
    /// </summary>
    private static TableStatistics MergeForFlush(TableStatistics local, TableStatistics persisted, Entry entry)
    {
        long persistedRow = persisted.RowCount >= 0 ? persisted.RowCount : 0;

        TableStatistics merged = new()
        {
            ContentsGeneration = local.ContentsGeneration,
            ColumnKeyForm = TableStatistics.ColumnIdKeys,
            RowCount = Math.Max(0, persistedRow + (local.RowCount - entry.FlushedRowCount)),
            MutationsSinceAnalyze = Math.Max(0,
                Math.Max(0, persisted.MutationsSinceAnalyze) + (local.MutationsSinceAnalyze - entry.FlushedMutations)),
        };

        // Index counts: persisted base + this node's unflushed delta per index. Indexes only the
        // other node knows about are preserved; indexes only we know about start from our value.
        Dictionary<string, long> indexCounts = new(StringComparer.Ordinal);
        if (persisted.IndexEntryCounts is not null)
        {
            foreach (KeyValuePair<string, long> kv in persisted.IndexEntryCounts)
                indexCounts[kv.Key] = kv.Value;
        }
        if (local.IndexEntryCounts is not null)
        {
            foreach (KeyValuePair<string, long> kv in local.IndexEntryCounts)
            {
                entry.FlushedIndexEntries.TryGetValue(kv.Key, out long flushed);
                indexCounts.TryGetValue(kv.Key, out long persistedCount);
                indexCounts[kv.Key] = Math.Max(0, persistedCount + (kv.Value - flushed));
            }
        }
        merged.IndexEntryCounts = indexCounts.Count > 0 ? indexCounts : null;

        // Histograms / NDV / analyzed-at travel together: whichever side ran ANALYZE most
        // recently wins wholesale (they are one generation, never field-mixed).
        bool persistedAnalyzeNewer = persisted.LastAnalyzedAt.CompareTo(local.LastAnalyzedAt) > 0;
        TableStatistics analyzeSource = persistedAnalyzeNewer ? persisted : local;
        merged.Histograms     = analyzeSource.Histograms;
        merged.ColumnNdv      = analyzeSource.ColumnNdv;
        merged.KeyNdv         = analyzeSource.KeyNdv;
        merged.ColumnNullFraction = analyzeSource.ColumnNullFraction;
        merged.LastAnalyzedAt = analyzeSource.LastAnalyzedAt;

        // Min/max: widest union of both sides — advisory bounds, so widening is always safe and
        // the next ANALYZE re-narrows any delete drift.
        Dictionary<string, ColumnMinMax>? colStats = null;
        if (persisted.ColumnStats is not null || local.ColumnStats is not null)
        {
            colStats = new Dictionary<string, ColumnMinMax>(StringComparer.Ordinal);

            if (persisted.ColumnStats is not null)
            {
                foreach (KeyValuePair<string, ColumnMinMax> kv in persisted.ColumnStats)
                    colStats[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };
            }

            if (local.ColumnStats is not null)
            {
                foreach (KeyValuePair<string, ColumnMinMax> kv in local.ColumnStats)
                {
                    if (!colStats.TryGetValue(kv.Key, out ColumnMinMax? existing))
                    {
                        colStats[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };
                        continue;
                    }

                    if (kv.Value.Min is not null && (existing.Min is null || kv.Value.Min.CompareTo(existing.Min) < 0))
                        existing.Min = kv.Value.Min;

                    if (kv.Value.Max is not null && (existing.Max is null || kv.Value.Max.CompareTo(existing.Max) > 0))
                        existing.Max = kv.Value.Max;
                }
            }
        }
        merged.ColumnStats = colStats;

        return merged;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Drop / eviction
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Evicts the in-memory statistics entry for a dropped table. Without this every table ever
    /// touched leaks an <c>Entry</c> (plus its <c>SemaphoreSlim</c>) for the process lifetime.
    /// Sets the entry's drop fence first so a background flush already holding the entry
    /// reference aborts instead of re-creating the persisted stats key after the drop.
    /// Used alone by the deferred (recoverable-orphan) DROP TABLE path, which intentionally
    /// keeps the persisted blob: a later RELINK restores the table and reloads it, and the
    /// orphan reclaimer deletes it with the rest of the table keyspace otherwise.
    /// </summary>
    public void EvictTableStats(DatabaseDescriptor database, string tableId)
    {
        if (_cache.TryRemove(CacheKey(database.Id, tableId), out Entry? entry))
            entry.Dropped = true;
    }

    /// <summary>
    /// Evicts every cached entry belonging to a database, for use when this node stops holding that
    /// database open. Returns how many entries were released.
    ///
    /// <para>Statistics are per table and the cache is process-wide, so without this the cost of
    /// having <em>once</em> served a database outlives the database being closed: its tables keep an
    /// <c>Entry</c> each — two semaphores and several dictionaries — until the process ends. Reopening
    /// reloads them from the persisted blob, which is the same thing a cold node does, so nothing is
    /// lost beyond the reload.</para>
    ///
    /// <para>Entries are fenced as dropped on the way out, exactly as a dropped table's entry is, so a
    /// background flush still holding a reference aborts instead of writing a stale view back over
    /// state another node may have advanced.</para>
    /// </summary>
    public int EvictDatabaseStats(string dbId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(dbId);

        string prefix = string.Concat(dbId, ":");
        int evicted = 0;

        foreach (string key in _cache.Keys)
        {
            if (!key.StartsWith(prefix, StringComparison.Ordinal))
                continue;

            if (_cache.TryRemove(key, out Entry? entry))
            {
                entry.Dropped = true;
                evicted++;
            }
        }

        return evicted;
    }

    /// <summary>
    /// Evicts the in-memory entry (see <see cref="EvictTableStats"/>) and deletes the persisted
    /// <c>{dbId}:stats:{tableId}</c> blob inside the caller's transaction. Used for the relation a
    /// materialized-view refresh retired. A dropped table's blob goes with its data instead: the
    /// orphan reclaimer or the purge record of the drop deletes it.
    /// </summary>
    public async Task DropTableStatsAsync(DatabaseDescriptor database, string tableId, KvTransaction tx)
    {
        EvictTableStats(database, tableId);

        string kahunaKey = KahunaKey(database.Id, tableId);

        (KeyValueResponseType lockType, _, _, _) =
            await database.Kahuna.Kahuna.LocateAndTryAcquireExclusiveLock(
                tx.TransactionId, kahunaKey, 0, KeyValueDurability.Persistent, CancellationToken.None,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()
            ).ConfigureAwait(false);

        if (lockType != KeyValueResponseType.Locked)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Failed to acquire lock on stats key '{kahunaKey}': {lockType}"
            );

        KeyValueResponseType deleteType = tx.NoteWriteAnswer(await database.Kahuna.Kahuna.LocateAndTryDeleteKeyValue(
            tx.TransactionId, kahunaKey, KeyValueDurability.Persistent, CancellationToken.None,
            coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()
        ).ConfigureAwait(false));

        if (deleteType is not (KeyValueResponseType.Deleted or KeyValueResponseType.DoesNotExist))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Failed to delete stats key '{kahunaKey}': {deleteType}"
            );

        tx.TrackModified(kahunaKey, KeyValueDurability.Persistent);
    }

    private Task LoadAndCacheAsync(DatabaseDescriptor database, TableDescriptor table)
        => EnsureLoadedAsync(database, table.Id, table.Name);

    /// <summary>
    /// The live contents generation of the relation with this id, or zero when the relation is not in
    /// the schema (dropped, or a caller that only has an id).
    /// </summary>
    /// <remarks>
    /// Resolved by id rather than by name because a relation can be renamed between a flush being
    /// scheduled and running, and because the statistics cache is keyed by id throughout. Zero is the
    /// right answer for a relation nobody can find: it matches a legacy blob, so a missing relation
    /// never causes statistics to be silently discarded.
    /// </remarks>
    /// <summary>The current columns of the relation with id <paramref name="tableId"/>, or null when it is gone.</summary>
    private static List<TableColumnSchema>? LiveColumns(DatabaseDescriptor database, string tableId)
    {
        foreach (Catalogs.Models.TableSchema candidate in database.Schema.Tables.Values)
        {
            if (string.Equals(candidate.Id, tableId, StringComparison.Ordinal))
                return candidate.Columns;
        }

        return null;
    }

    private static long LiveContentsGeneration(DatabaseDescriptor database, string tableId)
    {
        foreach (Catalogs.Models.TableSchema candidate in database.Schema.Tables.Values)
        {
            if (string.Equals(candidate.Id, tableId, StringComparison.Ordinal))
                return candidate.ContentsGeneration;
        }

        return 0;
    }

    /// <summary>
    /// Merges the persisted Kahuna base into the cached entry and marks it <c>Loaded</c>, at most
    /// once per table. Concurrent callers serialize on the entry's load lock and the losers see
    /// <c>Loaded == true</c> when they acquire it, so every caller that awaits this observes a
    /// loaded entry — an early return while a load is still in flight would let ANALYZE overwrite
    /// and flush stats that <see cref="FlushInternalAsync"/> then drops (it skips unloaded entries),
    /// and would make every getter report "no statistics" until the background load happened to
    /// finish. A failed load leaves the entry unloaded so the next caller retries.
    /// </summary>
    private async Task EnsureLoadedAsync(DatabaseDescriptor database, string tableId, string tableLabel)
    {
        string key = CacheKey(database.Id, tableId);

        if (_cache.TryGetValue(key, out Entry? existing) && existing.Loaded)
            return;

        Entry entry = _cache.GetOrAdd(key, _ => new Entry());

        await entry.LoadLock.WaitAsync().ConfigureAwait(false);

        try
        {
            if (entry.Loaded)
                return;

            if (LoadGateForTesting is { } gate)
                await gate.ConfigureAwait(false);

            long liveGeneration = LiveContentsGeneration(database, tableId);
            entry.ContentsGeneration = liveGeneration;

            TableStatistics? loaded = await LoadFromKahunaByIdAsync(database, tableId).ConfigureAwait(false);

            // A blob written for a contents generation the relation has left behind describes rows
            // that are no longer readable through this relation. Discard it: the new generation has
            // not been measured, and "unknown" is the honest answer, not the old distribution.
            if (loaded is not null && loaded.ContentsGeneration != liveGeneration)
            {
                if (_logger.IsEnabled(LogLevel.Debug))
                    _logger.LogDebug(
                        "Ignoring statistics for table {Table}: blob describes contents generation {BlobGeneration}, table is at {LiveGeneration}",
                        tableLabel, loaded.ContentsGeneration, liveGeneration);

                loaded = null;
            }

            if (loaded is not null)
            {
                // A blob written before column-id keys is keyed by names: bring it to the id keys of the live layout.
                loaded = StatisticsColumnKeys.Normalize(loaded, LiveColumns(database, tableId));

                MergeBaseIntoEntry(entry, loaded.RowCount >= 0 ? loaded.RowCount : 0);
                MergeIndexCounts(entry, loaded.IndexEntryCounts);
                MergeColumnStats(entry, loaded.ColumnStats);
                MergeHistograms(entry, loaded.Histograms);
                MergeNdv(entry, loaded.ColumnNdv, loaded.KeyNdv, loaded.ColumnNullFraction);
                MergeStaleness(entry, loaded.MutationsSinceAnalyze, loaded.LastAnalyzedAt);

                // Record the persisted base as the flush baseline: everything already in the
                // blob must not be re-added by a later delta-merge flush, while local deltas
                // accumulated before this load (merged on top above) remain unflushed.
                entry.FlushedRowCount  = loaded.RowCount >= 0 ? loaded.RowCount : 0;
                entry.FlushedMutations = Math.Max(0, loaded.MutationsSinceAnalyze);
                if (loaded.IndexEntryCounts is not null)
                    entry.FlushedIndexEntries = new Dictionary<string, long>(loaded.IndexEntryCounts, StringComparer.Ordinal);

                // A plan built while this table's estimates were still unloaded compared its
                // neighbours' real counts against the fixed default row count. Bumping the
                // statistics generation invalidates any such plan cached during the load
                // window, so the next planning of the same shape sees the real numbers.
                Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));
            }

            entry.Loaded = true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Stats load failed for table {Table}", tableLabel);
        }
        finally
        {
            entry.LoadLock.Release();
        }
    }

    private async Task<TableStatistics?> LoadFromKahunaByIdAsync(DatabaseDescriptor database, string tableId)
    {
        string kahunaKey = KahunaKey(database.Id, tableId);

        // Statistics are advisory metadata read for planning/cost estimation; a stale or
        // missing value is harmless. Use a synthetic read-only transaction (HLCTimestamp.Zero)
        // so Kahuna performs a non-transactional read-committed point read — no
        // START-TRANSACTION / ROLLBACK round-trips and no MVCC context, matching how the
        // table scan itself reads rows. Previously this opened a full interactive transaction
        // per stats load and immediately rolled it back.
        KvTransaction tx = database.Transactions.CreateReadOnlyTransaction();

        try
        {
            (KeyValueResponseType getType, ReadOnlyKeyValueEntry? entry) =
                await database.Kahuna.Kahuna.LocateAndTryGetValue(
                    tx.TransactionId, kahunaKey, -1,
                    Kommander.Time.HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, CancellationToken.None
                ).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(getType);

            if (getType == KeyValueResponseType.Get && entry?.Value is not null)
                return MetaJsonSerializer.DeserializeCompat(entry.Value, MetaJsonContext.Default.TableStatistics);

            return null;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    // Histograms/NDV are set wholesale by ANALYZE. On load, take the persisted dict when no
    // in-memory version exists yet; otherwise the in-process ANALYZE result takes precedence.
    private static void MergeHistograms(Entry entry, Dictionary<string, ColumnHistogram>? persisted)
    {
        if (persisted is null || persisted.Count == 0) return;

        lock (entry.ColumnStatsLock)
        {
            if (entry.Histograms is not null)
                return;

            entry.Histograms = new Dictionary<string, ColumnHistogram>(persisted, StringComparer.Ordinal);

            // Installing loaded histograms is a histogram publish on this node: bump the analyze
            // generation so plans cached before the load (planned rule-based, without histograms)
            // are invalidated and re-planned against the real statistics.
            Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));
        }
    }

    // Merge persisted staleness state on load. Mutations follow the same base+pending rule as
    // RowCount (any churn tracked before the load is added to the persisted base). LastAnalyzedAt
    // is taken from the persisted value only when no in-memory ANALYZE has set it this session.
    private static void MergeStaleness(Entry entry, long persistedMutations, Kommander.Time.HLCTimestamp persistedLastAnalyzedAt)
    {
        if (persistedMutations > 0)
        {
            long pending, merged;
            do
            {
                pending = Interlocked.Read(ref entry.MutationsSinceAnalyze);
                merged = Math.Max(0, persistedMutations + pending);
            } while (Interlocked.CompareExchange(ref entry.MutationsSinceAnalyze, merged, pending) != pending);
        }

        if (!persistedLastAnalyzedAt.IsNull())
        {
            lock (entry.ColumnStatsLock)
            {
                if (entry.LastAnalyzedAt.IsNull())
                    entry.LastAnalyzedAt = persistedLastAnalyzedAt;
            }
        }
    }

    private static Kommander.Time.HLCTimestamp ReadLastAnalyzedAt(Entry entry)
    {
        lock (entry.ColumnStatsLock)
            return entry.LastAnalyzedAt;
    }

    private static void MergeNdv(
        Entry entry,
        Dictionary<string, long>? persistedCol,
        Dictionary<string, long>? persistedKey,
        Dictionary<string, double>? persistedNullFraction = null)
    {
        if (persistedCol is null && persistedKey is null && persistedNullFraction is null) return;

        lock (entry.ColumnStatsLock)
        {
            if (persistedCol is { Count: > 0 })
                entry.ColumnNdv ??= new Dictionary<string, long>(persistedCol, StringComparer.Ordinal);

            if (persistedKey is { Count: > 0 })
                entry.KeyNdv ??= new Dictionary<string, long>(persistedKey, StringComparer.Ordinal);

            if (persistedNullFraction is { Count: > 0 })
                entry.ColumnNullFraction ??= new Dictionary<string, double>(persistedNullFraction, StringComparer.Ordinal);
        }
    }

    /// <summary>
    /// Replaces the in-memory row count, column min/max, and index entry counts for
    /// <paramref name="table"/> with freshly-scanned values from <c>ANALYZE</c>. Does not
    /// trigger a flush — callers must call <see cref="SetHistogramsAsync"/> or
    /// <see cref="SetNdvAsync"/> afterwards (both flush internally). Marks the entry as Loaded.
    /// </summary>
    internal void SeedColumnStats(
        DatabaseDescriptor database,
        TableDescriptor table,
        long rowCount,
        Dictionary<string, ColumnMinMax> columnStats,
        Dictionary<string, long> indexCounts)
    {
        string key = CacheKey(database.Id, table.Id);
        Entry entry = _cache.GetOrAdd(key, _ => new Entry());

        Interlocked.Exchange(ref entry.RowCount, rowCount);

        List<TableColumnSchema>? columns = table.Schema.Columns;
        lock (entry.ColumnStatsLock)
        {
            entry.ColumnStats.Clear();
            foreach (KeyValuePair<string, ColumnMinMax> kv in columnStats)
            {
                if (StatisticsColumnKeys.KeyOf(columns, kv.Key) is { } columnKey)
                    entry.ColumnStats[columnKey] = kv.Value;
            }
        }

        foreach (KeyValuePair<string, long> kv in indexCounts)
            entry.IndexEntries[kv.Key] = kv.Value;

        entry.Loaded = true;
    }

    /// <summary>
    /// Seeds a known row count for <paramref name="table"/> without a Kahuna round-trip.
    /// Marks the entry as <c>Loaded</c> so <see cref="GetRowCountEstimate"/> returns it immediately.
    /// Intended for unit tests only; do not call from production paths.
    /// </summary>
    internal void SeedRowCountForTesting(DatabaseDescriptor database, TableDescriptor table, long rowCount)
    {
        string key = CacheKey(database.Id, table.Id);
        Entry entry = _cache.GetOrAdd(key, _ => new Entry());
        Interlocked.Exchange(ref entry.RowCount, rowCount);
        entry.Loaded = true;
    }

    /// <summary>
    /// Drops the cached in-memory entry for <paramref name="table"/> so the next access
    /// reloads it from Kahuna. Intended for unit tests only.
    /// </summary>
    internal void EvictForTesting(DatabaseDescriptor database, TableDescriptor table)
        => _cache.TryRemove(CacheKey(database.Id, table.Id), out _);

    /// <summary>
    /// Test-only: when set, the next (and every) stats flush faults after staging the value but before
    /// commit, so a test can prove a failed publish leaves the persisted blob atomically unchanged.
    /// </summary>
    internal volatile bool FailFlushForTesting;

    /// <summary>
    /// Test-only: when set, every load of persisted statistics awaits this task before it reads
    /// Kahuna. A task that does not complete stands for a slow read, and a faulted task for a failed
    /// one. Null in production.
    /// </summary>
    internal volatile Task? LoadGateForTesting;

    /// <summary>
    /// When true, the join planner emits <c>MergeJoinNode</c> for any inner equi-join instead
    /// of the normal cost-based algorithm selection. Intended for unit tests only.
    /// </summary>
    internal bool ForceMergeJoinForTesting { get; set; }

    /// <summary>
    /// When true, the join planner emits <c>HashJoinNode</c> for any inner equi-join instead
    /// of the normal algorithm selection. Intended for parity-sweep tests only.
    /// </summary>
    internal bool ForceHashJoinForTesting { get; set; }

    /// <summary>
    /// When true, the join planner emits <c>NestedLoopJoinNode</c> for every inner join
    /// regardless of available indexes or equi-keys. Intended for parity-sweep tests only.
    /// </summary>
    internal bool ForceNestedLoopForTesting { get; set; }

    /// <summary>
    /// When true, the join planner emits <c>IndexNestedLoopJoinNode</c> for any inner join whose
    /// right side has a usable index, instead of the normal cost-based choice between merge, hash
    /// and index nested-loop. A join with no index match is unaffected. Intended for tests that
    /// must exercise the correlated index probe regardless of what the cost model would pick.
    /// </summary>
    internal bool ForceIndexNestedLoopForTesting { get; set; }

    /// <summary>
    /// When set, the join-order search stops after this many costed steps instead of
    /// <c>JoinEnumerator.MaxCostedStepsForEnumeration</c>, so a test can drive a small join into
    /// the greedy order. Intended for unit tests only.
    /// </summary>
    internal long? JoinSearchStepBudgetForTesting { get; set; }

    /// <summary>
    /// When set, the probe memo of an index nested-loop join holds at most this many rows instead
    /// of <c>IndexNestedLoopJoinOperator.ProbeMemoMaxRows</c>; zero turns the memo off. Intended
    /// for unit tests only: a differential test runs a join with and without the memo, and a cap
    /// test shows the memo stops growing at its limit.
    /// </summary>
    internal int? IndexProbeMemoCapacityForTesting { get; set; }

    /// <summary>
    /// Counts how many times the Grace hash join has fallen back to nested-loop for a single
    /// skewed partition that could not be split below the threshold within the recursion depth
    /// limit. Incremented by <c>GraceHashJoinOperator.JoinPartitionAsync</c>. Test-only; not thread-safe.
    /// </summary>
    internal int HashJoinNljPartitionFallbackCount { get; set; }

    /// <summary>
    /// Counts how many times a hash join routed to the Grace/hybrid partitioning path because the
    /// build side exceeded <c>CamusDBOptions.SpillEffectiveThreshold</c> with spill enabled.
    /// Incremented by <c>GraceHashJoinOperator.GraceHashJoinAsync</c>. Lets a test prove the Grace path
    /// was actually taken (vs the in-memory hash join) independent of result values. Test-only;
    /// not thread-safe.
    /// </summary>
    internal int HashJoinGracePathCount { get; set; }

    /// <summary>
    /// Counts how many times <c>QueryAggregator.AggregatePartitionAsync</c> recursively
    /// repartitioned a GROUP BY partition because its distinct-group count exceeded
    /// <c>CamusDBOptions.SpillEffectiveThreshold</c>. Lets a test prove the recursion path was
    /// taken rather than unbounded dictionary growth. Test-only; not thread-safe.
    /// </summary>
    internal int GroupByPartitionRecursionCount { get; set; }

    /// <summary>
    /// Counts how many times <c>InSubqueryExecutor.MaterializeAsync</c> overflowed the
    /// in-memory buffer to a spill file when collecting the value set for an uncorrelated
    /// IN/NOT IN subquery. A positive value proves the spill path was taken rather than
    /// accumulating all values in a plain <c>List&lt;ColumnValue&gt;</c>. Test-only; not thread-safe.
    /// </summary>
    internal int InSubqueryValueListSpillCount { get; set; }

    /// <summary>
    /// Tracks the largest single batch size passed to
    /// <see cref="KvTableStore.DeleteRowsBatch"/> during a DELETE operation. When the DELETE
    /// mutation phase runs in bounded chunks this value never exceeds the configured chunk
    /// size. A value larger than the chunk size proves the unbounded single-batch path was
    /// taken. Test-only; not thread-safe.
    /// </summary>
    internal int DeleteBatchMaxChunkSeen { get; set; }

    /// <summary>
    /// Tracks the largest column count of any record the DELETE or UPDATE mutation phase drained
    /// from its locate match-set buffer. Measured at drain time, so it reports what the buffer
    /// actually retained in memory (or round-tripped through a spill file), not what a producer
    /// claimed to append. DELETE and UPDATE buffer row-id-only records — the mutation phase locks
    /// each row, reads it again and evaluates the SET expressions against that read — so this stays
    /// 0; a positive value proves a scanned row (potentially borrowed-backed, pinning its full KV
    /// bytes) was retained past the locate scan. Test-only; not thread-safe.
    /// </summary>
    internal int DmlLocateBufferMaxColumnsSeen { get; set; }

    private static string CacheKey(string dbId, string tableId)
        => string.Concat(dbId, ":", tableId);

    private static string KahunaKey(string dbId, string tableId)
        => string.Concat(dbId, ":stats:", tableId);
}
