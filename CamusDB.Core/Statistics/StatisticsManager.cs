
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Linq;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Meta;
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
/// <para><b>Several nodes, one blob.</b> Each node counts the changes it runs itself
/// (<see cref="Entry.OwnRows"/> and its siblings) and adds them to the stored blob in a flush. A flush
/// reads the blob under a lock, so it also learns what the other nodes added, and the node takes those
/// values over (<see cref="TakeOver"/>). A node that does not flush learns them from a read in the
/// background, which a planner call starts when the node's copy is old (<see cref="RefreshIfDue"/>).
/// A table that nobody queries is not read.</para>
///
/// Thread-safety:
///   The node's own counters are updated with <see cref="Interlocked"/> operations and never set by a
///   flush or a refresh. The stored part is an immutable <see cref="SyncedCounters"/> that the holder of
///   <see cref="Entry.FlushLock"/> replaces as a whole.
///   <see cref="Entry.ColumnStats"/> is protected by <see cref="Entry.ColumnStatsLock"/>
///   (read-modify-write on struct fields requires a lock).
///   Flushes and refreshes are fire-and-forget; at most one runs per table at a time.
///
/// Key layout in Kahuna: <c>{dbId}:stats:{tableId}</c> where <c>dbId</c> is
/// <see cref="CamusDB.Core.CommandsExecutor.Models.DatabaseDescriptor.Id"/> — the opaque
/// identifier, not the user-facing name, so keys are stable across future renames.
/// </summary>
public sealed class StatisticsManager
{
    /// <summary>
    /// The statistics of one table as this node knows them. The row, mutation and index counts are the
    /// sum of two parts with different writers: the changes this node ran (<see cref="OwnRows"/>,
    /// <see cref="OwnMutations"/>, <see cref="OwnIndexEntries"/>), which only row tracking moves, and
    /// <see cref="Synced"/>, which only the holder of <see cref="FlushLock"/> replaces.
    /// </summary>
    internal sealed class Entry
    {
        // The changes this node ran since the entry was created. Updated with Interlocked. They start
        // before the stored blob is loaded, and a load, a flush or a refresh never sets them.
        public long OwnRows;
        public long OwnMutations;
        public readonly ConcurrentDictionary<string, long> OwnIndexEntries = new(StringComparer.Ordinal);

        // The stored values this node last saw, and how much of its own changes they include.
        public volatile SyncedCounters Synced = SyncedCounters.None;

        // The value of this node's clock at the first and at the last change that no flush has written
        // yet; the first is 0 when there is none. A flush compares them with the time of an ANALYZE that
        // another node published (see ShareCommittedAfter).
        public long FirstChangeAt;
        public long LastChangeAt;

        // true once the stored blob was read (or found absent), so the counts are totals.
        public bool Loaded;

        // Serializes the Kahuna base load for this table. A concurrent caller waits for the
        // in-flight load instead of returning early: returning while Loaded is still false would
        // let the caller mutate and flush an entry whose base has not been merged yet, and
        // FlushInternalAsync silently drops writes for a not-yet-loaded entry.
        public readonly SemaphoreSlim LoadLock = new(1, 1);

        // Environment.TickCount64 of the end of the last scheduled flush. 0 = none yet.
        public long LastFlushTicks;

        // 1 while a flush cycle owns this table; 0 otherwise.
        public int FlushPending;

        // Scheduled flushes that failed in a row. Written by the flush cycle that owns the table.
        public int FailedFlushes;

        // The last background load started for this entry, with its start time (see StartLoadIfDue).
        // Rate-limits load retries: without it, a persistently failing Kahuna load (all attempts
        // serialized on LoadLock) becomes a per-query task storm. A caller that waits for the load
        // joins this one instead of starting another. Written under LoadStartLock.
        public volatile LoadAttempt? LastLoadAttempt;

        // Elects the one caller that starts the next background load.
        public readonly object LoadStartLock = new();

        // Environment.TickCount64 of the last time this node read or wrote the stored blob.
        public long LastSyncTicks;

        // Environment.TickCount64 of the last time the stored blob is known to have changed: a flush of
        // this node, or a refresh that found something new. 0 = none yet. For one refresh interval after
        // it, a refresh is due after one flush interval (see IsRefreshDue).
        public long LastStoredChangeTicks;

        // Revision of the stored blob at the last refresh, or -1 when the blob may have a newer one
        // than this node read. A refresh that finds the same revision decodes nothing.
        public long SyncedRevision = -1;

        // 1 while a background refresh of this entry runs; 0 otherwise.
        public int RefreshRunning;

        // Rows that takeovers added to (or removed from) this node's view since the last change of
        // AnalyzeGeneration. Guarded by ColumnStatsLock.
        public long RowsTakenOverSinceGeneration;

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

        // HLC timestamp the last successful ANALYZE read. Of two analyses the later one wins.
        // Guarded by ColumnStatsLock.
        public Kommander.Time.HLCTimestamp LastAnalyzedAt;

        // Generation of the statistics that cached plans depend on (see GetAnalyzeGeneration).
        public long AnalyzeGeneration;

        // Set when the table is dropped: fences a background flush already holding this entry
        // reference so it cannot re-create the persisted stats key after the drop deleted it.
        public volatile bool Dropped;

        // The relation's ContentsGeneration when this entry was loaded — i.e. which physical
        // contents these counters describe. Stamped into every flush and compared against the live
        // relation, so a blob written for a generation that has since been replaced is ignored
        // rather than believed.
        public long ContentsGeneration;

        // Held by a flush, a refresh and an ANALYZE publish, so Synced has one writer at a time.
        public readonly SemaphoreSlim FlushLock = new(1, 1);

        // 1 after an ANALYZE publish: the next flush writes this node's view as it is instead of adding
        // a change to the stored counters, because the scan counted the rows. Consumed with Interlocked.
        public int ForceAbsoluteFlush;

        // Test-only: the counts were set by a test (see SeedRowCountForTesting). A refresh or a flush
        // must not replace them with the stored ones.
        public volatile bool Seeded;

        /// <summary>The estimated row count: the stored rows plus this node's changes that are not in them. Can be negative.</summary>
        public long LiveRows
        {
            get
            {
                SyncedCounters synced = Synced;
                return synced.Stored.Rows + Interlocked.Read(ref OwnRows) - synced.OwnIncluded.Rows;
            }
        }

        /// <summary>The mutations since the last ANALYZE, by the rule of <see cref="LiveRows"/>.</summary>
        public long LiveMutations
        {
            get
            {
                SyncedCounters synced = Synced;
                return synced.Stored.Mutations + Interlocked.Read(ref OwnMutations) - synced.OwnIncluded.Mutations;
            }
        }

        /// <summary>A copy of the changes this node ran.</summary>
        public TableCounters ReadOwn() => new(
            Interlocked.Read(ref OwnRows),
            Interlocked.Read(ref OwnMutations),
            new Dictionary<string, long>(OwnIndexEntries, StringComparer.Ordinal));

        /// <summary>All counters of this node's view, by the rule of <see cref="LiveRows"/>.</summary>
        public TableCounters ReadLive()
        {
            SyncedCounters synced = Synced;
            return synced.Stored.Plus(ReadOwn().Minus(synced.OwnIncluded));
        }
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
    /// a histogram/NDV publish on this node or taken over from another one, the completion of the
    /// background load of the persisted blob, or a row count that the changes of other nodes moved by
    /// <see cref="TakenOverRowsReplanFactor"/> (0 when none happened on this node). The plan cache
    /// includes this value in its dependency fingerprint so that an ANALYZE — and the arrival of a
    /// table's first real row estimate — invalidates cached access-path and join-shape decisions;
    /// without it, the first plan per query shape would be frozen forever regardless of stats
    /// refreshes. Per-node by design: caches and stats entries are both node-local.
    ///
    /// <para>A statement whose plan is cached may read nothing but this value, so it also starts a
    /// refresh of an old entry (<see cref="RefreshIfDue"/>).</para>
    /// </summary>
    public long GetAnalyzeGeneration(DatabaseDescriptor database, TableDescriptor table)
    {
        if (!_cache.TryGetValue(CacheKey(database.Id, table.Id), out Entry? entry))
            return 0;

        RefreshIfDue(entry, database, table);

        return Volatile.Read(ref entry.AnalyzeGeneration);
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

    /// <summary>
    /// The factor by which the changes of other nodes must move this node's row count before cached plans
    /// are dropped. Two nodes that load equal shares of a table each see their half first, so the factor
    /// includes a growth to exactly twice the rows. Smaller changes keep the cached plans: a table that
    /// grows step by step drops them once per doubling and not at every flush.
    /// </summary>
    private const double TakenOverRowsReplanFactor = 2.0;

    // The shortest time between two refreshes of a table whose stored blob changed a short time ago.
    private const int MinRefreshIntervalMs = 1_000;

    // Scheduled flushes that may fail in a row before the next one waits for a new row change.
    private const int MaxFailedFlushes = 5;

    // Attempts to lock the stats key. All nodes flush a table at about the same times during a load.
    private const int StatsKeyLockAttempts = 10;

    /// <summary>A background load of one table's persisted statistics and the time it started.</summary>
    internal sealed record LoadAttempt(Task Load, long StartedTicks);

    /// <summary>
    /// Returns the estimated row count, or null while this node has not loaded the table's persisted
    /// statistics. A null answer starts a background load (<see cref="StartLoadIfDue"/>). The first
    /// open of a table waits for that load (<see cref="WaitForLoadAsync"/>), so the planner gets null
    /// only when the load ran past the wait or failed. An answer from an old copy starts a background
    /// refresh (<see cref="RefreshIfDue"/>) and does not wait for it.
    /// </summary>
    public long? GetRowCountEstimate(DatabaseDescriptor database, TableDescriptor table)
    {
        string key = CacheKey(database.Id, table.Id);
        Entry entry = _cache.GetOrAdd(key, _ => new Entry());

        if (entry.Loaded)
        {
            RefreshIfDue(entry, database, table);
            return Math.Max(0, entry.LiveRows);
        }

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
    /// Starts a background read of the stored blob when this node's copy of a loaded table is old, and
    /// returns at once: the caller goes on with the values the node has. Every planner read of a table
    /// comes through here, so the check costs two field reads and a clock tick, and one caller at a time
    /// starts a read. A table that nobody queries is never read.
    ///
    /// <para>This is how a node learns what other nodes wrote to a table that it does not write itself:
    /// their row counts and their <c>ANALYZE</c>. The nodes send each other no message for it: a late
    /// value costs plan quality and nothing else.</para>
    /// </summary>
    private void RefreshIfDue(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        if (!IsRefreshDue(entry, database.Options, Environment.TickCount64))
            return;

        if (Interlocked.CompareExchange(ref entry.RefreshRunning, 1, 0) != 0)
            return;

        _ = Task.Run(() => RefreshInBackgroundAsync(entry, database, table));
    }

    /// <summary>
    /// Whether the entry is loaded and its last read or write of the stored blob is older than
    /// <see cref="CamusDBOptions.StatsRefreshIntervalMs"/>. When the blob changed less than one such
    /// interval ago (<see cref="Entry.LastStoredChangeTicks"/>), the limit is one flush interval: during a
    /// load, the node that flushes first stores its own share only, the rest arrives with the flushes of the
    /// others, and an <c>ANALYZE</c> often follows on one of them.
    /// </summary>
    private static bool IsRefreshDue(Entry entry, CamusDBOptions options, long now)
    {
        int interval = options.StatsRefreshIntervalMs;
        if (interval <= 0 || !entry.Loaded || entry.Seeded)
            return false;

        long age = now - Interlocked.Read(ref entry.LastSyncTicks);
        if (age >= interval)
            return true;

        return now - Interlocked.Read(ref entry.LastStoredChangeTicks) < interval
            && options.StatsFlushIntervalMs >= 0
            && age >= Math.Max(MinRefreshIntervalMs, options.StatsFlushIntervalMs);
    }

    private async Task RefreshInBackgroundAsync(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        try
        {
            await RefreshAsync(entry, database, table).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Stats refresh failed for table {Table}", table.Name);
        }
        finally
        {
            Interlocked.Exchange(ref entry.RefreshRunning, 0);
        }
    }

    /// <summary>
    /// Reads the stored blob and takes its values over, when a refresh is still due once the entry's
    /// <see cref="Entry.FlushLock"/> is held: a flush that ran in the meantime did the same work.
    /// A failed read counts as a read, so the next attempt waits its interval.
    /// </summary>
    private async Task RefreshAsync(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        await entry.FlushLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (entry.Dropped || !IsRefreshDue(entry, database.Options, Environment.TickCount64))
                return;

            // A publish whose write failed left its result in memory only, and taking the stored values
            // over would undo it. Write it now instead.
            if (Volatile.Read(ref entry.ForceAbsoluteFlush) == 1)
            {
                Interlocked.Exchange(ref entry.LastSyncTicks, Environment.TickCount64);
                await FlushLockedAsync(database, table, entry).ConfigureAwait(false);
                return;
            }

            await SyncWithStoredLockedAsync(entry, database, table).ConfigureAwait(false);
        }
        finally
        {
            entry.FlushLock.Release();
        }
    }

    /// <summary>
    /// Reads the stored blob and takes its values over. The caller holds <see cref="Entry.FlushLock"/>.
    /// Changes nothing when there is no blob, when the blob or the entry describes contents the relation
    /// has left behind, when the table was dropped, and while the result of a scan waits to be written: the
    /// stored values would undo it. Throws when the store does not answer.
    /// </summary>
    private async Task SyncWithStoredLockedAsync(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        if (entry.Seeded || Volatile.Read(ref entry.ForceAbsoluteFlush) == 1)
            return;

        Interlocked.Exchange(ref entry.LastSyncTicks, Environment.TickCount64);

        ReadOnlyKeyValueEntry? stored = await ReadStoredAsync(database, table.Id).ConfigureAwait(false);

        if (stored?.Value is null || stored.Revision == entry.SyncedRevision)
            return;

        TableStatistics? persisted = MetaJsonSerializer.DeserializeCompat(stored.Value, MetaJsonContext.Default.TableStatistics);
        long liveGeneration = LiveContentsGeneration(database, table.Id);

        if (persisted is null
            || entry.Dropped
            || entry.ContentsGeneration != liveGeneration
            || persisted.ContentsGeneration != liveGeneration)
            return;

        persisted = StatisticsColumnKeys.Normalize(persisted, table.Schema.Columns);

        SyncedCounters before = entry.Synced;
        TableCounters ownIncluded = before.OwnIncluded;

        if (IsNewerAnalysis(persisted, entry))
        {
            // The scan of the other node counted some of this node's unwritten changes already.
            TableCounters own = entry.ReadOwn();
            double share = ShareCommittedAfter(
                Interlocked.Read(ref entry.FirstChangeAt), Interlocked.Read(ref entry.LastChangeAt), persisted.LastAnalyzedAt);

            if (share < 1)
                ownIncluded = own.Minus(own.Minus(before.OwnIncluded).Scaled(share));
        }

        if (TakeOver(entry, new SyncedCounters(TableCounters.Of(persisted), ownIncluded), persisted))
            Interlocked.Exchange(ref entry.LastStoredChangeTicks, Environment.TickCount64);

        entry.SyncedRevision = stored.Revision;
    }

    /// <summary>
    /// Makes <paramref name="next"/> the base of this node's counters and takes the rest of the blob it
    /// came from: the wider bounds of each column, and the histograms, distinct counts and NULL shares
    /// when their <c>ANALYZE</c> is newer than the one this node has. Returns whether the blob held
    /// anything new. The caller holds <see cref="Entry.FlushLock"/>.
    ///
    /// <para>Cached plans are dropped (<see cref="BumpGeneration"/>) for a newer analysis, and for a row
    /// count that the other nodes moved by <see cref="TakenOverRowsReplanFactor"/>. This node's own
    /// changes never count for that, so a node that is alone keeps its plans.</para>
    /// </summary>
    private static bool TakeOver(Entry entry, SyncedCounters next, TableStatistics persisted)
    {
        lock (entry.ColumnStatsLock)
        {
            TableCounters fromOthers = next.OthersPart().Minus(entry.Synced.OthersPart());
            entry.Synced = next;
            entry.RowsTakenOverSinceGeneration += fromOthers.Rows;

            MergeColumnStats(entry, persisted.ColumnStats);

            bool newerAnalysis = IsNewerAnalysis(persisted, entry);
            if (newerAnalysis)
            {
                entry.Histograms = persisted.Histograms;
                entry.ColumnNdv = persisted.ColumnNdv;
                entry.KeyNdv = persisted.KeyNdv;
                entry.ColumnNullFraction = persisted.ColumnNullFraction;
                entry.LastAnalyzedAt = persisted.LastAnalyzedAt;
            }

            long rows = Math.Max(1, entry.LiveRows);
            long rowsWithoutOthers = Math.Max(1, entry.LiveRows - entry.RowsTakenOverSinceGeneration);

            if (newerAnalysis
                || rows >= rowsWithoutOthers * TakenOverRowsReplanFactor
                || rowsWithoutOthers >= rows * TakenOverRowsReplanFactor)
                BumpGeneration(entry);

            return newerAnalysis || fromOthers.Rows != 0 || fromOthers.Mutations != 0 || fromOthers.IndexEntries.Count > 0;
        }
    }

    private static bool IsNewerAnalysis(TableStatistics persisted, Entry entry) =>
        persisted.LastAnalyzedAt.CompareTo(ReadLastAnalyzedAt(entry)) > 0;

    /// <summary>
    /// The share of this node's unwritten changes that an <c>ANALYZE</c> with a snapshot at
    /// <paramref name="scannedAt"/> did not count: 1 when all came after it, 0 when all came before it. The
    /// first and the last change are known and those between them are not, so a snapshot between the two
    /// takes the share of the time after it.
    ///
    /// <para>The stored count of a new analysis is the number of rows its scan saw. A node that loaded rows
    /// before the scan and flushes after it would add them a second time.</para>
    ///
    /// <para>The change times are readings of this node's hybrid clock, which the messages between the
    /// nodes keep close to the clock that gave the snapshot its timestamp.</para>
    /// </summary>
    internal static double ShareCommittedAfter(long firstChangeAt, long lastChangeAt, Kommander.Time.HLCTimestamp scannedAt)
    {
        if (firstChangeAt > scannedAt.L)
            return 1;

        if (firstChangeAt == 0 || lastChangeAt <= scannedAt.L)
            return 0;

        return (double)(lastChangeAt - scannedAt.L) / (lastChangeAt - firstChangeAt);
    }

    // Gives the entry a new AnalyzeGeneration, which drops the cached plans that depend on the old one.
    private static void BumpGeneration(Entry entry)
    {
        entry.RowsTakenOverSinceGeneration = 0;
        Volatile.Write(ref entry.AnalyzeGeneration, Interlocked.Increment(ref globalAnalyzeGeneration));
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

        SyncedCounters synced = entry.Synced;
        long unwritten = entry.OwnIndexEntries.GetValueOrDefault(indexName) - synced.OwnIncluded.EntriesOf(indexName);

        if (synced.Stored.IndexEntries.TryGetValue(indexName, out long stored))
            return Math.Max(0, stored + unwritten);

        // An index that the stored blob does not name: this node knows its own changes only, and a
        // negative or empty change says nothing about the size.
        return unwritten > 0 ? unwritten : null;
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

            BumpGeneration(entry);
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

            BumpGeneration(entry);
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
        return _cache.TryGetValue(key, out Entry? entry) ? Math.Max(0, entry.LiveMutations) : 0;
    }

    /// <summary>
    /// Returns true when <paramref name="table"/>'s statistics are stale enough to warrant a
    /// background <c>ANALYZE</c>, using the CockroachDB-style rule
    /// <c>mutations &gt;= fractionStaleRows · rowCount + minStaleRows</c>:
    ///
    /// <list type="bullet">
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

        return EvaluateStaleness(entry.ReadLive(), fractionStaleRows, minStaleRows);
    }

    /// <summary>
    /// The staleness arithmetic itself, over a row count and a mutation count from any source. Shared
    /// by the cached test and the cache-free probe so the two can never drift into disagreeing about
    /// what "stale" means — a probe that answered differently from the cache would make a table's
    /// eligibility for ANALYZE depend on whether this node happened to have it open.
    /// </summary>
    private static bool EvaluateStaleness(TableCounters counters, double fractionStaleRows, long minStaleRows)
    {
        if (counters.Mutations < minStaleRows)
            return false;

        return counters.Mutations >= (long)(fractionStaleRows * Math.Max(0, counters.Rows)) + minStaleRows;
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
    /// <para>The answer is the stored blob plus the changes this node has not written into it. An entry of
    /// this node alone is not enough: only one node sweeps, and its entry can miss the mutations that
    /// the other nodes flushed since it last read the blob, so a table they keep changing would never be
    /// found. The entry answers alone when the blob cannot be read, or describes other contents.</para>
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

        Entry? tracked = _cache.TryGetValue(CacheKey(dbId, tableId), out Entry? cached) && cached.Loaded ? cached : null;

        TableStatistics? persisted = null;
        try
        {
            persisted = await ReadPersistedStatisticsAsync(node, dbId, tableId, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Advisory metadata: an unreadable blob means "no evidence this table is stale", never a
            // failed discovery tick.
            _logger.LogWarning(ex, "Stats freshness probe failed for table id {TableId}", tableId);
        }

        if (tracked is null)
        {
            // Never persisted: nothing has been tracked, so nothing is stale.
            return persisted is not null
                && EvaluateStaleness(TableCounters.Of(persisted), fractionStaleRows, minStaleRows);
        }

        if (persisted is null || tracked.Seeded || persisted.ContentsGeneration != tracked.ContentsGeneration)
            return EvaluateStaleness(tracked.ReadLive(), fractionStaleRows, minStaleRows);

        TableCounters unwritten = tracked.ReadOwn().Minus(tracked.Synced.OwnIncluded);
        return EvaluateStaleness(TableCounters.Of(persisted).Plus(unwritten), fractionStaleRows, minStaleRows);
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
            Interlocked.Add(ref entry.OwnMutations, -mutationsConsumed);

        if (!analyzedAt.IsNull())
        {
            lock (entry.ColumnStatsLock)
                entry.LastAnalyzedAt = analyzedAt;
        }

        await FlushAsync(database, table).ConfigureAwait(false);
    }

    /// <summary>
    /// What this node knew about a table at the moment an <c>ANALYZE</c> scan started.
    /// <see cref="PublishAsync"/> replaces the counters with what the scan counted, and uses this to add
    /// the changes that committed while it ran and that its snapshot does not hold.
    ///
    /// <para>For this node's own changes the start is enough: they are counted apart, so what came after
    /// the start is known. For the changes of the other nodes it is not. What they flush shortly after
    /// the start can be older than the snapshot, and the scan counted those rows already. One flush
    /// interval later everything they had pending at the start is in the stored blob, and what arrives
    /// from then on is new. <see cref="SettleAnalyzeBaselineAsync"/> records that point.</para>
    /// </summary>
    public sealed class AnalyzeBaseline
    {
        /// <summary>The estimated number of rows at the start of the scan.</summary>
        public long RowCount { get; }

        /// <summary>The entry the scan measures. A truncate, a refresh or a drop replaces it.</summary>
        internal Entry Entry { get; }

        /// <summary>The changes this node had run at the start.</summary>
        internal TableCounters Own { get; }

        /// <summary><see cref="Environment.TickCount64"/> from which the baseline can settle.</summary>
        internal long SettleDueTicks { get; set; }

        /// <summary>The part of the other nodes in this node's view when the baseline settled, or null before that.</summary>
        internal TableCounters? SettledOthers { get; set; }

        /// <summary>The last analysis this node knew when the baseline settled.</summary>
        internal Kommander.Time.HLCTimestamp SettledAnalysis { get; set; }

        internal AnalyzeBaseline(Entry entry, long settleDueTicks)
        {
            RowCount = Math.Max(0, entry.LiveRows);
            Entry = entry;
            Own = entry.ReadOwn();
            SettleDueTicks = settleDueTicks;
        }
    }

    /// <summary>
    /// Captures the baseline of a table before an <c>ANALYZE</c> scan. Loads the entry first, so
    /// <see cref="AnalyzeBaseline.RowCount"/> is a total. Capture it before the snapshot of the scan is
    /// taken: the other order loses every change that commits between the two.
    /// </summary>
    public async Task<AnalyzeBaseline> CaptureAnalyzeBaselineAsync(DatabaseDescriptor database, TableDescriptor table)
    {
        await LoadByIdAsync(database, table.Id).ConfigureAwait(false);
        Entry entry = GetOrCreateEntry(database, table, CacheKey(database.Id, table.Id));

        // A pending change waits at most one interval for its flush. The second interval covers a flush
        // that is slow or meets the lock of another node. With flushes off, no point is safe.
        int flushInterval = database.Options.StatsFlushIntervalMs;
        long settleDueTicks = flushInterval < 0 ? long.MaxValue : Environment.TickCount64 + 2L * flushInterval;

        return new AnalyzeBaseline(entry, settleDueTicks);
    }

    /// <summary>
    /// Settles the baseline of a running scan once every change that was pending on another node at its
    /// start has reached the stored blob (see <see cref="AnalyzeBaseline"/>). A scan calls this at its
    /// batch boundaries: before the time and after the first success it returns at once. A scan that ends
    /// before the baseline settles publishes without the changes the other nodes flushed while it ran.
    /// </summary>
    internal async ValueTask SettleAnalyzeBaselineAsync(DatabaseDescriptor database, TableDescriptor table, AnalyzeBaseline baseline)
    {
        if (baseline.SettledOthers is not null || Environment.TickCount64 < baseline.SettleDueTicks)
            return;

        Entry entry = baseline.Entry;

        await entry.FlushLock.WaitAsync().ConfigureAwait(false);
        try
        {
            await SyncWithStoredLockedAsync(entry, database, table).ConfigureAwait(false);
            baseline.SettledAnalysis = ReadLastAnalyzedAt(entry);
            baseline.SettledOthers = entry.Synced.OthersPart();
        }
        catch (Exception ex)
        {
            baseline.SettleDueTicks = Environment.TickCount64 + LoadRetryBackoffMs;
            _logger.LogWarning(ex, "Reading the stored statistics of table {Table} during ANALYZE failed", table.Name);
        }
        finally
        {
            entry.FlushLock.Release();
        }
    }

    /// <summary>
    /// Atomically publishes one complete statistics generation from a finished <c>ANALYZE</c> scan.
    /// Three guarantees:
    ///
    /// <list type="bullet">
    ///   <item><b>Changes after the snapshot survive.</b> Row and per-index counts become what the scan
    ///   counted plus the changes that committed while it ran: those of this node since
    ///   <paramref name="baseline"/>, and those the other nodes flushed since the baseline settled
    ///   (<see cref="AnalyzeBaseline"/>). Histograms and NDV are rebuilt wholesale (they are not tracked
    ///   incrementally, so there is no change to preserve). Index counts for indexes neither scanned nor
    ///   currently writable (dropped/unreadable) are removed.</item>
    ///   <item><b>One generation, one transaction.</b> All fields are changed under the entry lock and
    ///   persisted in a single flush, so a concurrent planner and the persisted blob never observe a
    ///   mixture of old and new fields.</item>
    ///   <item><b>The later snapshot wins.</b> The result is discarded when another node published an
    ///   <c>ANALYZE</c> with a later snapshot in the meantime, and when the scan read contents that the
    ///   relation has left behind (<c>TRUNCATE</c>, a materialized-view refresh, a drop).</item>
    /// </list>
    ///
    /// <paramref name="scannedRowCount"/> and <paramref name="scannedIndexCounts"/> must come from a scan
    /// of the whole table. They replace the live counts, so the counts of a partial scan would replace
    /// the size of the table with the size of the part. <paramref name="analyzedAt"/> is the timestamp of
    /// the scan's snapshot: the other nodes use it to tell which of their unwritten changes the scan
    /// counted (<see cref="ShareCommittedAfter"/>).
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

        Entry entry = baseline.Entry;
        if (!_cache.TryGetValue(CacheKey(database.Id, table.Id), out Entry? current) || !ReferenceEquals(current, entry))
        {
            if (_logger.IsEnabled(LogLevel.Information))
                _logger.LogInformation(
                    "ANALYZE of table {Table} is not published: the contents it read were replaced while it ran", table.Name);
            return;
        }

        // Held to the end of the write: a flush or a refresh between the change and the write would take
        // the stored counters over on top of the scanned ones.
        await entry.FlushLock.WaitAsync().ConfigureAwait(false);
        try
        {
            // Take what the other nodes wrote until now. A failed read leaves the last known values.
            try
            {
                await SyncWithStoredLockedAsync(entry, database, table).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Reading the stored statistics of table {Table} before an ANALYZE publish failed", table.Name);
            }

            if (!ApplyAnalysis(
                    entry, table, scannedRowCount, scannedMinMax, scannedIndexCounts, histograms, columnNdv, keyNdv,
                    baseline, analyzedAt, columnNullFraction))
            {
                if (_logger.IsEnabled(LogLevel.Information))
                    _logger.LogInformation(
                        "ANALYZE of table {Table} is not published: another node published one with a later snapshot", table.Name);
                return;
            }

            // One flush → the whole generation reaches Kahuna in a single transaction.
            await FlushLockedAsync(database, table, entry).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Storing the ANALYZE result of table {Table} failed", table.Name);
        }
        finally
        {
            entry.FlushLock.Release();
        }
    }

    /// <summary>
    /// Replaces the statistics of <paramref name="entry"/> with the result of a scan (see
    /// <see cref="PublishAsync"/>) and marks the entry for an absolute write. Returns false, and changes
    /// nothing, when the entry has an analysis with a later snapshot. The caller holds
    /// <see cref="Entry.FlushLock"/>.
    /// </summary>
    private static bool ApplyAnalysis(
        Entry entry,
        TableDescriptor table,
        long scannedRowCount,
        Dictionary<string, ColumnMinMax> scannedMinMax,
        Dictionary<string, long> scannedIndexCounts,
        Dictionary<string, ColumnHistogram> histograms,
        Dictionary<string, long> columnNdv,
        Dictionary<string, long>? keyNdv,
        AnalyzeBaseline baseline,
        Kommander.Time.HLCTimestamp analyzedAt,
        Dictionary<string, double>? columnNullFraction)
    {
        HashSet<string> writableIndexNames = new(StringComparer.Ordinal);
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
            if (!analyzedAt.IsNull() && entry.LastAnalyzedAt.CompareTo(analyzedAt) > 0)
                return false;

            entry.Synced = CountersOfAnalysis(entry, scannedRowCount, scannedIndexCounts, writableIndexNames, baseline);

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

            if (!analyzedAt.IsNull())
                entry.LastAnalyzedAt = analyzedAt;

            entry.Loaded = true;
            entry.Seeded = false;

            // New histogram/NDV generation published: cached plan decisions made against the
            // old statistics are now invalid (the plan cache carries this generation in its deps).
            BumpGeneration(entry);

            // The scan reconciled the true counts, so the next flush must overwrite the
            // persisted counters with this node's view instead of adding a change to them.
            Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);
        }

        return true;
    }

    /// <summary>
    /// The base of the counters after an <c>ANALYZE</c>: what the scan counted, plus what the other nodes
    /// flushed since the baseline settled. This node's own changes are included up to the baseline, so
    /// those that came later stay on top of it. The mutation counter starts again at zero in the same way.
    ///
    /// <para>The changes of the other nodes are left out when the baseline did not settle, or when another
    /// analysis was taken over since then: what arrived includes the correction of that one.</para>
    /// </summary>
    private static SyncedCounters CountersOfAnalysis(
        Entry entry,
        long scannedRowCount,
        Dictionary<string, long> scannedIndexCounts,
        HashSet<string> writableIndexNames,
        AnalyzeBaseline baseline)
    {
        TableCounters others = baseline.SettledOthers is { } settled && baseline.SettledAnalysis.CompareTo(entry.LastAnalyzedAt) == 0
            ? entry.Synced.OthersPart().Minus(settled)
            : TableCounters.Zero;

        TableCounters own = entry.ReadOwn();
        TableCounters live = entry.Synced.Stored.Plus(own.Minus(entry.Synced.OwnIncluded));

        Dictionary<string, long> storedIndexes = new(StringComparer.Ordinal);
        Dictionary<string, long> ownIncluded = new(own.IndexEntries, StringComparer.Ordinal);

        foreach ((string name, long scanned) in scannedIndexCounts)
        {
            storedIndexes[name] = scanned + others.EntriesOf(name);
            ownIncluded[name] = baseline.Own.EntriesOf(name);
        }

        // An index that takes writes and was not scanned (its backfill runs) keeps its count. Any other
        // index the scan did not see is gone: it stays out of the stored counts, and including all of this
        // node's changes for it leaves nothing that a later flush would write under its name.
        foreach (string name in live.IndexEntries.Keys)
        {
            if (!scannedIndexCounts.ContainsKey(name) && writableIndexNames.Contains(name))
                storedIndexes[name] = live.EntriesOf(name);
        }

        return new SyncedCounters(
            new TableCounters(scannedRowCount + others.Rows, others.Mutations, storedIndexes),
            new TableCounters(baseline.Own.Rows, baseline.Own.Mutations, ownIncluded));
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
        Entry entry = AddRows(database, table, delta);
        Interlocked.Add(ref entry.OwnMutations, delta);
        NoteChange(entry, database);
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

        Entry entry = AddRows(database, table, delta);
        Interlocked.Add(ref entry.OwnMutations, delta);

        // Collect the set of writable indexes once to avoid repeated dict lookup.
        IReadOnlyList<TableIndexSchema> writableIndexes = GetWritableIndexes(table);

        List<TableColumnSchema>? columns = table.Schema.Columns;
        foreach (Dictionary<string, ColumnValue> row in rowValues)
            ApplyInsertStats(entry, writableIndexes, columns, row);

        NoteChange(entry, database);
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

        // The counts can go below zero here: the rows of another node may not have reached this node yet.
        // The floor is at the readers and in the stored blob.
        Entry entry = AddRows(database, table, -delta);
        Interlocked.Add(ref entry.OwnMutations, delta);

        foreach (TableIndexSchema index in GetWritableIndexes(table))
            entry.OwnIndexEntries.AddOrUpdate(index.Name, -delta, (_, cur) => cur - delta);

        NoteChange(entry, database);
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
        {
            Entry updated = GetOrCreateEntry(database, table, CacheKey(database.Id, table.Id));
            Interlocked.Add(ref updated.OwnMutations, delta);
            NoteChange(updated, database);
        }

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

        // Stamped with the generation of the swapped-in contents: a flush drops an entry that describes
        // any other generation, so without the stamp these counts would never be stored.
        Entry adopted = new()
        {
            Loaded = true,
            ContentsGeneration = LiveContentsGeneration(database, target.Id),
            LastSyncTicks = Environment.TickCount64,
        };

        if (source is not null)
        {
            adopted.Synced = new SyncedCounters(source.ReadLive().FlooredAtZero(), TableCounters.Zero);

            lock (source.ColumnStatsLock)
            {
                foreach (KeyValuePair<string, ColumnMinMax> kv in source.ColumnStats)
                    adopted.ColumnStats[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };
            }
        }
        else
        {
            // Nothing was tracked — a rebuild that wrote no rows. Its row count is known and exact.
            long rows = Math.Max(0, refreshedRowCount);
            adopted.Synced = new SyncedCounters(new TableCounters(rows, rows, TableCounters.Zero.IndexEntries), TableCounters.Zero);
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
    /// live entry, which includes mutations not yet flushed. When that entry is old, the stored blob is
    /// read first, so the answer includes what the other nodes stored since (the planner gets the old
    /// values and does not wait, see <see cref="RefreshIfDue"/>). A table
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
            {
                if (IsRefreshDue(loaded, database.Options, Environment.TickCount64))
                    await RefreshForDisplayAsync(loaded, database, table).ConfigureAwait(false);

                return WithColumnNames(SnapshotEntry(loaded), table.Schema.Columns);
            }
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

    private async Task RefreshForDisplayAsync(Entry entry, DatabaseDescriptor database, TableDescriptor table)
    {
        try
        {
            await RefreshAsync(entry, database, table).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Stats refresh for display failed for table {Table}", table.Name);
        }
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

        TableCounters live = entry.ReadLive().FlooredAtZero();

        return new TableStatisticsView
        {
            RowCount = live.Rows,
            IndexEntryCounts = live.IndexEntries,
            ColumnStats = columnStats,
            Histograms = histograms,
            ColumnNdv = columnNdv,
            KeyNdv = keyNdv,
            MutationsSinceAnalyze = live.Mutations,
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

    /// <summary>
    /// Adds <paramref name="delta"/> to the rows this node changed and returns the entry. The first change of
    /// a table this node does not track yet starts the load of its stored statistics.
    /// </summary>
    private Entry AddRows(DatabaseDescriptor database, TableDescriptor table, long delta)
    {
        string key = CacheKey(database.Id, table.Id);

        bool isFirstEntry = false;
        Entry entry = _cache.GetOrAdd(key, _ =>
        {
            isFirstEntry = true;
            return new Entry();
        });

        Interlocked.Add(ref entry.OwnRows, delta);

        if (isFirstEntry)
            _ = StartLoadIfDue(entry, database, table);

        return entry;
    }

    /// <summary>
    /// Records the time of a change, after its counters moved. The order matters: a flush clears
    /// <see cref="Entry.FirstChangeAt"/> before it reads the counters, so a change it did not see leaves
    /// a time behind, and the flush cycle runs again for it.
    /// </summary>
    private static void NoteChange(Entry entry, DatabaseDescriptor database)
    {
        long at = Math.Max(1, database.Kahuna.Raft.HybridLogicalClock.CurrentL);

        Interlocked.Exchange(ref entry.LastChangeAt, at);
        if (Interlocked.Read(ref entry.FirstChangeAt) == 0)
            Interlocked.CompareExchange(ref entry.FirstChangeAt, at, 0);
    }

    private Entry GetOrCreateEntry(DatabaseDescriptor database, TableDescriptor table, string key) =>
        _cache.GetOrAdd(key, _ => new Entry());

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
                entry.OwnIndexEntries.AddOrUpdate(index.Name, addValue: 1, updateValueFactory: static (_, c) => c + 1);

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

    private static void MergeColumnStats(Entry entry, Dictionary<string, ColumnMinMax>? persisted)
    {
        if (persisted is null) return;

        lock (entry.ColumnStatsLock)
            WidenBounds(entry.ColumnStats, persisted);
    }

    // Widens each bound of target to include the bounds of other.
    private static void WidenBounds(Dictionary<string, ColumnMinMax> target, Dictionary<string, ColumnMinMax> other)
    {
        foreach (KeyValuePair<string, ColumnMinMax> kv in other)
        {
            if (!target.TryGetValue(kv.Key, out ColumnMinMax? existing))
            {
                target[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };
                continue;
            }

            if (kv.Value.Min is not null && (existing.Min is null || kv.Value.Min.CompareTo(existing.Min) < 0))
                existing.Min = kv.Value.Min;

            if (kv.Value.Max is not null && (existing.Max is null || kv.Value.Max.CompareTo(existing.Max) > 0))
                existing.Max = kv.Value.Max;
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

        _ = Task.Run(() => RunScheduledFlushAsync(entry, database, table, interval));
    }

    /// <summary>
    /// Waits for the flush interval of the table to pass and flushes. Schedules itself again when a change
    /// came while the flush ran, because that change found a pending flush and scheduled none, and when the
    /// flush failed. Without this the last changes of a load could stay on this node: no later statement
    /// would flush them, and the other nodes would never count them. After <see cref="MaxFailedFlushes"/>
    /// failures in a row the next row change starts the cycle again.
    /// </summary>
    private async Task RunScheduledFlushAsync(Entry entry, DatabaseDescriptor database, TableDescriptor table, int interval)
    {
        bool flushed = false;

        try
        {
            if (interval > 0)
            {
                long elapsed = Environment.TickCount64 - Interlocked.Read(ref entry.LastFlushTicks);
                long wait = interval - elapsed;
                if (wait > 0)
                    await Task.Delay((int)Math.Min(wait, interval)).ConfigureAwait(false);
            }

            // The first write of a table on this node can get here before the load of its stored
            // statistics, and an entry that is not loaded is not flushed.
            if (!entry.Loaded && !entry.Dropped)
                await LoadAndCacheAsync(database, table).ConfigureAwait(false);

            await FlushInternalAsync(database, table).ConfigureAwait(false);
            flushed = entry.Loaded;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Stats flush failed for table {Table}", table.Name);
        }
        finally
        {
            entry.FailedFlushes = flushed ? 0 : entry.FailedFlushes + 1;
            Interlocked.Exchange(ref entry.LastFlushTicks, Environment.TickCount64);
            Interlocked.Exchange(ref entry.FlushPending, 0);
        }

        if (!entry.Dropped && entry.FailedFlushes < MaxFailedFlushes && Interlocked.Read(ref entry.FirstChangeAt) != 0)
            ScheduleFlush(database, table);
    }

    private async Task FlushInternalAsync(DatabaseDescriptor database, TableDescriptor table)
    {
        string cacheKey = CacheKey(database.Id, table.Id);
        if (!_cache.TryGetValue(cacheKey, out Entry? entry))
            return;

        if (!entry.Loaded || entry.Dropped)
            return;

        // Serialize flushes per entry: the synced counters must have a single writer, and an
        // explicit FlushAsync (close hook) can otherwise run concurrently with a scheduled
        // background flush.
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

    /// <summary>
    /// Writes this node's part of the statistics into the stored blob, in one transaction under the
    /// exclusive lock of the stats key, and takes the result over. The caller holds
    /// <see cref="Entry.FlushLock"/>.
    ///
    /// <para>The counters are read, added to and written back: the stored value plus this node's changes
    /// since its last flush. The merged value is the total of all nodes, so the entry takes it over after
    /// the commit (<see cref="TakeOver"/>) at no extra read. An entry with the result of a scan
    /// (<see cref="Entry.ForceAbsoluteFlush"/>) writes its own view instead.</para>
    ///
    /// <para>Throws when the write did not happen. The changes then stay with the entry, and the next
    /// flush writes them.</para>
    /// </summary>
    private async Task FlushLockedAsync(DatabaseDescriptor database, TableDescriptor table, Entry entry)
    {
        // Cleared before the counters are read: see NoteChange. A failure puts it back.
        long firstChangeAt = Interlocked.Exchange(ref entry.FirstChangeAt, 0);
        long lastChangeAt = Interlocked.Read(ref entry.LastChangeAt);

        // The counters in this entry were measured against a generation the relation has since left.
        // Writing them would republish the very distribution the swap invalidated, under a stamp that
        // makes it look current. The eviction the replicated apply performs normally prevents this;
        // this covers a flush that was already past that point.
        if (entry.ContentsGeneration != LiveContentsGeneration(database, table.Id))
            return;

        TableCounters own = entry.ReadOwn();
        TableStatistics snapshot = SnapshotForFlush(entry);

        // Consume the ANALYZE overwrite flag; restored below when the write did not happen, so the
        // next flush has the same semantics.
        bool scanned = Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 0) == 1;
        bool written = false;
        KvTransaction? tx = null;

        try
        {
            string kahunaKey = KahunaKey(database.Id, table.Id);

            // Background priority: flushing the statistics blob is maintenance, not user work, so it
            // yields the door to foreground traffic on a saturated node. A deferred flush costs only
            // optimizer freshness.
            tx = await database.Transactions.BeginAsync(
                CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
                priority: TransactionPriority.Background
            ).ConfigureAwait(false);

            // The nodes that load a table together start their flushes together, so the key is often
            // held for a moment by another one.
            await CatalogKeyLock.AcquireExclusiveAsync(
                database.Kahuna.Kahuna, tx, kahunaKey, StatsKeyLockAttempts, "statistics").ConfigureAwait(false);

            // A blob of another contents generation is not a base for this one: it is overwritten.
            TableStatistics? persisted = scanned || entry.Seeded
                ? null
                : await ReadStoredForFlushAsync(database, table, tx, kahunaKey, entry.ContentsGeneration).ConfigureAwait(false);

            (TableStatistics toWrite, SyncedCounters synced) = MergeForFlush(entry, snapshot, own, persisted, firstChangeAt, lastChangeAt);

            byte[] bytes = MetaJsonSerializer.Serialize(toWrite, MetaJsonContext.Default.TableStatistics);

            // Fold the write into the coordinator working set so the commit persists the stats blob; a
            // fresh id per call is sufficient (no retry loop here).
            KeyValueResponseType setType = tx.NoteWriteAnswer(await database.Kahuna.Kahuna.LocateAndTrySetKeyValue(
                tx.TransactionId, kahunaKey, bytes, null, -1,
                KeyValueFlags.Set, 0,
                KeyValueDurability.Persistent, CancellationToken.None,
                coordinatorKey: tx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()
            ).ConfigureAwait(false));

            if (setType != KeyValueResponseType.Set)
                throw new CamusDBException(
                    CamusDBErrorCodes.TransactionMustRetry, $"Failed to write stats key '{kahunaKey}': {setType}");

            // Test-only: fault after the value is staged but before commit, to prove the publish
            // is a single atomic transaction — the rollback leaves the persisted blob entirely at
            // its prior generation with no partial fields written.
            if (FailFlushForTesting)
                throw new InvalidOperationException("Injected flush failure (test-only)");

            // Re-check the drop fence as late as possible: a DROP TABLE that raced this flush
            // deleted the persisted key, and committing now would resurrect it as an orphan.
            if (entry.Dropped)
                return;

            tx.TrackModified(kahunaKey, KeyValueDurability.Persistent);
            await database.Transactions.CommitAsync(tx).ConfigureAwait(false);
            written = true;

            TakeOver(entry, synced, toWrite);

            // This write has a revision this node did not see, so the next refresh reads the blob whole.
            // The other nodes are likely to write the same table, so that refresh is due soon.
            entry.SyncedRevision = -1;
            Interlocked.Exchange(ref entry.LastStoredChangeTicks, Environment.TickCount64);
            Interlocked.Exchange(ref entry.LastSyncTicks, Environment.TickCount64);
        }
        finally
        {
            if (!written)
            {
                if (scanned)
                    Interlocked.Exchange(ref entry.ForceAbsoluteFlush, 1);

                if (firstChangeAt != 0)
                    Interlocked.Exchange(ref entry.FirstChangeAt, firstChangeAt);

                if (tx is not null)
                    await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// The fields of a flush that are copies of the entry: bounds, histograms, distinct counts, NULL
    /// shares and stamps. <see cref="MergeForFlush"/> fills in the counters. Copied under the column
    /// lock to avoid partial reads.
    /// </summary>
    private static TableStatistics SnapshotForFlush(Entry entry)
    {
        lock (entry.ColumnStatsLock)
        {
            return new TableStatistics
            {
                ColumnStats = entry.ColumnStats.Count > 0 ? CopyBounds(entry.ColumnStats) : null,

                // Histograms and NDV dicts are replaced wholesale by ANALYZE — the references suffice.
                Histograms            = entry.Histograms is { Count: > 0 } ? entry.Histograms : null,
                ColumnNdv             = entry.ColumnNdv is { Count: > 0 } ? entry.ColumnNdv : null,
                KeyNdv                = entry.KeyNdv is { Count: > 0 } ? entry.KeyNdv : null,
                ColumnNullFraction    = entry.ColumnNullFraction is { Count: > 0 } ? entry.ColumnNullFraction : null,
                LastAnalyzedAt        = entry.LastAnalyzedAt,
                ContentsGeneration    = entry.ContentsGeneration,
                ColumnKeyForm         = TableStatistics.ColumnIdKeys,
            };
        }
    }

    private static Dictionary<string, ColumnMinMax> CopyBounds(Dictionary<string, ColumnMinMax> bounds)
    {
        Dictionary<string, ColumnMinMax> copy = new(bounds.Count, StringComparer.Ordinal);
        foreach (KeyValuePair<string, ColumnMinMax> kv in bounds)
            copy[kv.Key] = new ColumnMinMax { Min = kv.Value.Min, Max = kv.Value.Max };

        return copy;
    }

    /// <summary>
    /// Reads the stored blob inside the transaction of a flush, which holds its lock. Null when there is
    /// none, or when it describes other contents than <paramref name="contentsGeneration"/>.
    /// </summary>
    private static async Task<TableStatistics?> ReadStoredForFlushAsync(
        DatabaseDescriptor database, TableDescriptor table, KvTransaction tx, string kahunaKey, long contentsGeneration)
    {
        (KeyValueResponseType getType, ReadOnlyKeyValueEntry? stored) =
            await KahunaRetryPolicy.RetryOnMustRetry(
                static read => read.Kahuna.LocateAndTryGetValue(
                    read.TransactionId, read.Key, -1,
                    Kommander.Time.HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, CancellationToken.None),
                (database.Kahuna.Kahuna, tx.TransactionId, Key: kahunaKey),
                CancellationToken.None
            ).ConfigureAwait(false);

        ThrowIfUnanswered(getType, kahunaKey);

        if (getType != KeyValueResponseType.Get || stored?.Value is null)
            return null;

        TableStatistics? persisted = MetaJsonSerializer.DeserializeCompat(stored.Value, MetaJsonContext.Default.TableStatistics);

        return persisted is not null && persisted.ContentsGeneration == contentsGeneration
            ? StatisticsColumnKeys.Normalize(persisted, table.Schema.Columns)
            : null;
    }

    /// <summary>
    /// Builds the blob a flush writes, and the point this node is synced to when the write commits.
    ///
    /// <para>The counters are the stored ones plus this node's unwritten changes, floored at zero. What the
    /// floor cuts off stays with the node: it deleted rows that another node inserted and has not flushed
    /// yet, and the next flush sets the change off against them. Min and max are the widest union of both
    /// sides. Histograms, distinct counts and NULL shares are those of the later <c>ANALYZE</c>, as one
    /// set. When that is the stored one, the changes its scan counted already are left out
    /// (<see cref="ShareCommittedAfter"/>).</para>
    ///
    /// <para>Runs under the exclusive lock of the stats key, so the read, the merge and the write are atomic
    /// with respect to the flushes of the other nodes. With no <paramref name="persisted"/> blob the view of
    /// this node is written as it is.</para>
    /// </summary>
    private static (TableStatistics ToWrite, SyncedCounters Synced) MergeForFlush(
        Entry entry,
        TableStatistics local,
        TableCounters own,
        TableStatistics? persisted,
        long firstChangeAt,
        long lastChangeAt)
    {
        SyncedCounters synced = entry.Synced;
        TableCounters unwritten = own.Minus(synced.OwnIncluded);
        TableCounters stored = synced.Stored;
        TableStatistics merged = local;

        if (persisted is not null)
        {
            stored = TableCounters.Of(persisted);

            if (persisted.LastAnalyzedAt.CompareTo(local.LastAnalyzedAt) > 0)
            {
                merged = persisted;

                double share = ShareCommittedAfter(firstChangeAt, lastChangeAt, persisted.LastAnalyzedAt);
                if (share < 1)
                    unwritten = unwritten.Scaled(share);
            }
        }

        TableCounters total = stored.Plus(unwritten);
        TableCounters floored = total.FlooredAtZero();

        TableStatistics toWrite = new()
        {
            RowCount              = floored.Rows,
            IndexEntryCounts      = floored.IndexEntries.Count > 0 ? floored.IndexEntries : null,
            MutationsSinceAnalyze = floored.Mutations,
            ColumnStats           = UnionOfBounds(persisted?.ColumnStats, local.ColumnStats),
            Histograms            = merged.Histograms,
            ColumnNdv             = merged.ColumnNdv,
            KeyNdv                = merged.KeyNdv,
            ColumnNullFraction    = merged.ColumnNullFraction,
            LastAnalyzedAt        = merged.LastAnalyzedAt,
            ContentsGeneration    = local.ContentsGeneration,
            ColumnKeyForm         = TableStatistics.ColumnIdKeys,
        };

        return (toWrite, new SyncedCounters(floored, own.Minus(total.Minus(floored))));
    }

    // Min/max: widest union of both sides — advisory bounds, so widening is always safe and the next
    // ANALYZE re-narrows any delete drift.
    private static Dictionary<string, ColumnMinMax>? UnionOfBounds(
        Dictionary<string, ColumnMinMax>? persisted, Dictionary<string, ColumnMinMax>? local)
    {
        if (persisted is null)
            return local;

        Dictionary<string, ColumnMinMax> union = CopyBounds(persisted);
        if (local is not null)
            WidenBounds(union, local);

        return union;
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

            long liveGeneration = LiveContentsGeneration(database, tableId);
            entry.ContentsGeneration = liveGeneration;

            ReadOnlyKeyValueEntry? stored = await ReadStoredAsync(database, tableId).ConfigureAwait(false);
            TableStatistics? loaded = stored?.Value is null
                ? null
                : MetaJsonSerializer.DeserializeCompat(stored.Value, MetaJsonContext.Default.TableStatistics);

            // An ANALYZE published while this read ran, after an earlier load had failed. Its counts are
            // the newer ones.
            if (entry.Loaded)
                return;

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

                // The blob is the base of the counters. The changes this node ran before the load are not
                // in it, so they stay on top of it and the next flush writes them.
                entry.Synced = new SyncedCounters(TableCounters.Of(loaded), TableCounters.Zero);
                entry.SyncedRevision = stored!.Revision;

                MergeColumnStats(entry, loaded.ColumnStats);
                MergeHistograms(entry, loaded.Histograms);
                MergeNdv(entry, loaded.ColumnNdv, loaded.KeyNdv, loaded.ColumnNullFraction);
                MergeLastAnalyzedAt(entry, loaded.LastAnalyzedAt);

                // A plan built while this table's estimates were still unloaded compared its
                // neighbours' real counts against the fixed default row count. Bumping the
                // statistics generation invalidates any such plan cached during the load
                // window, so the next planning of the same shape sees the real numbers.
                BumpGeneration(entry);
            }

            Interlocked.Exchange(ref entry.LastSyncTicks, Environment.TickCount64);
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

    /// <summary>
    /// Reads the stored statistics blob of a table, or null when there is none. Statistics are advisory, so
    /// this is a non-transactional read-committed point read, with no transaction of its own and no MVCC
    /// context.
    ///
    /// <para>The key is written by every node, so a read often meets a write that is about to commit. Kahuna
    /// answers <c>MustRetry</c> then, and the read is tried again. Throws when the answer stays open: an
    /// open answer is no absence, and a caller that took it for one would plan with a table of zero rows.</para>
    /// </summary>
    private async Task<ReadOnlyKeyValueEntry?> ReadStoredAsync(DatabaseDescriptor database, string tableId)
    {
        if (LoadGateForTesting is { } gate)
            await gate.ConfigureAwait(false);

        string kahunaKey = KahunaKey(database.Id, tableId);

        (KeyValueResponseType getType, ReadOnlyKeyValueEntry? stored) =
            await KahunaRetryPolicy.RetryOnMustRetry(
                static read => read.Kahuna.LocateAndTryGetValue(
                    Kommander.Time.HLCTimestamp.Zero, read.Key, -1,
                    Kommander.Time.HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, CancellationToken.None),
                (database.Kahuna.Kahuna, Key: kahunaKey),
                CancellationToken.None
            ).ConfigureAwait(false);

        ThrowIfUnanswered(getType, kahunaKey);

        return getType == KeyValueResponseType.Get ? stored : null;
    }

    // An open answer (MustRetry and its kin) must not be taken for an absent blob.
    private static void ThrowIfUnanswered(KeyValueResponseType getType, string kahunaKey)
    {
        if (getType is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist))
            throw new CamusDBException(
                CamusDBErrorCodes.TransactionMustRetry, $"Failed to read stats key '{kahunaKey}': {getType}");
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
            BumpGeneration(entry);
        }
    }

    // Taken from the persisted value only when no in-memory ANALYZE has set it this session.
    private static void MergeLastAnalyzedAt(Entry entry, Kommander.Time.HLCTimestamp persisted)
    {
        if (persisted.IsNull())
            return;

        lock (entry.ColumnStatsLock)
        {
            if (entry.LastAnalyzedAt.IsNull())
                entry.LastAnalyzedAt = persisted;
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
    /// <paramref name="table"/>. Does not trigger a flush. Marks the entry as Loaded, and keeps a flush or
    /// a refresh from replacing the values with stored ones. Intended for tests only.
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

        SeedCounters(entry, rowCount, indexCounts);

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

        entry.Loaded = true;
    }

    // Makes the given values the counters of the entry, whatever this node or another one stored before.
    private static void SeedCounters(Entry entry, long rowCount, Dictionary<string, long> indexCounts)
    {
        TableCounters live = entry.ReadLive();

        Dictionary<string, long> indexEntries = new(live.IndexEntries, StringComparer.Ordinal);
        foreach (KeyValuePair<string, long> kv in indexCounts)
            indexEntries[kv.Key] = kv.Value;

        entry.Synced = new SyncedCounters(new TableCounters(rowCount, live.Mutations, indexEntries), entry.ReadOwn());
        entry.Seeded = true;
    }

    /// <summary>
    /// Seeds a known row count for <paramref name="table"/> without a Kahuna round-trip.
    /// Marks the entry as <c>Loaded</c> so <see cref="GetRowCountEstimate"/> returns it immediately, and
    /// keeps a flush or a refresh from replacing the count with the stored one.
    /// Intended for unit tests only; do not call from production paths.
    /// </summary>
    internal void SeedRowCountForTesting(DatabaseDescriptor database, TableDescriptor table, long rowCount)
    {
        string key = CacheKey(database.Id, table.Id);
        Entry entry = _cache.GetOrAdd(key, _ => new Entry());
        SeedCounters(entry, rowCount, []);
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
    /// Test-only: when set, every load and every refresh of persisted statistics awaits this task before
    /// it reads Kahuna. A task that does not complete stands for a slow read, and a faulted task for a failed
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
