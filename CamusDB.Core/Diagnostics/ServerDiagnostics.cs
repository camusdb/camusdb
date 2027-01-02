/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// The single process-wide holder for CamusDB server metrics and traces. It lives in
/// <c>CamusDB.Core</c> so engine code (command executor, transaction manager) can record at the exact
/// stage boundary, while the OpenTelemetry exporter — and its package dependency — stay in the host.
/// The host subscribes to the meter/activity source by name (<see cref="MeterName"/>).
///
/// Two invariants: (1) <b>disabled means silent.</b> When <see cref="Enabled"/> is false every record
/// helper returns before touching an instrument, so a node that has not opted in does no diagnostics
/// work and makes no diagnostics allocation. (2) <b>bounded cardinality.</b> Tag values come only from
/// the <see cref="Tags"/> vocabulary — never SQL text, ids, messages, or user values — so an instrument
/// can never explode into unbounded time series. A test enumerates the allowed values.
/// </summary>
public static class ServerDiagnostics
{
    public const string MeterName = "CamusDB.Server";
    private const string Version = "1.0.0";

    /// <summary>Master gate. Set once at startup for a standalone node with diagnostics enabled.</summary>
    public static bool Enabled { get; set; }

    public static readonly ActivitySource ActivitySource = new(MeterName, Version);

    private static readonly Meter Meter = new(MeterName, Version);

    // ── Request / transport ────────────────────────────────────────────────────
    private static readonly Counter<long> RequestCount =
        Meter.CreateCounter<long>("camus.request.count", unit: "{request}", description: "Server requests handled.");

    private static readonly Histogram<double> RequestDuration =
        Meter.CreateHistogram<double>("camus.request.duration", unit: "ms", description: "End-to-end server handler duration.");

    private static readonly UpDownCounter<long> RequestInFlight =
        Meter.CreateUpDownCounter<long>("camus.request.in_flight", unit: "{request}", description: "Requests currently being handled.");

    // A request frame is one stream message that carries several batch ops. Each op inside it is
    // still one request above, so the request count alone cannot say how many stream messages the
    // gateway read; this pair does. Items per frame is what a pipelined client is expected to raise.
    private static readonly Counter<long> BatchRequestFrames =
        Meter.CreateCounter<long>("camus.batch.request_frames", unit: "{frame}", description: "Request frames read on BatchExecute streams.");

    private static readonly Histogram<long> BatchRequestFrameItems =
        Meter.CreateHistogram<long>("camus.batch.request_frame_items", unit: "{op}", description: "Ops carried by one request frame.");

    // ── Materialized-view refresh ──────────────────────────────────────────────
    // One count per rebuild that ends, tagged by what started it and how it ended, plus the work it
    // did. Never tagged with a view's SQL or a row value: a view body and its rows are user data.
    private static readonly Counter<long> MatViewRefreshes =
        Meter.CreateCounter<long>("camus.matview.refreshes", unit: "{refresh}", description: "Materialized-view rebuilds that ended, by kind and outcome.");

    private static readonly Counter<long> MatViewRefreshRows =
        Meter.CreateCounter<long>("camus.matview.refresh.rows", unit: "{row}", description: "Rows materialized-view rebuilds wrote.");

    private static readonly Counter<long> MatViewRefreshMutations =
        Meter.CreateCounter<long>("camus.matview.refresh.mutations", unit: "{mutation}", description: "Row and index writes materialized-view rebuilds made.");

    private static readonly Counter<long> MatViewRefreshBytes =
        Meter.CreateCounter<long>("camus.matview.refresh.bytes", unit: "By", description: "Estimated bytes materialized-view rebuilds wrote.");

    private static readonly Histogram<double> MatViewRefreshDuration =
        Meter.CreateHistogram<double>("camus.matview.refresh.duration", unit: "ms", description: "Materialized-view rebuild duration, by kind and outcome.");

    private static readonly Counter<long> MatViewReclaims =
        Meter.CreateCounter<long>("camus.matview.reclaims", unit: "{reclaim}", description: "Abandoned rebuilds the sweep dealt with, by outcome.");

    public static void RecordMatViewRefresh(string kind, string outcome, long rows, long mutations, long bytes, double milliseconds)
    {
        if (!Enabled)
            return;

        TagList tags = new() { { "kind", kind }, { "outcome", outcome } };
        MatViewRefreshes.Add(1, tags);
        MatViewRefreshDuration.Record(milliseconds, tags);
        MatViewRefreshRows.Add(rows);
        MatViewRefreshMutations.Add(mutations);
        MatViewRefreshBytes.Add(bytes);
    }

    public static void RecordMatViewReclaim(string outcome)
    {
        if (!Enabled)
            return;

        MatViewReclaims.Add(1, new TagList { { "outcome", outcome } });
    }

    // ── Automatic ANALYZE ──────────────────────────────────────────────────────
    // One count per background scan that ends, tagged by how it ended, plus the rows it read. Rows of every
    // outcome but "completed" were read for nothing: the next scan starts from the first row. Never tagged
    // with a table name, which has no bound; the log line of each scan names the table.
    private static readonly Counter<long> AutoAnalyzeScans =
        Meter.CreateCounter<long>("camus.auto_analyze.scans", unit: "{scan}", description: "Background ANALYZE scans that ended, by outcome.");

    private static readonly Counter<long> AutoAnalyzeRows =
        Meter.CreateCounter<long>("camus.auto_analyze.rows", unit: "{row}", description: "Rows that background ANALYZE scans read, by outcome of the scan.");

    private static readonly Histogram<double> AutoAnalyzeDuration =
        Meter.CreateHistogram<double>("camus.auto_analyze.duration", unit: "ms", description: "Background ANALYZE duration, by outcome.");

    private static readonly Counter<double> AutoAnalyzeSlowedTime =
        Meter.CreateCounter<double>("camus.auto_analyze.slowed_time", unit: "ms", description: "Time that background ANALYZE scans ran below their full rate because of foreground load.");

    private static readonly Counter<long> AutoAnalyzeReadRetries =
        Meter.CreateCounter<long>("camus.auto_analyze.read_retries", unit: "{retry}", description: "Times that a background ANALYZE scan read again after a page the store could not serve for now.");

    /// <summary>Records the end of one background scan; <paramref name="outcome"/> is a <see cref="Tags.AutoAnalyzeOutcome"/> value.</summary>
    public static void RecordAutoAnalyzeScan(string outcome, long rows, double milliseconds, double slowedMilliseconds, int readRetries)
    {
        if (!Enabled)
            return;

        TagList tags = new() { { "outcome", outcome } };
        AutoAnalyzeScans.Add(1, tags);
        AutoAnalyzeRows.Add(rows, tags);
        AutoAnalyzeDuration.Record(milliseconds, tags);
        AutoAnalyzeSlowedTime.Add(slowedMilliseconds);
        AutoAnalyzeReadRetries.Add(readRetries);
    }

    // ── Schema editions ────────────────────────────────────────────────────────
    // Tagged by the role of an edition in the live migration, never by its name: an edition name is chosen by
    // the user and has no bound. The per-edition counts are in SHOW EDITIONS (EditionUseRegistry).
    private static readonly Counter<long> EditionRequests =
        Meter.CreateCounter<long>("camus.edition.requests", unit: "{statement}", description: "Statements during a schema edition migration, by the role of the edition they named.");

    private static readonly Counter<long> EditionRefusals =
        Meter.CreateCounter<long>("camus.edition.refused", unit: "{statement}", description: "Statements that a schema edition refused, by reason.");

    private static readonly Counter<long> EditionComputations =
        Meter.CreateCounter<long>("camus.edition.computations", unit: "{value}", description: "USING and DOWN USING values that writes computed, by direction.");

    private static readonly Counter<long> EditionFillRows =
        Meter.CreateCounter<long>("camus.edition.fill_rows", unit: "{row}", description: "Rows for which the fill of an edition block computed a USING value; a retried batch counts again.");

    // ── Clock offset limit ─────────────────────────────────────────────────────
    private static readonly Counter<long> ClockRefusals =
        Meter.CreateCounter<long>("camus.clock.refusals", unit: "{timestamp}", description: "Timestamps of another node that the engine did not merge into the clock of this node, because they lead its wall clock by more than kahuna.raft_max_clock_offset_ms, by source.");

    /// <summary>Counts one timestamp that the clock of this node refused; <paramref name="source"/> is a <see cref="Tags.ClockSource"/> value.</summary>
    public static void RecordClockRefusal(string source)
    {
        if (!Enabled)
            return;

        ClockRefusals.Add(1, new TagList { { "source", source } });
    }

    /// <summary>Counts one statement of a live migration; <paramref name="role"/> is a <see cref="Tags.EditionRole"/> value.</summary>
    public static void RecordEditionRequest(string role)
    {
        if (!Enabled)
            return;

        EditionRequests.Add(1, new TagList { { "role", role } });
    }

    /// <summary>Counts one statement that an edition refused; <paramref name="reason"/> is a <see cref="Tags.EditionRefusal"/> value.</summary>
    public static void RecordEditionRefused(string reason)
    {
        if (!Enabled)
            return;

        EditionRefusals.Add(1, new TagList { { "reason", reason } });
    }

    /// <summary>Counts computed values; <paramref name="direction"/> is a <see cref="Tags.ComputeDirection"/> value.</summary>
    public static void RecordEditionComputations(string direction, long values)
    {
        if (!Enabled || values <= 0)
            return;

        EditionComputations.Add(values, new TagList { { "direction", direction } });
    }

    /// <summary>Counts the rows of one batch of the fill of an edition block. A retried batch counts again.</summary>
    public static void RecordEditionFillRows(long rows)
    {
        if (!Enabled || rows <= 0)
            return;

        EditionFillRows.Add(rows);
    }

    // ── KV retry waits ─────────────────────────────────────────────────────────
    // One count per backoff sleep inside a KvTableStore retry loop, tagged by call site. Localizes
    // which retry loop a latency tail is spending its time in — added while chasing the back-to-back
    // statement stall (execute p99 ~2s under client pipelining, p50 normal).
    private static readonly Counter<long> KvRetryWaits =
        Meter.CreateCounter<long>("camus.kv.retry_waits", unit: "{wait}", description: "Backoff sleeps in KV retry loops, by site.");

    public static void AddKvRetryWait(string site)
    {
        if (!Enabled)
            return;
        KvRetryWaits.Add(1, new TagList { { "site", site } });
    }

    // One count per time an UPDATE by primary key read its row again in the same transaction, because another
    // transaction committed the row between the read and the write (Storage.Kv.KvComparedRowWriter). Set
    // beside the retryable aborts, it shows how much contention on hot rows the server absorbs.
    private static readonly Counter<long> UpdateRowRereads =
        Meter.CreateCounter<long>("camus.kv.update_row_rereads", unit: "{read}", description: "Times an UPDATE read its row again because another transaction committed the row first.");

    public static void RecordUpdateRowReread()
    {
        if (!Enabled)
            return;

        UpdateRowRereads.Add(1);
    }

    // ── KV retryable aborts ────────────────────────────────────────────────────
    // One count per retryable abort a KV read or write site hands to its statement, tagged by site and
    // by delivery: carried up as a value (Transactions.RetryableAbortSink) or thrown. A thrown abort is
    // rethrown at every async frame on its way to the transport, and an exception trace counts each
    // rethrow, so this is the count to divide by write transactions — not a trace's exception count.
    private static readonly Counter<long> KvRetryableAborts =
        Meter.CreateCounter<long>("camus.kv.retryable_aborts", unit: "{abort}", description: "Retryable aborts raised by KV read and write sites, by site and delivery.");

    public static void AddKvRetryableAbort(string site, string delivery)
    {
        if (!Enabled)
            return;
        KvRetryableAborts.Add(1, new TagList { { "site", site }, { "delivery", delivery } });
    }

    // ── KV scans ──────────────────────────────────────────────────────────────────
    // Entries a range scan read from Kahuna, tagged by family: "row" for a table's row key space and
    // "index" for an index key space. Added once per scan, when the scan ends or is abandoned, so the
    // cost while diagnostics are off is one local increment per entry. It counts what storage returned,
    // tombstones included, not what a caller kept: a statement that scans a whole table shows here even
    // when it stops after one match. Tests read it to prove that a path reads a bounded number of keys.
    private static readonly Counter<long> KvScanEntries =
        Meter.CreateCounter<long>("camus.kv.scan_entries", unit: "{entry}", description: "Entries read by KV range scans, by family.");

    private static readonly KeyValuePair<string, object?> RowFamily = new("family", "row");
    private static readonly KeyValuePair<string, object?> IndexFamily = new("family", "index");

    public static void AddKvScanEntries(bool index, long count)
    {
        if (!Enabled || count <= 0)
            return;
        KvScanEntries.Add(count, index ? IndexFamily : RowFamily);
    }

    // ── Foreign keys ────────────────────────────────────────────────────────────
    // One instrument, tagged by kind, so the checks' cost is visible per statement shape: how many
    // rendezvous locks were sent to a parent's partition and how many were already held, how many
    // batched parent reads and keys the child side issued, how many prefix probes the parent side ran.
    // Tests read it to prove the performance budgets rather than infer them.
    private static readonly Counter<long> ForeignKeyOperations =
        Meter.CreateCounter<long>("camus.foreign_key.operations", unit: "{operation}", description: "Foreign-key check work, by kind.");

    /// <summary>The kinds recorded on <c>camus.foreign_key.operations</c>. The tag value is the member name in snake case.</summary>
    public enum ForeignKeyOperation
    {
        /// <summary>A rendezvous lock sent to the parent's partition.</summary>
        LockAcquired,

        /// <summary>A rendezvous lock skipped because the transaction already held the key or its whole bucket.</summary>
        LockCovered,

        /// <summary>One batched read of parent keys issued by the child side.</summary>
        ChildProbeBatch,

        /// <summary>One parent key read by the child side, inside a batch.</summary>
        ChildProbeKey,

        /// <summary>One prefix probe of a child index issued by the parent side.</summary>
        ParentProbe,

        /// <summary>
        /// An exclusive lock an optimistic parent writer took on a referenced key before its probe. A
        /// pessimistic writer needs none: its write already fences the key.
        /// </summary>
        ParentLock,

        /// <summary>One distinct key checked by the validation of existing rows.</summary>
        ValidationKey,

        /// <summary>A statement refused because it would break a foreign key.</summary>
        Violation,

        /// <summary>
        /// One batched read of parent keys at one ancestry level of a branch, for the keys that the
        /// nearer levels did not answer. A branch of depth N adds at most N of these per child-side
        /// batch, whatever the number of keys.
        /// </summary>
        AncestorProbeBatch,
    }

    public static void AddForeignKeyOperation(ForeignKeyOperation kind, long count = 1)
    {
        if (!Enabled || count <= 0)
            return;

        string tag = kind switch
        {
            ForeignKeyOperation.LockAcquired => "lock_acquired",
            ForeignKeyOperation.LockCovered => "lock_covered",
            ForeignKeyOperation.ChildProbeBatch => "child_probe_batch",
            ForeignKeyOperation.ChildProbeKey => "child_probe_key",
            ForeignKeyOperation.ParentProbe => "parent_probe",
            ForeignKeyOperation.ParentLock => "parent_lock",
            ForeignKeyOperation.ValidationKey => "validation_key",
            ForeignKeyOperation.AncestorProbeBatch => "ancestor_probe_batch",
            _ => "violation",
        };

        ForeignKeyOperations.Add(count, new TagList { { "kind", tag } });
    }

    // ── SQL execution ───────────────────────────────────────────────────────────
    private static readonly Histogram<double> ExecuteDuration =
        Meter.CreateHistogram<double>("camus.execute.duration", unit: "ms", description: "Command executor duration by statement family.");

    // ── SQL parse + parser cache ─────────────────────────────────────────────────
    private static readonly Histogram<double> ParseDuration =
        Meter.CreateHistogram<double>("camus.sql.parse.duration", unit: "ms", description: "SQL lex+parse duration (miss path); ~0 on a cache hit.");

    private static readonly Counter<long> ParseCache =
        Meter.CreateCounter<long>("camus.sql.parse.cache", unit: "{lookup}", description: "SQL parser AST cache lookups by result.");

    // ── Query scan / rows ────────────────────────────────────────────────────────
    private static readonly Counter<long> QueryRows =
        Meter.CreateCounter<long>("camus.query.rows", unit: "{row}", description: "Rows crossing a query stage, by scan kind and stage.");

    private static readonly Histogram<double> ScanDuration =
        Meter.CreateHistogram<double>("camus.query.scan.duration", unit: "ms", description: "Row scan+decode duration by scan kind.");

    // ── Query result cache ───────────────────────────────────────────────────────
    private static readonly Counter<long> QueryCache =
        Meter.CreateCounter<long>("camus.query_cache.requests", unit: "{lookup}", description: "Query-result-cache lookups by result.");

    // The watches that report the writes of other nodes to the result cache. "watch" is table or evict-marker.
    private static readonly UpDownCounter<long> CacheWatches =
        Meter.CreateUpDownCounter<long>("camus.query_cache.watches", unit: "{watch}", description: "Result-cache watches that are open now, by watch.");

    private static readonly Counter<long> CacheWatchesRefused =
        Meter.CreateCounter<long>("camus.query_cache.watch.refusals", unit: "{watch}", description: "Result-cache watches that the node refused, by watch and answer.");

    private static readonly Counter<long> CacheWatchesClosed =
        Meter.CreateCounter<long>("camus.query_cache.watch.closes", unit: "{watch}", description: "Result-cache watches that ended, by watch and reason. Each end evicts every cached result of the table, or of the database for evict-marker.");

    private static readonly Counter<long> CacheWatchEvents =
        Meter.CreateCounter<long>("camus.query_cache.watch.events", unit: "{event}", description: "Committed writes that the result-cache watches reported, by watch.");

    private static readonly Counter<long> CacheWatchEvictions =
        Meter.CreateCounter<long>("camus.query_cache.watch.evictions", unit: "{entry}", description: "Cached results evicted by a reported write, by watch.");

    private static readonly Counter<long> CacheWatchUnknownKeys =
        Meter.CreateCounter<long>("camus.query_cache.watch.unknown_keys", unit: "{event}", description: "Reported writes to a key of a form that the result cache does not know. Each one evicts every cached result of the table.");

    private static readonly Histogram<double> CacheWatchDelay =
        Meter.CreateHistogram<double>("camus.query_cache.watch.delay", unit: "ms", description: "Time from the commit of a reported write to the end of its eviction on this node, by watch. One value for each batch of events, for its oldest write.");

    private static readonly Counter<long> QueryCacheRefusals =
        Meter.CreateCounter<long>("camus.query_cache.refusals", unit: "{statement}", description: "Statements with a cache hint whose result was not stored or not served from the cache, by reason.");

    // ── Point-read row-id cache ──────────────────────────────────────────────────
    // hit: the row was read straight from the remembered id; miss: no mapping, the index was read;
    // stale: the remembered id pointed at a deleted row and the index was read after all.
    private static readonly Counter<long> RowIdCache =
        Meter.CreateCounter<long>("camus.point_read.row_id_cache.requests", unit: "{lookup}", description: "Primary-key point lookups by row-id cache outcome.");

    // ── Index reads ─────────────────────────────────────────────────────────────
    // A row fetched through an index entry disagreed with the entry's key and was skipped; see
    // CommandsExecutor.Controllers.Queries.IndexEntryCheck. Any count here is a defect to chase.
    private static readonly Counter<long> StaleIndexEntries =
        Meter.CreateCounter<long>("camus.index_read.stale_entries", unit: "{entry}", description: "Index entries whose row no longer matched their key, skipped by an index read.");

    // ── Transactions ────────────────────────────────────────────────────────────
    // Both instruments below are recorded from the one place that owns the transaction manager's
    // tracking map, so a transaction is counted once on entry and once on exit and the gauge equals
    // the map's size. Two consequences worth knowing when reading them: a read-only snapshot that
    // opens no server-side transaction (the zero-identity fast path) is not tracked and so does not
    // appear, and a transaction that leaks in the map shows up as a gauge that does not return to
    // zero — which is the truth, not an instrumentation defect.
    private static readonly Counter<long> TransactionCount =
        Meter.CreateCounter<long>("camus.transaction.count", unit: "{transaction}", description: "Transaction lifecycle events.");

    private static readonly UpDownCounter<long> TransactionActive =
        Meter.CreateUpDownCounter<long>("camus.transaction.active", unit: "{transaction}", description: "Active transactions by mode.");

    private static readonly Histogram<double> CommitDuration =
        Meter.CreateHistogram<double>("camus.transaction.commit.duration", unit: "ms", description: "Durable 2PC finalize duration (WAL-dominated) within commit.");

    private static readonly Histogram<double> TransactionCloseDuration =
        Meter.CreateHistogram<double>("camus.transaction.close.duration", unit: "ms", description: "Close of the coordinator session that a commit sends before the 2PC finalize, for the result cache.");

    private static readonly Histogram<long> StagedMutations =
        Meter.CreateHistogram<long>("camus.transaction.staged_mutations", unit: "{mutation}", description: "Staged KV mutations per committed transaction.");

    private static readonly Counter<long> CoordinatorUnknownFinalize =
        Meter.CreateCounter<long>("camus.transaction.coordinator_unknown", unit: "{transaction}", description: "Finalizes the coordinator answered with an unknown transaction, by what the reap did about it.");

    private static readonly Counter<long> MirroredKeysReleased =
        Meter.CreateCounter<long>("camus.transaction.mirrored_keys_released", unit: "{key}", description: "Keys released from a coordinator-unknown transaction's client-side key mirror.");

    // ── Record helpers (all no-ops when disabled) ───────────────────────────────

    public static void RecordRequest(string operation, string transport, string outcome, double milliseconds)
    {
        if (!Enabled)
            return;
        TagList tags = new() { { "operation", operation }, { "transport", transport }, { "outcome", outcome } };
        RequestCount.Add(1, tags);
        RequestDuration.Record(milliseconds, tags);
    }

    /// <summary>Counts one request frame of <paramref name="items"/> ops read on a batch stream.</summary>
    public static void RecordRequestFrame(int items)
    {
        if (!Enabled)
            return;
        BatchRequestFrames.Add(1);
        BatchRequestFrameItems.Record(items);
    }

    public static void AddRequestInFlight(string transport, long delta)
    {
        if (!Enabled)
            return;
        RequestInFlight.Add(delta, new TagList { { "transport", transport } });
    }

    public static void RecordExecute(string operation, string statement, double milliseconds)
    {
        if (!Enabled)
            return;
        ExecuteDuration.Record(milliseconds,
            new TagList { { "operation", operation }, { "statement", statement } });
    }

    /// <summary>
    /// Scoped timer for a command-executor stage: <c>using var _ = ServerDiagnostics.MeasureExecute(...)</c>
    /// records the elapsed duration on dispose, covering every return path of the method without manual
    /// try/finally. A no-op struct when disabled (captures no timestamp, records nothing).
    /// </summary>
    public static ExecuteScope MeasureExecute(string operation, string statement) => new(operation, statement);

    public readonly struct ExecuteScope : IDisposable
    {
        private readonly bool _enabled;
        private readonly long _start;
        private readonly string _operation;
        private readonly string _statement;

        internal ExecuteScope(string operation, string statement)
        {
            _enabled = Enabled;
            _operation = operation;
            _statement = statement;
            _start = _enabled ? Stopwatch.GetTimestamp() : 0;
        }

        public void Dispose()
        {
            if (!_enabled)
                return;
            RecordExecute(_operation, _statement, Stopwatch.GetElapsedTime(_start).TotalMilliseconds);
        }
    }

    public static void RecordTransaction(string operation, string outcome)
    {
        if (!Enabled)
            return;
        TransactionCount.Add(1, new TagList { { "operation", operation }, { "outcome", outcome } });
    }

    public static void AddActiveTransaction(string transactionMode, long delta)
    {
        if (!Enabled)
            return;
        TransactionActive.Add(delta, new TagList { { "transaction_mode", transactionMode } });
    }

    public static void RecordCommitDuration(string outcome, double milliseconds)
    {
        if (!Enabled)
            return;
        CommitDuration.Record(milliseconds, new TagList { { "outcome", outcome } });
    }

    /// <summary>
    /// Records the close of the session that comes before a commit. It is not part of
    /// <see cref="RecordCommitDuration"/>, and the client waits for both.
    /// </summary>
    public static void RecordTransactionCloseDuration(string result, double milliseconds)
    {
        if (!Enabled)
            return;
        TransactionCloseDuration.Record(milliseconds, new TagList { { "result", result } });
    }

    public static void RecordStagedMutations(long count)
    {
        if (!Enabled)
            return;
        StagedMutations.Record(count);
    }

    /// <summary>
    /// Records a finalize that resolved to the coordinator-unknown outcome, tagged by what followed:
    /// <c>released</c> (the transaction was old enough, so its mirrored keys were replayed as
    /// releases), <c>deferred</c> (parked until it reaches the release age), <c>dropped</c> (parking
    /// refused because the deferred-release budget is full), <c>disabled</c> (the release is switched
    /// off, or the transaction never opened a session), or <c>no_keys</c> (nothing was ever written,
    /// so there is nothing to release).
    ///
    /// <para>Counted separately from an ordinary rollback on purpose: the two are indistinguishable in
    /// the transaction counter, yet one released the transaction's holdings and the other left them
    /// behind. Without this, a reap that leaves a wedge is invisible in a run's artifacts.</para>
    /// </summary>
    public static void RecordCoordinatorUnknownFinalize(string disposition, long keysReleased)
    {
        if (!Enabled)
            return;
        CoordinatorUnknownFinalize.Add(1, new TagList { { "disposition", disposition } });
        if (keysReleased > 0)
            MirroredKeysReleased.Add(keysReleased);
    }

    public static void RecordParse(bool cacheHit, double milliseconds)
    {
        if (!Enabled)
            return;
        ParseCache.Add(1, new TagList { { "result", cacheHit ? "hit" : "miss" } });
        if (!cacheHit)
            ParseDuration.Record(milliseconds);
    }

    /// <summary>Records rows crossing a query stage (e.g. scanned, returned) tagged by scan kind.</summary>
    public static void RecordQueryRows(string scan, string stage, long rows)
    {
        if (!Enabled || rows == 0)
            return;
        QueryRows.Add(rows, new TagList { { "scan", scan }, { "stage", stage } });
    }

    public static void RecordScanDuration(string scan, double milliseconds)
    {
        if (!Enabled)
            return;
        ScanDuration.Record(milliseconds, new TagList { { "scan", scan } });
    }

    /// <param name="refusal">Why the result was not stored or not served from the cache, or null.</param>
    public static void RecordQueryCache(string result, string? refusal = null)
    {
        if (!Enabled)
            return;
        QueryCache.Add(1, new TagList { { "result", result } });

        if (refusal is not null)
            QueryCacheRefusals.Add(1, new TagList { { "reason", refusal } });
    }

    // The count of open watches is a sum of changes, so it is recorded also when the metrics are off. They can
    // be turned on while watches are open.
    public static void RecordCacheWatchOpened(string watch) => CacheWatches.Add(1, new TagList { { "watch", watch } });

    public static void RecordCacheWatchClosed(string watch, string reason)
    {
        CacheWatches.Add(-1, new TagList { { "watch", watch } });
        if (Enabled)
            CacheWatchesClosed.Add(1, new TagList { { "watch", watch }, { "reason", reason } });
    }

    public static void RecordCacheWatchRefused(string watch, string answer)
    {
        if (Enabled)
            CacheWatchesRefused.Add(1, new TagList { { "watch", watch }, { "answer", answer } });
    }

    public static void RecordCacheWatchUnknownKey()
    {
        if (Enabled)
            CacheWatchUnknownKeys.Add(1);
    }

    public static void RecordCacheWatchEvents(string watch, int events, int evicted, long delayMs)
    {
        if (!Enabled)
            return;

        TagList tags = new() { { "watch", watch } };
        CacheWatchEvents.Add(events, tags);
        CacheWatchDelay.Record(Math.Max(0, delayMs), tags);

        if (evicted > 0)
            CacheWatchEvictions.Add(evicted, tags);
    }

    public static void RecordStaleIndexEntry(string table, string index)
    {
        if (!Enabled)
            return;
        StaleIndexEntries.Add(1, new TagList { { "table", table }, { "index", index } });
    }

    public static void RecordRowIdCache(string result)
    {
        if (!Enabled)
            return;
        RowIdCache.Add(1, new TagList { { "result", result } });
    }

    /// <summary>
    /// Starts a trace span only when a listener is active; returns null otherwise so unsampled tracing
    /// allocates no tags or closures. Child spans parent automatically to the ambient
    /// <see cref="Activity.Current"/> (which flows across awaits), so callers deep in the engine need no
    /// explicit context handle. Always used with <c>using</c> so the span ends on every path.
    /// </summary>
    public static Activity? StartSpan(string name) => ActivitySource.StartActivity(name);

    /// <summary>Trace span names for the request → stage tree.</summary>
    public static class Spans
    {
        public const string Request = "camus.request";
        public const string Parse = "camus.sql.parse";
        public const string Execute = "camus.execute";
        public const string StorageRead = "camus.storage.read";
        public const string Commit = "camus.transaction.commit";
    }

    /// <summary>The bounded tag vocabulary. These are the ONLY values any instrument tag may take.</summary>
    public static class Tags
    {
        public static class Operation
        {
            public const string Query = "query";
            public const string NonQuery = "non_query";
            public const string Ddl = "ddl";
            public const string Begin = "begin";
            public const string Commit = "commit";
            public const string Rollback = "rollback";
            /// <summary>Registering a prepared statement — one per statement, not per execution.</summary>
            public const string Prepare = "prepare";
            /// <summary>Releasing a prepared statement.</summary>
            public const string Close = "close";
            public static readonly IReadOnlyList<string> All = new[] { Query, NonQuery, Ddl, Begin, Commit, Rollback, Prepare, Close };
        }

        public static class Statement
        {
            public const string Select = "select";
            public const string Insert = "insert";
            public const string Update = "update";
            public const string Delete = "delete";
            public const string Other = "other";
            public static readonly IReadOnlyList<string> All = new[] { Select, Insert, Update, Delete, Other };
        }

        public static class Outcome
        {
            public const string Ok = "ok";
            public const string DomainError = "domain_error";
            public const string Conflict = "conflict";
            public const string Canceled = "canceled";
            public const string InternalError = "internal_error";
            public static readonly IReadOnlyList<string> All = new[] { Ok, DomainError, Conflict, Canceled, InternalError };
        }

        /// <summary>Whether the coordinator named the modified keys when a commit closed its session.</summary>
        public static class CloseResult
        {
            /// <summary>The commit evicts the cached results of the exact keys.</summary>
            public const string Answered = "answered";

            /// <summary>The commit evicts the cached results of every table that the transaction wrote to.</summary>
            public const string Unanswered = "unanswered";

            public static readonly IReadOnlyList<string> All = new[] { Answered, Unanswered };
        }

        /// <summary>
        /// What a rollback did about a transaction the coordinator did not know. One value per exit of
        /// the release-by-mirror path, so a run's artifacts distinguish a reap that cleared the
        /// transaction's holdings from one that left them behind.
        /// </summary>
        public static class CoordinatorUnknown
        {
            /// <summary>The mirrored keys were replayed as releases.</summary>
            public const string Released = "released";

            /// <summary>Too young to release; the key mirror is parked until it reaches the age.</summary>
            public const string Deferred = "deferred";

            /// <summary>Parking was refused — the deferred-release budget is full.</summary>
            public const string Dropped = "dropped";

            /// <summary>The release is switched off, or the transaction never opened a session.</summary>
            public const string Disabled = "disabled";

            /// <summary>The transaction wrote nothing, so it planted nothing to release.</summary>
            public const string NoKeys = "no_keys";

            public static readonly IReadOnlyList<string> All = new[] { Released, Deferred, Dropped, Disabled, NoKeys };
        }

        /// <summary>
        /// How a background <c>ANALYZE</c> scan ended. <see cref="Completed"/> published its statistics, and the
        /// others did not, with one exception: a scan that loses the publish fence just after it wrote them
        /// counts as <see cref="Failed"/>.
        /// </summary>
        public static class AutoAnalyzeOutcome
        {
            public const string Completed = "completed";

            /// <summary>The node lost the leadership that makes it the one that sweeps.</summary>
            public const string LeadershipLost = "leadership_lost";

            /// <summary>The table was excluded from automatic collection during the scan.</summary>
            public const string OptedOut = "opted_out";

            /// <summary><c>auto_analyze_enabled</c> was switched off during the scan.</summary>
            public const string Disabled = "disabled";

            /// <summary>Another node held the publish fence of the table.</summary>
            public const string FenceHeld = "fence_held";

            /// <summary>The node shut down during the scan.</summary>
            public const string Shutdown = "shutdown";

            /// <summary>The scan or the publish failed, for example because a partition changed its leader.</summary>
            public const string Failed = "failed";

            public static readonly IReadOnlyList<string> All = new[] { Completed, LeadershipLost, OptedOut, Disabled, FenceHeld, Shutdown, Failed };
        }

        /// <summary>The role of the edition that a statement named during a live migration.</summary>
        public static class EditionRole
        {
            /// <summary>The edition the migration started from.</summary>
            public const string Previous = "previous";

            /// <summary>The edition that the migration creates.</summary>
            public const string New = "new";

            /// <summary>No edition named: the statement uses the previous edition until the completion.</summary>
            public const string None = "none";

            public static readonly IReadOnlyList<string> All = new[] { Previous, New, None };
        }

        /// <summary>Why an edition refused a statement.</summary>
        public static class EditionRefusal
        {
            /// <summary>The deadline of the new edition passed and closed the previous edition (CADB0858).</summary>
            public const string Deadline = "deadline";

            /// <summary>The named edition does not exist or takes no requests in its state (CADB0853).</summary>
            public const string NotSelectable = "not_selectable";

            public static readonly IReadOnlyList<string> All = new[] { Deadline, NotSelectable };
        }

        /// <summary>
        /// What carried a timestamp that the clock of this node refused (<see cref="Storage.Kv.NodeClock"/>), and
        /// what the refusal means for a client.
        /// </summary>
        public static class ClockSource
        {
            /// <summary>The commit timestamp of a commit answer. The commit is durable and the client gets success.</summary>
            public const string CommitAnswer = "commit_answer";

            /// <summary>The commit timestamp of a transaction whose schema changes this node published.</summary>
            public const string SchemaPublish = "schema_publish";

            /// <summary>The fork timestamp of a branch, at its open or at its creation. A refused creation fails.</summary>
            public const string ForkTimestamp = "fork_timestamp";

            /// <summary>The lowest snapshot of a database, which a statement needed. The statement fails with a retryable error.</summary>
            public const string SnapshotFloor = "snapshot_floor";

            /// <summary>The causal token of a client. The statement fails with a retryable error.</summary>
            public const string CausalToken = "causal_token";

            public static readonly IReadOnlyList<string> All = new[] { CommitAnswer, SchemaPublish, ForkTimestamp, SnapshotFloor, CausalToken };
        }

        /// <summary>The direction of a computed column value: <c>USING</c> or <c>DOWN USING</c>.</summary>
        public static class ComputeDirection
        {
            public const string Up = "up";
            public const string Down = "down";
            public static readonly IReadOnlyList<string> All = new[] { Up, Down };
        }

        public static class Transport
        {
            public const string GrpcUnary = "grpc_unary";
            public const string GrpcBatch = "grpc_batch";
            public const string Http = "http";
            public static readonly IReadOnlyList<string> All = new[] { GrpcUnary, GrpcBatch, Http };
        }

        public static class TransactionMode
        {
            public const string ReadOnly = "read_only";
            public const string ReadWrite = "read_write";
            public static readonly IReadOnlyList<string> All = new[] { ReadOnly, ReadWrite };
        }

        public static class Scan
        {
            public const string Point = "point";
            public const string PrimaryRange = "primary_range";
            public const string IndexRange = "index_range";
            public const string Full = "full";
            public static readonly IReadOnlyList<string> All = new[] { Point, PrimaryRange, IndexRange, Full };
        }

        public static class Stage
        {
            public const string Scanned = "scanned";
            public const string Returned = "returned";
            public static readonly IReadOnlyList<string> All = new[] { Scanned, Returned };
        }

        /// <summary>The KV site that raised a retryable abort (<c>camus.kv.retryable_aborts</c>).</summary>
        public static class AbortSite
        {
            public const string Read = "read";
            public const string ReadMany = "read_many";
            public const string AcquireMany = "acquire_many";
            public const string SetMany = "set_many";
            public const string DeleteMany = "delete_many";
            public static readonly IReadOnlyList<string> All = new[] { Read, ReadMany, AcquireMany, SetMany, DeleteMany };
        }

        /// <summary>How a retryable abort left its site: carried up as a value, or thrown.</summary>
        public static class AbortDelivery
        {
            public const string Value = "value";
            public const string Thrown = "thrown";
            public static readonly IReadOnlyList<string> All = new[] { Value, Thrown };
        }
    }
}
