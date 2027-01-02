/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Config;
using CamusDB.Core.Config.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Core;

/// <summary>
/// The complete, immutable configuration of one engine instance: every value that used to live as a
/// mutable process-wide static now lives here, on an object owned by whoever composed the engine
/// (the host at startup, or a test in its set-up).
///
/// <para>Immutability is the point. A value read at the start of a query cannot change underneath it
/// mid-execution, and two engines configured differently can run side by side in one process — which
/// a shared mutable static made impossible, and which is what lets independently-configured tests run
/// concurrently instead of serializing on global state.</para>
///
/// <para>Override with a <c>with</c> expression rather than assignment:
/// <c>CamusDBOptions.Default with { SpillThresholdRows = 10_000 }</c>. Values that are genuinely fixed (the
/// primary-key index name, hard format limits) are not here — they are compile-time constants on
/// <see cref="CamusDBConstants"/>.</para>
/// </summary>
public sealed record CamusDBOptions
{
    /// <summary>Built-in defaults, used where no configuration file or override applies.</summary>
    public static readonly CamusDBOptions Default = new();

    /// <summary>
    /// The directory where the database files and directories will be stored. Because it is
    /// per-instance, two engines in one process can hold separate data directories — which is how a
    /// test gives itself an isolated directory without an ambient override.
    ///
    /// <para>The default here (<c>Data</c> under the working directory) applies only to an engine
    /// built in code, such as a test. A server node gets its directory from
    /// <see cref="ConfigResolver"/>, which uses <see cref="ConfigLocator.DefaultDataDirectory"/> when
    /// <c>data_dir</c> is not set. That is also the default <c>SHOW VARIABLES</c> reports. This default
    /// stays inside the working directory so that a test that sets no directory cannot write into the
    /// user's real data location.</para>
    ///
    /// <para>The default is computed inline rather than read from a static field: a static field
    /// declared after <see cref="Default"/> would still be null while <see cref="Default"/>'s own
    /// initializer runs, leaving the shared defaults with a null data directory.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public string DataDirectory { get; init; } = Path.GetFullPath("Data");

    /// <summary>
    /// Disk-space admission watermark: when free space on the volume that holds
    /// <see cref="DataDirectory"/> drops below this many bytes, new writes of rows and index entries are
    /// refused with <see cref="CamusDBErrorCodes.InsufficientDiskSpace"/> (<c>CADB0536</c>)
    /// before any write reaches the storage engine. Without this gate the node accepts writes
    /// into memtables until a flush hits a hard ENOSPC, which is far harder to recover from
    /// than a refused statement.
    ///
    /// <para>Scope of the gate: every write of a row or of an index entry, whatever
    /// <see cref="MaxMutationsPerTransaction"/> is. That is DML, and also the DDL and the internal work
    /// that writes rows: an index build, CREATE TABLE AS, ADD COLUMN with a default, a
    /// materialized-view refresh, a storage rewrite and the row-level TTL sweep. Reads, rollbacks, and
    /// DDL that writes only schema keys stay admitted, so an operator can still drop or truncate
    /// objects to free space. In-flight transactions are never aborted by the gate; only new mutations
    /// are refused.</para>
    ///
    /// <para><c>&lt;= 0</c> disables the gate. Node-scoped on purpose: disks fill per node.
    /// Runtime-mutable: the gate re-reads the value from the current options snapshot on every
    /// check, so lowering it frees a node without a restart.</para>
    ///
    /// <para>Sizing note: the gate cannot shrink what is already buffered, so a watermark
    /// smaller than the engine's total write-buffer memory still leaves a window where the
    /// final flushes exhaust the disk. Size it at or above the write-buffer budget when the
    /// volume is small. Default: <c>64 MiB</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long MinFreeDiskBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>
    /// Minimum interval, in milliseconds, between background flushes of advisory table
    /// statistics to durable Kahuna storage, per table. Statistics are updated in
    /// memory on every DML but only persisted at most once per this interval, so a write
    /// burst produces a single disk write rather than one per row.
    ///
    /// Special values:
    ///   <c>0</c>  — flush as soon as possible after each change (overlapping flushes are
    ///              still coalesced); highest durability, highest write amplification.
    ///   <c>-1</c> — never auto-flush; statistics are persisted only by an explicit
    ///              <c>FlushAsync</c> (e.g. on database close). Lowest write amplification,
    ///              but in-memory deltas are lost on a crash.
    /// Any positive value caps flush frequency to roughly once per interval per table.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsFlushIntervalMs { get; init; } = 5000;

    /// <summary>
    /// The age (in milliseconds) at which a node reads the stored statistics of a table again, to learn
    /// the row counts and the <c>ANALYZE</c> results of the other nodes. A planner call on an older copy
    /// starts one read in the background and plans with the values it has, so a statement never waits for
    /// it, and a table that nobody queries is not read.
    ///
    /// <para>A flush takes over what the other nodes stored without a read, so this limit matters most to
    /// a node that reads a table and does not write it. For one such interval after the stored statistics
    /// of a table changed, the limit is <see cref="StatsFlushIntervalMs"/> when that is shorter, with a
    /// minimum of one second.</para>
    ///
    /// <c>0</c> turns the refresh off: a node that does not write a table then keeps the statistics it
    /// loaded until it runs <c>ANALYZE</c> or restarts.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsRefreshIntervalMs { get; init; } = 30_000;

    /// <summary>
    /// The most values per column that a manual <c>ANALYZE</c> holds in memory. The scan reads the
    /// whole table in every case. Up to this many values, the statistics are exact. Past it, the
    /// histogram comes from a uniform sample of this size and a distinct count from a sketch.
    /// <c>0</c> holds every value, so the memory grows with the table.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsAnalyzeSampleRows { get; init; } = 100_000;

    /// <summary>
    /// Number of equi-depth histogram buckets ANALYZE builds per column.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsHistogramBuckets { get; init; } = 100;

    /// <summary>
    /// The most common values ANALYZE keeps per column next to its histogram, each with its row
    /// count, for the equality and join estimates on skewed columns. A bucket resolves a value only
    /// when the value fills it; the list names the common values below that line. 0 = no list.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsTopValues { get; init; } = 100;

    /// <summary>
    /// The most columns of one table that <c>ANALYZE</c> collects a distinct count, bounds and a
    /// histogram for. The leading column of every readable index comes first, then the other
    /// columns in declaration order, so a filter on a column with no index gets an estimate from
    /// its own data instead of the default selectivity. The cap bounds the statistics blob and the
    /// memory of a scan, which holds one sample and one distinct counter per column. The indexed
    /// leading columns are always collected, also past the cap. <c>0</c> collects the indexed leading columns only.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatsAnalyzeMaxColumns { get; init; } = 32;

    /// <summary>
    /// The largest dimension table (in rows, by the statistics) whose filtered rows the join
    /// planner reads at plan time to learn the keys a probe will carry
    /// (<see cref="CommandsExecutor.Controllers.Queries.PlanTimeLeafLookup"/>): a filter such as
    /// <c>it.info = 'release dates'</c> names a key that holds ten times the average share of the
    /// fact table, and no statistic can say which key a filter names. The read is one scan of the
    /// small table under the query's own snapshot. <c>0</c> turns the lookup off. Per node, since
    /// it changes plans and not results; read for each statement from the options snapshot.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int StatsPlanTimeLookupMaxRows { get; init; } = 2000;

    // ── Automatic (background) ANALYZE ────────────────────────────────────────────────────────
    // Auto-analyze keeps optimizer statistics fresh without a user running ANALYZE, while staying
    // low-priority: it reads a lock-free snapshot (never blocks/aborts foreground work), bounds
    // peak memory with sampling, throttles its scan rate, and backs off under load.

    /// <summary>
    /// Master switch for automatic background <c>ANALYZE</c>. On by default: stale statistics make the
    /// cost-based planner choose badly, and requiring an operator to schedule <c>ANALYZE</c> by hand is
    /// the common way that happens. Set false to restore manual-only ANALYZE — the scheduler then never
    /// runs and nothing else changes.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool AutoAnalyzeEnabled { get; init; } = true;

    /// <summary>
    /// Interval between auto-analyze staleness sweeps, in milliseconds. Only the schema/registry
    /// leader sweeps, so a table is analyzed once per cluster. <c>&lt;= 0</c> also disables the loop.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AutoAnalyzeCheckIntervalMs { get; init; } = 60_000;

    /// <summary>
    /// Staleness fraction (CockroachDB's <c>fraction_stale_rows</c>): a table is stale once its
    /// mutations since the last ANALYZE reach <c>fraction · rowCount + minStaleRows</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public double AutoAnalyzeFractionStaleRows { get; init; } = 0.20;

    /// <summary>
    /// Absolute floor of mutations before a table is ever considered stale (CockroachDB's
    /// <c>min_stale_rows</c>) — stops tiny tables and light churn from re-analyzing constantly.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long AutoAnalyzeMinStaleRows { get; init; } = 500;

    /// <summary>Maximum background analyses running at once on this node. Keep small (1–2).</summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int AutoAnalyzeMaxConcurrent { get; init; } = 1;

    /// <summary>
    /// Scan-rate cap for a background analyze, in rows/second — the primary CPU/IO throttle that
    /// keeps a background scan from saturating a core or the KV read path. <c>&lt;= 0</c> disables throttling.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AutoAnalyzeMaxRowsPerSecond { get; init; } = 50_000;

    /// <summary>
    /// Reservoir sample size per orderable column for background histograms — the memory bound.
    /// Peak memory is a function of this, not table size.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AutoAnalyzeHistogramSampleRows { get; init; } = 10_000;

    /// <summary>
    /// HyperLogLog precision (index bits) for background NDV sketches; register count is
    /// <c>2^precision</c>. 11 ⇒ ~2 KB/column, ~2.3% error. Valid range 4..16.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AutoAnalyzeHllPrecision { get; init; } = 11;

    /// <summary>
    /// Foreground requests in progress on the sweeping node above which a background analyze reads
    /// slower than <see cref="AutoAnalyzeMaxRowsPerSecond"/>: at twice this value it reads at half the
    /// rate, down to a tenth of it. Load does not skip or cancel an analyze, so a busy node still
    /// refreshes its statistics. <c>&lt;= 0</c> disables the slowdown.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int AutoAnalyzeLoadPauseThreshold { get; init; } = 32;

    /// <summary>
    /// How many rows the background scan processes between successive mid-scan re-checks of ownership
    /// (leadership) and foreground load. Smaller reacts faster to a lost lease or a change of load but adds
    /// per-batch overhead; larger amortizes the (async) leadership probe. Clamped to at least 1.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AutoAnalyzeOwnershipCheckRows { get; init; } = 1000;

    // Row-level TTL. Per-table tuning (which column expires, how often, batch sizes, rate limits)
    // lives on the table as storage parameters, because the right rate for a 10M-row session table
    // is not the right rate for a small one and a node-global cap would force one table's setting
    // onto every other. The TtlDefault* options below supply the fallback a table that sets nothing
    // resolves to; the remainder are genuinely node- or cluster-level.

    /// <summary>
    /// Master switch for the row-level TTL sweep. On by default: a table only enters the sweep once it
    /// sets <c>ttl_expiration_expression</c>, so a database whose tables configure no TTL sees nothing
    /// beyond an idle poll, while a table that <em>did</em> ask for expiry does not silently retain rows
    /// forever. Set false to stop the sweep node-wide — expired rows are then never collected.
    /// Equivalent in role to CockroachDB's <c>sql.ttl.job.enabled</c> cluster setting.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool TtlEnabled { get; init; } = true;

    /// <summary>
    /// Fallback for the per-table <c>ttl_job_cron</c> storage parameter: how often a table's sweep
    /// runs. Matches CockroachDB's default, which moved from <c>@hourly</c> to <c>@daily</c>. Only the
    /// <c>@macro</c> forms are accepted for now (see <see cref="Catalogs.Models.TtlCron"/>).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public string TtlDefaultJobCron { get; init; } = "@daily";

    /// <summary>
    /// Fallback for <c>ttl_select_batch_size</c>: rows read per batch while scanning a span for
    /// expired rows. Larger amortizes the round-trip; smaller shortens the read transaction.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlDefaultSelectBatchSize { get; init; } = 500;

    /// <summary>
    /// Fallback for <c>ttl_delete_batch_size</c>: rows deleted per transaction. Deliberately far
    /// smaller than the select batch — each row costs one mutation <em>per index entry</em> plus the
    /// row itself, so the mutation count grows with the table's index count and must stay well under
    /// <see cref="MaxMutationsPerTransaction"/>. A short delete transaction is also what keeps
    /// foreground writers from queueing behind the sweep's exclusive locks.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlDefaultDeleteBatchSize { get; init; } = 100;

    /// <summary>
    /// Fallback for <c>ttl_select_rate_limit</c>, in rows/second. <c>0</c> means <b>unlimited</b>, not
    /// "stopped" — the scan is already bounded by the delete rate downstream of it.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlDefaultSelectRateLimit { get; init; } = 0;

    /// <summary>
    /// Fallback for <c>ttl_delete_rate_limit</c>, in rows/second — the primary throttle on the sweep's
    /// write load. <c>0</c> means unlimited.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlDefaultDeleteRateLimit { get; init; } = 100;

    /// <summary>
    /// How many spans a table's primary keyspace is divided into per run. Deliberately far more than
    /// the number of workers: row ids are time-ordered ObjectIds, so a uniform split of the hex space
    /// is skewed on the append-heavy tables TTL targets (most rows land in the newest prefix).
    /// Over-splitting lets work-stealing absorb that skew without coupling TTL to <c>ANALYZE</c>
    /// freshness. Rounded up to the next power of 16 so spans align on hex-digit boundaries.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlSpansPerTable { get; init; } = 64;

    /// <summary>
    /// Spans one node processes concurrently. Keep small: each span holds a Kahuna session and issues
    /// exclusive-lock deletes, and the point of the sweep is to be invisible to foreground traffic.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int TtlMaxConcurrentSpansPerNode { get; init; } = 1;

    /// <summary>
    /// Foreground-load surge protector: when the foreground requests in progress on this node exceed
    /// this, the sweep pauses at the next batch boundary rather than only at span start. Unlike
    /// <see cref="AutoAnalyzeLoadPauseThreshold"/>, which slows its scan, this stops the deletes.
    /// <c>&lt;= 0</c> disables load-based backoff. CamusDB extension —
    /// CockroachDB has no equivalent.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int TtlLoadPauseThreshold { get; init; } = 16;

    /// <summary>
    /// Lease on a claimed span, in milliseconds, renewed while the owner processes it. A worker that
    /// crashes stops renewing, the lease lapses, and another worker reclaims the span and resumes from
    /// its checkpoint — so a dead node costs one lease period, not a stalled run.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlSpanLeaseMs { get; init; } = 30_000;

    /// <summary>
    /// How often a span's owner re-stamps its lease. Must be well under <see cref="TtlSpanLeaseMs"/> so
    /// replication lag or a delayed tick cannot let a live owner's lease lapse under it.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TtlSpanLeaseRenewIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// Max keys the non-transactional <c>DROP DATABASE</c> keyspace purge scans and deletes per batch.
    /// The purge pages through each bucket one batch at a time so peak memory is bounded to this many
    /// keys regardless of how large a database (or branch overlay) is — a full database drop can span
    /// every table and row. Kept modest so the purge never materialises an entire keyspace at once.
    /// Each batch is deleted in one delete-many round trip, so the value also sets how many keys share
    /// one Raft round.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int KeyspacePurgeBatchSize { get; init; } = 512;

    /// <summary>
    /// Retention window, in milliseconds, for orphaned (deferred-dropped) root databases and tables:
    /// after <c>now - DroppedAt</c> exceeds this, the garbage collector may physically reclaim the
    /// orphan; until then it stays recoverable via <c>CREATE ... RELINK TO</c>. Independent of the
    /// Kahuna PITR/WAL window (which is unrelated to physical row keys). A value <c>&lt;= 0</c> disables
    /// automatic reclamation — orphans are kept until an explicit <c>DROP ... FORCE</c> / manual purge.
    /// Default is 7 days. Surfaced as <c>expires_at</c> by <c>SHOW ORPHAN DATABASES/TABLES</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long OrphanRetentionMs { get; init; } = 7L * 24 * 60 * 60 * 1000;

    /// <summary>
    /// Attaches an in-process listener to the embedded Kommander and Kahuna
    /// <see cref="System.Diagnostics.Metrics.Meter"/>s so <c>SHOW ENGINE STATS</c> can report them.
    /// Independent of the <c>diagnostics:</c> exporter section: those meters are published whether or
    /// not an exporter is configured, and observing them in-process costs one delegate call plus a
    /// dictionary lookup per measurement. When false no listener is created and the meters revert to
    /// their zero-cost unobserved state, and <c>SHOW ENGINE STATS</c> returns no rows (never an
    /// error, so a script probing a fleet behaves uniformly). Default on; the flag exists as an
    /// escape hatch for benchmarking the measurement overhead itself.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool EngineMetricsEnabled { get; init; } = true;

    /// <summary>
    /// Records every statement whose wall-clock duration reaches
    /// <see cref="SlowQueryLogThresholdMs"/> into a bounded in-memory ring, readable with
    /// <c>SHOW SLOW QUERIES</c>. Off by default: the log holds the literal SQL text of whatever ran,
    /// so an operator turns it on deliberately.
    ///
    /// <para>Runtime-mutable, and honestly so: the read path asks the current options snapshot
    /// whether to build a probe once per statement, so turning the log on affects the next statement
    /// and turning it off stops new entries without discarding the ones already recorded.</para>
    ///
    /// <para>Node-scoped like the other diagnostics. Each node records the statements it served, and
    /// nodes may legitimately disagree — an operator chasing one slow node turns the log on there
    /// alone.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool SlowQueryLogEnabled { get; init; } = false;

    /// <summary>
    /// Duration in milliseconds at or above which a statement is recorded in the slow query log.
    /// Ignored when <see cref="SlowQueryLogEnabled"/> is <c>false</c>.
    ///
    /// <para><c>0</c> records every statement, which is a debugging setting and not a production
    /// one: the ring then turns over in whatever time it takes to run
    /// <see cref="SlowQueryLogMaxEntries"/> statements, and a genuinely slow statement is evicted by
    /// the fast ones that followed it. Negative values are rejected.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SlowQueryLogThresholdMs { get; init; } = 1000;

    /// <summary>
    /// Number of entries the slow query log keeps. The oldest entry is overwritten once the ring is
    /// full, which is what bounds the log's memory: capacity times
    /// <see cref="SlowQueryLogMaxSqlLength"/> is its ceiling, and nothing an operator does to the
    /// workload can push it past that.
    ///
    /// <para>Restart-class, and deliberately not runtime-mutable: the ring allocates its backing
    /// array once, in its constructor. A component that latches a value at construction is
    /// restart-class no matter how convenient a live change would be, and labelling it otherwise
    /// ships a claim the operator discovers is false in production.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int SlowQueryLogMaxEntries { get; init; } = 200;

    /// <summary>
    /// Maximum number of characters of SQL text one slow query log entry stores. Longer text is
    /// truncated, and the entry says it was.
    ///
    /// <para>Without this the entry count would not bound anything: a single
    /// <c>INSERT ... VALUES</c> with a large literal list would hold megabytes, and
    /// <see cref="SlowQueryLogMaxEntries"/> of them would hold gigabytes. Truncation happens inside
    /// the log rather than at the caller, so no recording path can bypass it.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SlowQueryLogMaxSqlLength { get; init; } = 4096;

    /// <summary>
    /// Accumulates per-shape totals for every <c>SELECT</c>, <c>INSERT</c>, <c>UPDATE</c> and
    /// <c>DELETE</c>, readable with <c>SHOW STATEMENT STATS</c>. Off by default: each shape keeps a
    /// sample of its SQL text, literals included, so an operator turns it on deliberately.
    ///
    /// <para>Runtime-mutable, and honestly so: the recorder asks the current options snapshot once per
    /// statement whether to record it, so turning the feature on affects the next statement and turning
    /// it off stops recording without discarding the totals. The sample text is cut to
    /// <see cref="SlowQueryLogMaxSqlLength"/>.</para>
    ///
    /// <para>Node-scoped: each node counts the statements it served.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool StatementStatsEnabled { get; init; } = false;

    /// <summary>
    /// Statement shapes statement statistics hold at most. A new shape that arrives when the table is
    /// full evicts an old one: first the shapes with one call, then the ones that are idle the longest
    /// for their number of calls. A shape with more calls that ran in the last hour is not evicted.
    /// When every shape is like that, the new one is not admitted and each of its executions is counted
    /// in <c>statement_stats.dropped</c>.
    ///
    /// <para>Runtime-mutable: the table adopts the value of each published snapshot. A higher value
    /// admits new shapes from the next statement, and a lower one evicts the excess at once.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int StatementStatsMaxShapes { get; init; } = 2000;

    /// <summary>
    /// Counts, per index, the statement reads through it, the reads that enforce a unique key or a
    /// foreign key, the entries read and the entries written, readable with <c>SHOW INDEX USAGE</c>.
    /// On by default: the counts are a few interlocked adds per index access, never per row, and the
    /// question they answer — is this index ever read? — needs a long window that must already be
    /// running when an operator asks it.
    ///
    /// <para>Runtime-mutable, and honestly so: every counting site reads the flag the registry adopts
    /// from each published snapshot, so turning it off stops the counts on the next statement and
    /// keeps what was counted.</para>
    ///
    /// <para>Node-scoped: each node counts the statements it served.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool IndexUsageEnabled { get; init; } = true;

    /// <summary>
    /// Registers every running statement in the per-node list that <c>SHOW QUERIES</c> reads and
    /// <c>CANCEL QUERY</c> acts on. On by default, because an operator needs the list most during an
    /// incident, when it is too late to turn it on.
    ///
    /// <para>Runtime-mutable, and honestly so: each statement asks the current options snapshot
    /// whether to register, and the registry itself is always built. Turning it off stops new
    /// statements from appearing; a statement already listed stays until it ends. A statement that
    /// is not listed cannot be cancelled with <c>CANCEL QUERY</c>.</para>
    ///
    /// <para>Node-scoped: each node lists the statements it serves.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool QueryActivityEnabled { get; init; } = true;

    /// <summary>
    /// Maximum number of characters of SQL text one <c>SHOW QUERIES</c> row shows. The registry
    /// holds the statement text by reference and truncates only when the list is read, so this bounds
    /// the size of the result, not the memory of the node.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryActivityMaxSqlLength { get; init; } = 1024;

    /// <summary>
    /// How long, in milliseconds, a read of the whole cluster (<c>SHOW CLUSTER QUERIES</c>,
    /// <c>CONNECTIONS</c>, <c>TRANSACTIONS</c> and <c>INDEX USAGE</c>, and the dashboard's read of every
    /// member's resources) and a forwarded <c>CANCEL QUERY</c> wait for one peer. A peer that does not answer in time gives one
    /// row with its error in the <c>error</c> column, and the statement still returns the rows of the
    /// other nodes: a diagnostic that fails because one node is down fails exactly when it is needed.
    ///
    /// <para>Runtime-mutable: the fan-out reads the current snapshot on each statement.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int ClusterActivityPeerTimeoutMs { get; init; } = 2000;

    /// <summary>
    /// Most reads of the whole cluster that may ask the peers at one time on this node: the statements
    /// <see cref="ClusterActivityPeerTimeoutMs"/> names and the dashboard's cluster reads share the limit.
    /// One such read makes one request to every peer, so a flood of them multiplies internal traffic by
    /// the cluster size. A read past the cap is refused with
    /// <see cref="CamusDBErrorCodes.ConcurrencyLimitExceeded"/>; the node-local forms are never refused.
    ///
    /// <para>Runtime-mutable: the fan-out reads the current snapshot on each statement.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>8</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int ClusterActivityMaxConcurrentFanOuts { get; init; } = 8;

    /// <summary>
    /// Serves the browser operator dashboard on the HTTP port. When false the host maps neither the
    /// dashboard pages nor the <c>/v1/dashboard/</c> endpoints, and a browser at <c>/</c> gets a 404.
    ///
    /// <para>Restart-class because the host decides at startup whether to map those routes. A live
    /// change would not add or remove an endpoint, so reporting it as runtime-mutable would be a lie
    /// an operator only discovers in production.</para>
    ///
    /// <para>The dashboard is read-only, and every panel keeps the gate its underlying statement
    /// already has. With <see cref="AuthenticationEnabled"/> off there is no principal to gate on, so
    /// the dashboard then serves loopback connections only.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool DashboardEnabled { get; init; } = true;

    /// <summary>
    /// How often, in seconds, the dashboard's load panel refreshes in the browser. The value is read
    /// per request and handed to the page, so a change reaches the next poll of an already-open tab
    /// without a restart. The endpoint clamps it to a sane range before reporting it.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int DashboardRefreshSeconds { get; init; } = 2;

    /// <summary>
    /// Interval, in milliseconds, of the background <c>OrphanReclaimer</c> sweep that physically
    /// reclaims orphaned databases/tables past <see cref="OrphanRetentionMs"/>. The sweep runs on a
    /// single elected node (registry-partition leader). A value <c>&lt;= 0</c> disables the loop
    /// entirely (used by tests that drive a sweep manually). Default is 5 minutes.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int OrphanReclaimIntervalMs { get; init; } = 5 * 60 * 1000;

    /// <summary>
    /// How long a database descriptor may sit unused before this node releases it, in milliseconds.
    /// A value <c>&lt;= 0</c> disables idle eviction entirely, so a database stays open until it is
    /// explicitly closed, dropped, or the process ends. Default is 15 minutes.
    ///
    /// <para>This is what bounds the memory a node spends on databases it is not serving. Without it
    /// the open set only ever grows: every database ever touched keeps its catalog, transactions
    /// manager, schema-apply subscription and per-table state resident for the process lifetime,
    /// which at thousands of registered databases is the dominant cost of an otherwise idle node.</para>
    ///
    /// <para>The window is also a correctness parameter, not only a tuning one. Eviction is safe
    /// because a descriptor being resolved right now cannot look idle — see
    /// <c>DatabaseEvictor</c> — so shrinking this toward zero erodes the margin that argument rests
    /// on. Values below a second are for tests that drive the sweep deliberately, not for
    /// deployment.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int DatabaseIdleEvictionMs { get; init; } = 15 * 60 * 1000;

    /// <summary>
    /// Interval, in milliseconds, of the background schema freshness sweep in cluster mode. Each
    /// tick compares every open database's in-memory schema version with its durable checkpoint
    /// version — one small KV read per database — and reloads the schema when memory is behind,
    /// which means committed schema deltas were never delivered to this node (the database was
    /// unopened when they committed, or they landed in the open-time load-to-register gap). The
    /// sweep bounds such an episode to one tick; without it a node can serve a stale schema
    /// indefinitely with no error in its own log. A value <c>&lt;= 0</c> disables the loop (used by
    /// tests that drive a sweep manually). Ignored in standalone mode, where a node applies its own
    /// deltas in-process and cannot fall behind. Default is 10 seconds.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int SchemaFreshnessCheckIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// Interval, in milliseconds, of the sweep that finishes staged schema changes whose driver is
    /// gone. A <c>CREATE INDEX</c> or <c>ALTER TABLE ADD COLUMN</c> records a job before it runs, and
    /// the node that wins the schema leadership after the driver dies resumes it from that record. The
    /// election alone can miss the job: it fires before the new leader has opened the database, or
    /// before the record is visible to its reads, and a resume that fails on a transient has no second
    /// trigger. Each tick, on every open database this node leads, the sweep reads the job records
    /// (one small KV scan per database) and drives any job that no statement is driving here, so an
    /// interrupted change completes within a tick of becoming resumable instead of waiting for the next
    /// leadership change. A failed attempt is retried with a backoff that doubles per attempt. The same
    /// tick, on every open database whose schema checkpoint this node could not write, writes the full
    /// schema and ends the degraded state that refuses the node's schema changes, so the interval also
    /// bounds how long such a node waits after the cause is gone. A value <c>&lt;= 0</c> disables the
    /// sweep (used by tests that drive it by hand); a degraded node then recovers only at a restart.
    /// Runs in both modes. Default is 10 seconds.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int CoordinatorJobSweepIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// Interval, in milliseconds, at which a node probes the durable checkpoint of a control log whose
    /// Raft partition it does not host: a database's schema log, or the cluster-settings log. Under
    /// replica placement (<c>kahuna.replication_factor</c> below the node count) a partition lives on
    /// its replica set only, and Raft delivers committed entries to replicas only. A node outside
    /// the set therefore never receives the schema deltas or settings entries through Raft; it
    /// follows the checkpoint the proposer persists after each commit instead, and acknowledges each
    /// version it reaches so the schema leader's ack gate still waits for it. This interval bounds
    /// how far such a node lags a committed change, so it is short by default. The cost is one small
    /// KV read per tick per database whose schema partition is not hosted here, plus one for the
    /// settings log; a node that hosts every partition pays nothing. A value <c>&lt;= 0</c> disables
    /// the fast probe, leaving only <see cref="SchemaFreshnessCheckIntervalMs"/>. Ignored in standalone
    /// mode. Default is 250 milliseconds.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int UnhostedControlLogProbeIntervalMs { get; init; } = 250;

    /// <summary>
    /// Lease duration, in milliseconds, of a database-registry drop-intent fence (the mutex taken by
    /// <c>DROP</c>/<c>RELINK</c>/the orphan GC per database id and per table). The fence's KV key carries
    /// this as a native expiry: a holder that crashes without releasing frees the fence once the lease
    /// lapses, so a dead owner can no longer block relink/GC of an id indefinitely. A live holder renews
    /// the lease in the background every <see cref="FenceLeaseRenewIntervalMs"/> for as long as it holds
    /// the fence, so a long operation (a large keyspace purge) is never interrupted. Keep it comfortably
    /// longer than a typical fenced operation and longer than the renew interval. Default is 30 seconds.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int FenceLeaseMs { get; init; } = 30_000;

    /// <summary>
    /// How often, in milliseconds, a fence holder renews its drop-intent lease
    /// (see <see cref="FenceLeaseMs"/>). Must be well under the lease so replication lag or a delayed
    /// tick cannot let a still-live holder's lease lapse. Default is a third of the lease.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int FenceLeaseRenewIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// How long, in milliseconds, a cluster node trusts a read of the database registry's generation
    /// stamp before reading it again. Resolving a database name then costs a Kahuna read once per lease
    /// per node instead of once per statement. The price is paid by the mutations that can make another
    /// node's cached name wrong: <c>DROP DATABASE</c>, <c>RENAME DATABASE</c>, <c>ALTER DATABASE … DROP ALIAS</c>,
    /// the removal of an alias whose deadline passed, and a retracted create wait out one lease (plus a small
    /// margin) before they return. 0 reads the stamp on every resolve.
    /// Ignored in standalone mode, where the registry cache is authoritative.
    ///
    /// <para>Must be the same on every node: a node trusting a longer lease than the mutating node
    /// waits out could serve a dropped name after the drop returned. It is therefore restart-only.
    /// Default 250.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int RegistryGenerationLeaseMs { get; init; } = 250;

    /// <summary>
    /// Lease duration, in milliseconds, of the Kahuna snapshot-floor hold a branch database
    /// acquires on its immediate parent at fork time. The hold pins the parent's MVCC history at
    /// <c>forkT</c> so branch as-of reads stay correct under aggressive revision retention. The
    /// hold must be renewed well inside this window for as long as the branch exists (see the
    /// leader-owned renewer). A bare lapse is not the loss: a hold that is still registered keeps
    /// constraining reclamation while its lease is expired, and the next renew revives it. Protection
    /// ends only when the hold is removed from Kahuna's replicated registry — an explicit release, or
    /// the reaper's purge of a lapsed hold — and that removal is permanent, so the engine fails the
    /// branch's ancestor reads closed from then on (see
    /// <see cref="Storage.Kv.BranchSnapshotHoldGuard"/>). A longer lease therefore widens the window
    /// in which a stalled renewer can still revive the hold. Configuration enforces a floor of 5000:
    /// the renewer never ticks faster than once a second, so a smaller lease would lapse between
    /// sweeps by design. Chosen coarse so lease renewals are not a hot Raft path.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int BranchSnapshotHoldLeaseMs { get; init; } = 300_000;

    /// <summary>
    /// Total wall-clock budget, in milliseconds, for retrying a Kahuna snapshot-floor hold acquire
    /// that answers <c>MustRetry</c>, before the statement that needs the hold surfaces
    /// <see cref="CamusDBErrorCodes.TransactionMustRetry"/>.
    ///
    /// <para>A hold is committed on Kahuna's meta partition, so acquiring one needs that partition's
    /// confirmed leader. <c>MustRetry</c> is the answer while the node is still joining, while no
    /// leader is resolved, or while a revision-prune window overlaps the acquire — all routine and
    /// short-lived, and none of them a refusal. This budget is what decides whether a routine
    /// election is invisible or fails a user's <c>CREATE DATABASE … BRANCH FROM</c>.</para>
    ///
    /// <para>A wall-clock budget rather than an attempt count, and sized against the election itself:
    /// an election runs on the order of seconds (Kommander's election timeout is 2–4 s before
    /// increments), while a handful of attempts with short back-off spends its whole allowance in
    /// well under one. Same reasoning as <see cref="SequenceRetryBudgetMs"/>, which is why a
    /// <c>CREATE TABLE</c> already survives an election that a <c>CREATE DATABASE</c> did not.</para>
    ///
    /// <para><c>&lt;= 0</c> disables retrying: the acquire is attempted once and any <c>MustRetry</c>
    /// surfaces immediately. Default: 10 000 ms (10 s).</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int SnapshotHoldRetryBudgetMs { get; init; } = 10_000;

    /// <summary>
    /// Effective Kahuna point-in-time-recovery retention window, in seconds — how far back a restore may
    /// target. Mirrors <c>kahuna.pitr_window_seconds</c> (→ <see cref="Kahuna.EmbeddedKahunaOptions.PitrWindow"/>)
    /// so the restore admin path can reject a target time older than <c>now - window</c> (or in the
    /// future) without re-reading the embedded node's options. Default 3600 (1 hour), matching Kahuna's
    /// default; this is an upper bound on recoverability — actual reach is still limited by which backups
    /// survive in the chain.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int PitrWindowSeconds { get; init; } = 3600;

    /// <summary>
    /// Sliding TTL for the SQL parser AST cache, in seconds.
    /// A successfully-parsed <c>NodeAst</c> is kept in the cache for this many seconds after
    /// the last hit; each cache hit extends the deadline by the same interval.
    /// <para>
    /// Special values:
    ///   <c>&lt;= 0</c> — cache is disabled; every call to <c>SQLParserProcessor.Parse</c>
    ///                    lexes and parses from scratch.
    /// </para>
    /// Default: <c>300</c> (5 minutes), matching Kahuna's script-cache TTL.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SqlParserCacheTtlSeconds { get; init; } = 300;

    /// <summary>
    /// Maximum number of entries the SQL parser AST cache may hold at any moment.
    /// When the cache is at capacity, a new statement replaces one that was not used recently. The
    /// bound protects the node against floods of unique ad-hoc SQL.
    /// <para>
    ///   <c>0</c> — no cap (unbounded, same risk as Kahuna's pure-TTL cache).
    /// </para>
    /// Default: <c>2048</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SqlParserCacheMaxEntries { get; init; } = 2048;

    /// <summary>
    /// How often, in seconds, the background sweep task removes expired SQL parser cache entries.
    /// Must be &gt; 0.
    /// Default: <c>60</c> seconds.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SqlParserCacheSweepSeconds { get; init; } = 60;

    /// <summary>
    /// Approximate ceiling, in bytes, on what the SQL parser AST cache may retain.
    ///
    /// <para><see cref="SqlParserCacheMaxEntries"/> bounds the cache by <em>count</em>, which does
    /// not bound its memory: a parsed statement retains roughly 20 to 60 times its SQL text, so
    /// 2,048 entries is a few megabytes of small statements or well over a gigabyte of large ones.
    /// A logical restore is the case that matters — every statement it sends is unique text, so the
    /// cache fills to its entry cap and returns no hit at all. Measured on 2026-09-15: 2,048 unique
    /// 500-row INSERT statements retained about 1.3 GiB for the full 300 s TTL, with zero hits.</para>
    ///
    /// <para>When a new statement would exceed this budget, the cache evicts statements that were not used
    /// recently until it fits. A statement that is larger than the whole budget is not cached.</para>
    ///
    /// <para>The accounting is an estimate derived from statement text length, not a measurement of
    /// the objects retained, so treat this as an order-of-magnitude bound.</para>
    /// <para>
    ///   <c>0</c> — no byte bound; the entry cap alone applies, which is the pre-2026-09 behavior.
    /// </para>
    /// Default: <c>67108864</c> (64 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long SqlParserCacheMaxBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Enables reuse of a SELECT statement's binding — source resolution, name resolution,
    /// validation, and required-column analysis — across executions of the same cached SQL text.
    /// Reuse is keyed by the parser cache's shared AST instance, is validated against the source
    /// table's schema stamp on every execution, and applies only to single-table, no-subquery
    /// SELECT statements; every other shape binds per execution as before. Per-execution guards
    /// (privileges, the schema catch-up fence, schema-version pinning) always re-run.
    /// <para>
    /// On by default: like the parser cache above, this changes no statement semantics — it only
    /// removes repeated recomputation. Set to <c>false</c> to force a full rebind per execution.
    /// </para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool BoundQueryCacheEnabled { get; init; } = true;

    /// <summary>
    /// Maximum number of rows the hash-join build phase may materialise before degrading, used
    /// only when <see cref="SpillEnabled"/> is set to <c>false</c> (spill is on by default): the
    /// build falls back to a nested-loop join for correctness. The build also falls back when it
    /// passes <see cref="HashJoinMaxBuildBytes"/>. With spill on, the build routes to
    /// the Grace hash join once it passes <see cref="SpillEffectiveThreshold"/> rows or
    /// <see cref="SpillEffectiveThresholdBytes"/> estimated bytes, so this cap does not apply.
    /// Default: 1_000_000 rows.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int HashJoinMaxBuildRows { get; init; } = 1_000_000;

    /// <summary>
    /// Estimated bytes the hash-join build phase may hold before it falls back to a nested-loop
    /// join, used only when <see cref="SpillEnabled"/> is <c>false</c>. The build falls back when it
    /// passes this limit or <see cref="HashJoinMaxBuildRows"/>. The row limit alone leaves the heap
    /// open to wide rows: a row with a long string can be a thousand times the size of a narrow row.
    /// The bytes are the estimate that the spill byte cap uses for the build
    /// (<c>JoinHashTable.EstimateAddedBytes</c>).
    ///
    /// <para>The nested-loop join keeps its right side in memory under the same two limits when
    /// spill is off. This applies to the join that a fallback runs and to a nested-loop join that the
    /// planner chose. Past either limit it reads the right side again for each left row, so the
    /// fallback cannot move the build's memory into that buffer.</para>
    ///
    /// <para>The default is high enough that a build of narrow rows (about 500 estimated bytes
    /// each) reaches the row limit first, so the limit changes only builds of wide rows: a row of
    /// about 8.6 KB stops the build near 124,000 rows. With spill on, the build goes to the Grace
    /// hash join at <see cref="SpillEffectiveThresholdBytes"/> and this limit does not apply.
    /// <c>&lt;= 0</c> removes the byte limit and leaves only the row limit.</para>
    ///
    /// Default: <c>1 GiB</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long HashJoinMaxBuildBytes { get; init; } = 1L * 1024 * 1024 * 1024;

    /// <summary>
    /// Opt a table's row and eligible secondary-index key spaces into Kahuna key-range routing
    /// instead of the default hash routing. When enabled,
    /// <see cref="Commands.Executor.Controllers.TableOpener"/> registers each space on the local
    /// node at open time (the Kahuna registry is node-local and not replicated, so every node
    /// opens-and-registers independently), and the range-lock path switches from prefix locks to
    /// Kahuna range locks (prefix locks are rejected on ranged spaces).
    ///
    /// Secondary indexes are also registered and range-locked, whatever their key column types:
    /// every type — String included — now encodes to pure ASCII whose byte order matches the
    /// in-memory ordinal order, so the persistence comparator agrees with the scan comparator.
    /// The only index left hash-routed is one whose key column ids cannot be resolved
    /// (see <see cref="Commands.Executor.Controllers.TableOpener.IsIndexRangeable"/>).
    ///
    /// <b>Splitting.</b> A registered space starts as one whole-space range and can be divided into
    /// child ranges owned by different Raft partitions — which is the point of the mode, since it is
    /// what lets one table's write coordination spread beyond a single partition leader. CamusDB
    /// pins Kahuna's count-based auto-split threshold to <c>0</c>, so no space splits on its own
    /// unless an operator sets <c>kahuna.range_split_threshold</c>; see
    /// <see cref="Config.Models.KahunaOptionsConfig.RangeSplitThreshold"/> for why the inherited
    /// default is not used. Splitting a chosen range on demand does not depend on that threshold.
    ///
    /// <b>Reads and writes across a range boundary</b> are handled by Kahuna, not by this engine: a
    /// scan resolves every range descriptor its bounds intersect and merges the results in key
    /// order, and a write in flight while a boundary moves is refused with a retryable outcome
    /// rather than routed to the wrong owner — either a <c>MustRetry</c> the store's retry path
    /// absorbs, or a conflict abort against the exclusive lock the split holds over the half it is
    /// moving. Both leave nothing written, so replaying from <c>BEGIN</c> is safe; a write the
    /// client was told had committed survives the split. A range lock taken before a split is
    /// clamped onto both children, so a holder keeps its protection without re-acquiring anything.
    ///
    /// <b>This is a supported mode, but hash routing remains the default</b> — key-range routing
    /// costs a range-map lookup and only pays for itself when a table's write coordination actually
    /// needs more than one leader. See <c>docs/key-range-sharding.md</c> for the operator-facing
    /// description of what the mode changes, when to enable it, and its known limits.
    ///
    /// <b>Partitions.</b> Registration succeeds and the space really is key-range routed even on a
    /// node started with a single partition — the range map lives on the reserved meta partition, so
    /// one data partition is enough to hold ranged data. What a single partition cannot give you is
    /// the benefit: a range has nowhere to move to, so the space stays one range and write
    /// coordination stays on one leader exactly as under hash routing. Set
    /// <c>initial_partitions: 2</c> or more in <c>config.yml</c> for the mode to distribute anything;
    /// a startup warning is emitted below that. Enabling the flag on a single-partition node is
    /// harmless, but it buys ordered range scans and per-range locking rather than distribution.
    ///
    /// Default off. Set via <c>key_range_sharding</c> in <c>config.yml</c>; the
    /// <c>CAMUS_KEY_RANGE_SHARDING</c> environment variable overrides YAML when set.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool KeyRangeShardingEnabled { get; init; }

    /// <summary>
    /// Whether this node answers a read at a past timestamp (<c>AS OF SYSTEM TIME</c>) from its own copy of
    /// the rows when another node leads their partition. The node does so only when the timestamp is at or
    /// below the closed timestamp of the partition on this node: no later commit can arrive at or below it,
    /// and every earlier commit is applied here. Any other read goes to the leader, as with the setting off,
    /// and the answer is the same in both cases.
    ///
    /// <para>The closed timestamp exists only with the commit admission window, so a cluster node refuses to
    /// start with this on and <see cref="Config.Models.KahunaOptionsConfig.CommitAdmissionLagMs"/> at 0
    /// (<see cref="Config.Models.ConfigDefinition.Validate"/>). A standalone node leads everything it stores
    /// and ignores the setting. A table that is routed by key range
    /// (<see cref="KeyRangeShardingEnabled"/>) is always read from its leader.</para>
    ///
    /// <para>Restart class: Kahuna reads the value when the node is built. Node scope: the answer of a read
    /// does not depend on it, so it can be on for only some of the nodes.</para>
    ///
    /// Default off. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.FollowerReads"/>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool FollowerReadsEnabled { get; init; }

    /// <summary>
    /// Enables planner fragmentation of eligible queries into per-span scan fragments executed
    /// through a <c>Gather</c> exchange. Eligible today: snapshot/read-only single-table full
    /// primary-row scans over a key-range-sharded table whose placement reports more than one
    /// span; everything else plans and executes exactly as with the flag off. Fragmented plans
    /// bypass the plan cache (their shape depends on live placement, which the cache key does
    /// not carry).
    ///
    /// <para>Cluster scope: nodes must agree, or a statement planned on one node would assume
    /// an execution model a peer refuses. Restart-class: the planner and executor read it
    /// through the engine's constructed options; per-statement flips would also make the
    /// plan-cache bypass decision unstable.</para>
    ///
    /// Default off — plans and results are byte-identical to the non-distributed engine.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool DistributedQueryExecutionEnabled { get; init; }

    /// <summary>
    /// Number of Raft data partitions active in this cluster. Populated from the
    /// <c>initial_partitions</c> config key at startup. Used by <see cref="PlacementReader"/>
    /// to approximate the remote-data fraction for <c>NetworkFactor</c> cost estimates.
    ///
    /// Default: 1 (single-partition / single-node). Tests that do not set this explicitly
    /// keep the single-node behaviour (NetworkFactor = 0). A node started from configuration with
    /// <c>initial_partitions</c> unset gets 1 standalone and 3 in a cluster, from
    /// <see cref="ConfigResolver.ApplyEffectiveDefaults"/>. <c>SHOW VARIABLES</c> reports that value
    /// as the default.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int ClusterPartitionCount { get; init; } = 1;

    /// <summary>
    /// Weight applied to bytes shipped over the network in the network cost model.
    /// <c>NetworkFactor ≈ remoteRows × rowWidthBytes × NetWeight</c>.
    ///
    /// Calibrated so that one remote row fetch (≈ 100 bytes) costs ≈ 1.0 cost unit —
    /// matching one local KV point lookup. Set to 0.0 to disable network cost entirely
    /// (equivalent to single-node behaviour).
    ///
    /// Default: 0.01 (100 bytes × 0.01 = 1.0 cost unit per remote row).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public double NetWeight { get; init; } = 0.01;

    /// <summary>
    /// Enables cost-based access-path selection in the query planner. When <c>true</c> (default),
    /// the planner enumerates all viable index steps for tables that have been ANALYZEd, costs
    /// each against the full-scan baseline, and picks the cheapest; never-ANALYZEd tables keep
    /// rule-based plans (DML-maintained row counts alone would engage the cost model with fixed
    /// fallback selectivities). When <c>false</c>, the rule-based (score-based) path is used
    /// unchanged, so plans are byte-identical to the heuristic planner regardless of whether
    /// statistics have been collected. Set via <c>cost_based_access_path_enabled</c>
    /// in <c>config.yml</c>.
    ///
    /// <para>Still opt-in. Costing engages on a DML-maintained row count alone, so a table that has
    /// never been analyzed is costed without histograms or NDV and can be planned worse than the
    /// heuristic — and a small table never reaches <see cref="AutoAnalyzeMinStaleRows"/>, so nothing
    /// fills those in for it. Turning it on also changes which keys a read touches, which changes
    /// what an optimistic transaction folds into its read set.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool CostBasedAccessPathEnabled { get; init; } = true;

    /// <summary>
    /// Enables cost-based join-order enumeration (System-R–style DP) in the query planner.
    /// When <c>true</c> (default), the planner costs all left-deep orderings and picks the
    /// cheapest using INLJ vs hash-join cost asymmetry. When <c>false</c>, the rule-based
    /// heuristic (<see cref="JoinOrderOptimizer"/>) is used and plans are byte-identical
    /// to the heuristic planner's output. Joins wider than
    /// <c>JoinEnumerator.MaxTablesForEnumeration</c> always fall back to the heuristic
    /// regardless of this flag. Set via <c>cost_based_join_order_enabled</c> in <c>config.yml</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool CostBasedJoinOrderEnabled { get; init; } = true;

    /// <summary>
    /// Enables the per-process query plan cache.
    ///
    /// When <c>true</c>, the planner caches its access-path decision (which index or full scan)
    /// and join ordering keyed by <see cref="QueryShapeId"/> (a literal-independent fingerprint).
    /// A cache hit skips cost enumeration and re-binds the current query's predicates into the
    /// cached structural decision.
    ///
    /// Plan-stability tradeoff: because the cache key ignores literal values, a non-selective
    /// query (e.g. <c>WHERE status = 'all'</c>) could inherit the access path cached by a
    /// selective query of the same shape (e.g. <c>WHERE status = 'rare'</c>). A cached
    /// single-table decision therefore keeps the estimated selectivity and LIMIT demand it was
    /// made for, and a hit whose literals move either by more than a fixed factor is re-planned
    /// (on analyzed tables; without statistics the estimate cannot move). Schema changes (DDL),
    /// index changes and ANALYZE all invalidate cached decisions.
    ///
    /// Disabled by default following the project convention that all cost-based optimizations
    /// are opt-in (<c>cost_based_access_path_enabled</c>, <c>cost_based_join_order_enabled</c>).
    /// Set via <c>plan_cache_enabled</c> in <c>config.yml</c>. The cache size is bounded by
    /// <see cref="PlanCacheMaxEntries"/>; set either to 0 to disable.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool PlanCacheEnabled { get; init; } = false;

    /// <summary>
    /// Maximum number of entries held by the per-process plan cache (LRU eviction when the
    /// limit is exceeded). Set via <c>plan_cache_max_entries</c> in <c>config.yml</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int PlanCacheMaxEntries { get; init; } = 512;

    /// <summary>
    /// Cluster-wide default isolation level applied when a transaction is begun without an
    /// explicit level. Individual transactions may override this via the begin-request field
    /// or via <c>SET TRANSACTION ISOLATION LEVEL …</c>.
    ///
    /// Default: <see cref="CamusIsolationLevel.Serializable"/> — every new transaction is
    /// serializable unless it overrides this. Set to <see cref="CamusIsolationLevel.ReadCommitted"/>
    /// (via <c>default_isolation_level: read_committed</c> in <c>config.yml</c>) to opt out.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public CamusIsolationLevel DefaultIsolationLevel { get; init; } = CamusIsolationLevel.Serializable;

    /// <summary>
    /// Default Kahuna concurrency strategy applied when a transaction is begun without an explicit
    /// locking mode. <see cref="Kahuna.Shared.KeyValue.KeyValueTransactionLocking.Pessimistic"/>
    /// (acquire-then-write, block on conflict) preserves the historical behavior. An individual
    /// transaction can opt into <see cref="Kahuna.Shared.KeyValue.KeyValueTransactionLocking.Optimistic"/>
    /// via the <c>locking</c> argument to <c>KvTransactionsManager.BeginAsync</c>; the coordinator then
    /// defers <b>write-write</b> conflict detection to commit-time read-set/write-intent validation
    /// instead of taking explicit exclusive write locks.
    ///
    /// <para><b>Scope of "lock-free."</b> Optimistic is fully lock-free only under Read Committed. Under
    /// the default Serializable isolation, reads and scans still take shared range/point predicate locks
    /// and a following write upgrades them to exclusive — that gating is on the isolation level, not on
    /// this setting. So a Serializable+Optimistic transaction is a <b>hybrid</b>: optimistic write and
    /// read-set validation combined with the predicate locks that keep it phantom-free. Serializable is
    /// intentionally not weakened to lock-free.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public global::Kahuna.Shared.KeyValue.KeyValueTransactionLocking DefaultTransactionLocking { get; init; } = global::Kahuna.Shared.KeyValue.KeyValueTransactionLocking.Pessimistic;

    /// <summary>
    /// Default admission priority applied when a transaction is begun without an explicit one.
    /// <see cref="Kahuna.Shared.KeyValue.TransactionPriority.Normal"/> is the neutral value and keeps
    /// behavior identical to before priorities existed. A transaction can override it per request
    /// (HTTP/gRPC <c>priority</c>) or with <c>SET TRANSACTION PRIORITY</c> before its first statement.
    ///
    /// <para><b>This is inert on a default-configured node.</b> Priority is consulted only by the
    /// Kahuna node's admission gate, which is disabled while the concurrency ceiling
    /// (<c>kahuna.max_concurrent_sessions</c>) is zero — its default. Until a ceiling is set, every
    /// transaction is admitted immediately and this value is recorded for observability only.</para>
    ///
    /// <para><b>It orders starts, not execution.</b> Once admitted, a low-priority transaction competes
    /// for CPU, I/O and locks exactly like any other — nothing is preempted or throttled, and lock
    /// conflicts ignore priority entirely. Use it to decide who waits at the door, not to make
    /// background work cheap while it runs.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public global::Kahuna.Shared.KeyValue.TransactionPriority DefaultTransactionPriority { get; init; } = global::Kahuna.Shared.KeyValue.TransactionPriority.Normal;

    /// <summary>
    /// Milliseconds a transaction will queue at the node's admission gate before it is refused and the
    /// caller told to retry. <c>0</c> — the default — leaves the node's own default budget in force.
    ///
    /// <para><b>This is the door-wait, not the transaction lifetime.</b> The two are deliberately
    /// separate: <see cref="MaxSerializableTransactionLifetimeMs"/> is how long an admitted transaction
    /// may live (and doubles as the abandoned-session reaper window), whereas this bounds how long an
    /// unadmitted one waits to begin. A transaction that intends to run for an hour is not thereby
    /// willing to wait an hour to start, so passing the lifetime here would make a saturated node hold
    /// requests open instead of shedding them.</para>
    ///
    /// <para>Like every other knob in the admission family this is inert while
    /// <c>kahuna.max_concurrent_sessions</c> is zero: with no ceiling admission completes synchronously
    /// and nothing ever queues. The node clamps whatever is asked for here to its own
    /// <c>kahuna.max_admission_wait_ms</c>, so an operator's ceiling always wins.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TransactionAdmissionWaitMs { get; init; }

    /// <summary>
    /// Default read-set validation policy applied when a transaction is begun without an explicit
    /// value. <see cref="Kahuna.Shared.KeyValue.ReadValidation.None"/> keeps the historical behavior:
    /// pessimistic transactions rely on their locks alone and do not fold read observations. A
    /// transaction can opt into <see cref="Kahuna.Shared.KeyValue.ReadValidation.TrackAndValidate"/>
    /// to additionally validate its read set at commit even while pessimistic. Optimistic transactions
    /// always validate their read set regardless of this value.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public global::Kahuna.Shared.KeyValue.ReadValidation DefaultReadValidation { get; init; } = global::Kahuna.Shared.KeyValue.ReadValidation.None;

    /// <summary>
    /// Default commit-decision durability applied when a transaction is begun without an explicit
    /// value.
    ///
    /// <para><b>Both values give a SQL transaction the same crash-atomic commit.</b> Kahuna finalizes
    /// every transaction that modified a persistent key through its durable-intent path — a canonical
    /// decision record plus prepared intents, recovered by presumed abort — or aborts it; there is no
    /// in-memory decision for persistent keys under either value. Every row, index and schema write
    /// CamusDB issues is persistent, so for SQL data this setting does not change what survives a
    /// coordinator crash.</para>
    ///
    /// <para>What the two values differ on today concerns ephemeral (in-memory) keys only:</para>
    /// <list type="bullet">
    /// <item><description><see cref="Kahuna.Shared.KeyValue.DecisionDurability.BestEffort"/> lets a
    /// transaction mix ephemeral keys with persistent ones; the ephemeral writes are applied in memory
    /// after the durable decision. It also lets a single-ephemeral-key transaction finalize inside one
    /// turn of the actor that owns the key.</description></item>
    /// <item><description><see cref="Kahuna.Shared.KeyValue.DecisionDurability.Durable"/> rejects a
    /// transaction that modified any ephemeral key, and requires a record anchor, which the coordinator
    /// assigns from the first confirmed persistent write, so no client-side anchor plumbing is needed.
    /// It never takes the one-actor-turn shortcut.</description></item>
    /// </list>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public global::Kahuna.Shared.KeyValue.DecisionDurability DefaultDecisionDurability { get; init; } = global::Kahuna.Shared.KeyValue.DecisionDurability.BestEffort;

    /// <summary>
    /// Initial TTL, in milliseconds, requested for each Kahuna range lock acquired by a serializable
    /// read-write transaction. Range-lock acquisitions are registered with the transaction coordinator,
    /// so once the lock is held the coordinator renews its lease every collection-interval tick for the
    /// life of the session and releases it on finalize — the client no longer heartbeats it.
    ///
    /// <para><b>Timing invariant:</b> this initial TTL must comfortably exceed the coordinator's
    /// collection interval (its renewal tick period, 60 s by default), because the lock must survive
    /// from acquisition until the first server renewal. A value below that interval would let the lock
    /// lapse before the coordinator renews it, silently breaking serializable isolation. 150 s survives
    /// well past the first 60 s tick.</para>
    ///
    /// <para>A zero or negative value tells Kahuna to hold the lock indefinitely (no TTL).</para>
    ///
    /// Default: 150 000 ms (150 s).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int RangeLockExpiresMs { get; init; } = 150_000;

    /// <summary>
    /// Maximum wall-clock lifetime, in milliseconds, for a <see cref="CamusIsolationLevel.Serializable"/>
    /// + <see cref="CamusTransactionMode.ReadWrite"/> transaction. Acts as an absolute backstop: once
    /// this duration elapses from <c>BeginAsync</c>, any subsequent operation (range lock acquisition,
    /// commit) throws <see cref="CamusDBErrorCodes.TransactionLifetimeExceeded"/>.
    ///
    /// <para>The coordinator renews a live session's range locks so they never expire due to TTL; this
    /// cap only bounds runaway transactions. It is also supplied to Kahuna as the session
    /// <c>Timeout</c>, so an abandoned session's locks are reclaimed by the server reaper after this
    /// window plus its grace period. A zero or negative value disables the deadline (useful in tests).</para>
    ///
    /// Default: 3 600 000 ms (1 hour).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxSerializableTransactionLifetimeMs { get; init; } = 3_600_000;

    /// <summary>
    /// How long, in milliseconds, the Kahuna session of a transaction may go without a renewal from this
    /// node before the node that holds the session rolls it back. <c>0</c> turns the lease off.
    ///
    /// <para>The session lives on the leader of the first table the transaction touches, which is often
    /// another node than the one the client's <c>BEGIN</c> reached. When that client node dies, the session
    /// node is alive and nothing else ends the session: its locks blocked every writer of their rows until
    /// <see cref="MaxSerializableTransactionLifetimeMs"/> ran out. With the lease, each node renews the
    /// sessions of its open transactions every quarter of the lease, so a session whose node died is rolled
    /// back within the lease plus the session node's reaper tick (at most 5 s).</para>
    ///
    /// <para>The cost of a short lease: a node that pauses longer than the lease (a long GC pause, a
    /// cut-off link to the session node) loses its open transactions, and their next statement fails with
    /// <see cref="CamusDBErrorCodes.TransactionConflict"/>.</para>
    ///
    /// <para>Read at each session start and at each renewal pass, so a change applies to the transactions
    /// that start after it and to the renewal interval at the next pass. Each node renews only its own
    /// sessions, so nodes may differ. Minimum 1 000 when on. Default: 10 000 ms.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int TransactionClientLeaseMs { get; init; } = 10_000;

    /// <summary>
    /// Makes schema DDL inside an explicit transaction part of that transaction, with the PostgreSQL
    /// rule: <c>COMMIT</c> makes the data and the schema change visible together, <c>ROLLBACK</c> undoes
    /// both, and later statements of the same transaction see the change. When false, each DDL statement
    /// commits at once in a transaction of its own, as before this setting existed.
    ///
    /// <para>Runtime: the DDL dispatcher reads it from the current options snapshot at each statement. A
    /// transaction that already holds a schema change keeps it until it ends, also after the setting is
    /// turned off. Cluster scope: nodes that disagree give a client different transaction semantics for
    /// the same statement.</para>
    ///
    /// <para>On by default. With it on, autocommit DDL also takes the database's DDL lock for the length
    /// of each statement. Turn it off for a client that expects each DDL statement in a transaction to
    /// commit at once.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool TransactionalDdlEnabled { get; init; } = true;

    /// <summary>
    /// How long, in milliseconds, the change set of a committing transaction may stay pending on the schema
    /// leader before the resolver ends it from its decision key. A pending change set refuses every other
    /// schema change of its database, so a crashed committer must not leave it pending; the delay keeps
    /// the resolver out of the way of a live commit, which normally ends it within one KV commit and one
    /// schema-log round trip. Default 30 000.
    ///
    /// <para>Runtime: the resolver reads it from the database's current options at each run. Node scope:
    /// only the schema leader acts on it, and a different value on another node changes only when that
    /// node would act after it leads.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int TransactionalDdlResolveAfterMs { get; init; } = 30_000;

    /// <summary>
    /// The largest deadline, in milliseconds, that <c>BEGIN EDITION … WITH (DEADLINE = …)</c> and
    /// <c>ALTER DATABASE … ALTER EDITION … SET (DEADLINE = …)</c> accept. Default 30 days.
    ///
    /// <para>Runtime: the edition statements read it from the current options snapshot at each statement.
    /// Cluster scope: nodes that disagree would accept a statement on one node and refuse it on another.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long EditionMaxDeadlineMs { get; init; } = 30L * 24 * 60 * 60 * 1000;

    /// <summary>
    /// The smallest deadline, in milliseconds, that the edition statements accept. A deadline shorter than
    /// a deploy closes the previous edition before the clients that use it can move. Default 1 minute.
    ///
    /// <para>Runtime and Cluster scope for the reasons <see cref="EditionMaxDeadlineMs"/> gives.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long EditionMinDeadlineMs { get; init; } = 60_000;

    /// <summary>
    /// How often, in milliseconds, each node checks the deadlines of the active editions of the databases it has
    /// open (<c>EditionDeadlineWatcher</c>). Only the schema leader of a database acts on a passed deadline, so
    /// the previous edition closes at most one interval after its deadline on that leader. Zero or less stops
    /// the checks. Default 5 seconds.
    ///
    /// <para>Runtime: the loop reads the current options snapshot at each pass. Node scope: the value sets how
    /// late the leader acts, and no two nodes act on one deadline.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int EditionDeadlineCheckIntervalMs { get; init; } = 5_000;

    /// <summary>
    /// How often, in milliseconds, the leader of the registry partition removes the database aliases whose deadline
    /// passed (<c>RENAME DATABASE … WITH (ALIAS = true, DEADLINE = …)</c>). An alias resolves until its key is
    /// removed. The loop waits one interval after the end of each pass, so an alias stays one interval or more after
    /// its deadline; a long pass, a change of leader or a failed removal adds to the delay. Zero or less stops the
    /// removals. Default 10 seconds.
    ///
    /// <para>Runtime: the loop reads the current options snapshot at each pass. Node scope: only the leader acts,
    /// and the value sets how late it acts.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int DatabaseAliasCheckIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// The window, in milliseconds, of recent use of the previous edition of a migration. <c>COMPLETE EDITION</c>
    /// without <c>FORCE</c> is refused (<see cref="CamusDBErrorCodes.EditionInUse"/>) while a statement named the
    /// previous edition, or named no edition, inside the window on any node: those clients use the new edition after
    /// the completion. The deadline watcher logs a warning when it closes a previous edition that had use inside the
    /// window. Zero or less turns the guard and the warning off. Default 1 minute.
    ///
    /// <para>Runtime: the statement reads the current options snapshot of the database. Cluster scope: nodes that
    /// disagree would complete an edition on one node and refuse it on another.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long EditionRecentUseMs { get; init; } = 60_000;

    /// <summary>
    /// The number of finished editions (<c>Retired</c> and <c>RolledBack</c>) that <c>SHOW EDITIONS</c> keeps. After a
    /// completion or a rollback, the oldest finished editions past this number leave the listing. Each one keeps a
    /// small record in the catalog, so its name stays reserved and a client that names it is still refused. Zero or
    /// less keeps every edition in the listing. Default 20.
    ///
    /// <para>Runtime: the completion and the rollback read the current options snapshot of the database. Cluster
    /// scope: the node that runs the statement decides, so nodes that disagree shorten the listing by different
    /// amounts.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int EditionHistoryLimit { get; init; } = 20;

    /// <summary>
    /// Total wall-clock budget, in milliseconds, for retrying a single <c>COMMIT</c> or <c>ROLLBACK</c>
    /// against the coordinator's non-terminal <c>MustRetry</c> — "the outcome is not known yet; retry the
    /// same handle". The close of the session that precedes a commit is sent once, and its time counts
    /// toward the budget of the commit. Once the budget is exhausted the finalize surfaces
    /// <see cref="CamusDBErrorCodes.TransactionFinalizeUnresolved"/> and the caller must retry the
    /// <em>same</em> finalize; the business operation is never replayed, because the write may already
    /// have committed.
    ///
    /// <para>This is a budget, not an attempt count, because the conditions behind <c>MustRetry</c> are
    /// measured in time rather than in tries: a leadership flip mid-finalize, an in-progress drain, a
    /// participant whose write was shed after ageing in the pre-dispatch queue, or a durable decision
    /// not yet marked complete. Under CPU saturation each of those takes longer in wall-clock but not
    /// more attempts, so a fixed attempt cap silently shrinks the real budget exactly when it is needed
    /// most. It must comfortably exceed the storage layer's own transient-shedding threshold, otherwise
    /// a single shed round consumes the whole budget and a recoverable in-doubt commit is reported as
    /// an error.</para>
    ///
    /// <para><c>&lt;= 0</c> disables retrying: the finalize is attempted exactly once and any
    /// <c>MustRetry</c> surfaces immediately.</para>
    ///
    /// Default: 15 000 ms (15 s).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TransactionFinalizeRetryBudgetMs { get; init; } = 15_000;

    /// <summary>
    /// Total wall-clock budget, in milliseconds, for retrying a call against one of the persistent
    /// monotonic counters — the database id, the table id, the registry's cross-node generation stamp —
    /// while the storage layer answers <c>MustRetry</c>.
    ///
    /// <para><c>MustRetry</c> means the Raft partition owning the counter has no confirmed leader at that
    /// instant. Every DDL statement that names a new relation allocates an id first, so this budget is
    /// what decides whether a routine election is invisible or fails a user's CREATE TABLE with
    /// <see cref="CamusDBErrorCodes.SequenceUnavailable"/>.</para>
    ///
    /// <para>A wall-clock budget rather than an attempt count, and sized against the election itself: an
    /// election runs on the order of seconds (Kommander's election timeout is 2–4 s before increments),
    /// while a handful of attempts with short back-off spends its whole allowance in well under one. An
    /// attempt cap also shrinks the effective budget on a saturated node, which makes each attempt slower
    /// without making it more patient — exactly when the wait was most worth making.</para>
    ///
    /// <para><c>&lt;= 0</c> disables retrying: the call is attempted once and any <c>MustRetry</c>
    /// surfaces immediately. Default: 10 000 ms (10 s).</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int SequenceRetryBudgetMs { get; init; } = 10_000;

    /// <summary>
    /// How long, in milliseconds, an explicit (client-driven) transaction may sit idle before the
    /// background reaper rolls it back and releases its locks. A transaction is idle while the server
    /// waits for its client. The idle time counts from the end of its last statement, or from its begin
    /// when it ran none, on a monotonic clock that wall-clock jumps do not change.
    ///
    /// <para><b>A running statement is never idle.</b> A statement that takes longer than this value is
    /// not cut, and neither is a row stream that its client reads slowly. The limit of a statement is
    /// <see cref="StatementTimeoutMs"/>. The rule matches PostgreSQL's
    /// <c>idle_in_transaction_session_timeout</c>.</para>
    ///
    /// <para>This targets abandoned transactions: a client that opens a transaction and then
    /// disconnects, crashes, or forgets to commit/rollback. Such a transaction is otherwise never
    /// finalized, so the coordinator would keep renewing its Serializable+RW range locks and every
    /// conflicting transaction would keep aborting. This CamusDB-side reaper reclaims it — freeing the
    /// locks, rolling back the Kahuna transaction, and dropping it from the in-flight map — as does the
    /// Kahuna server reaper once the session <c>Timeout</c> lapses.</para>
    ///
    /// <para>The transaction of an autocommit write or schema statement is tracked too, and its request
    /// owns it: it is not idle while the request runs. It becomes the reaper's only when that request
    /// failed to commit it and to roll it back, because the client never received a handle for it. An
    /// autocommit read runs in an untracked snapshot. A pause longer than this window between two
    /// statements of an interactive session is treated as abandonment and rolled back.</para>
    ///
    /// <para><c>&lt;= 0</c> disables this CamusDB-side reaper. Even when disabled, an abandoned
    /// Serializable+RW transaction's locks are still bounded by the Kahuna session <c>Timeout</c>
    /// (set from <see cref="MaxSerializableTransactionLifetimeMs"/>): the server reaper reclaims the
    /// session after that window plus its grace period, so a disabled CamusDB reaper degrades the
    /// worst case from "prompt cleanup" to "reclaimed by the server after the lifetime cap", never
    /// back to a permanent hold.</para>
    ///
    /// <para>Runtime-mutable: the reaper reads the current snapshot at each sweep, so a live change,
    /// including a switch between enabled and disabled, governs the next sweep. A shorter timeout
    /// reaps transactions that are already idle past it on that sweep.</para>
    ///
    /// Default: 300 000 ms (5 minutes).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int TransactionIdleTimeoutMs { get; init; } = 300_000;

    /// <summary>
    /// How often, in milliseconds, the background reaper sweeps the in-flight transaction map for
    /// entries idle longer than <see cref="TransactionIdleTimeoutMs"/>. A single timer scans all
    /// tracked transactions, so this cost is one periodic pass regardless of transaction count —
    /// it does not add a timer per transaction.
    ///
    /// <para>Must be positive. Set it well under <see cref="TransactionIdleTimeoutMs"/> so an
    /// abandoned transaction is caught within roughly one sweep of crossing the idle threshold.</para>
    ///
    /// <para>Runtime-mutable: a published change re-arms the reaper's timer at once, so the next
    /// sweep comes one new interval after the change rather than at the end of the old one.</para>
    ///
    /// Default: 30 000 ms (30 s).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int TransactionReaperIntervalMs { get; init; } = 30_000;

    /// <summary>
    /// Age, in milliseconds, past which a rollback that the coordinator answers with "unknown
    /// transaction" releases the transaction's holdings from the client-side key mirror instead of
    /// leaving them behind.
    ///
    /// <para>An unknown answer means the coordinator has no session, no retained outcome and no
    /// durable record for the handle, so it releases nothing: the working set it would have released
    /// died with the session. The staged writes and point locks that transaction planted stay at the
    /// participants, where they block every scan of their key space. The client still holds the one
    /// remaining record of those keys — the modified-key set it keeps for cache invalidation — so past
    /// this age the rollback replays it as per-key releases keyed by the transaction id.</para>
    ///
    /// <para>The age exists because an unknown answer is not always proof of a dead session: a
    /// leadership change can route a finalize to a node that never held the session. Past this bound
    /// no session can be alive anywhere, whatever the routing did. Each release only removes state
    /// still owned by that transaction id, so a transaction that in fact committed or aborted releases
    /// nothing.</para>
    ///
    /// <para>A transaction reaped before it reaches this age — the usual case, since the reaper
    /// reclaims an abandoned transaction after a few idle minutes — has its key mirror parked and
    /// released by a later reaper sweep. The transaction itself is finished at the first unknown
    /// answer and is never finalized again; only the release waits.</para>
    ///
    /// <para><c>0</c> — the default — derives the age from the Kahuna session-timeout ceiling plus the
    /// coordinator's reclaim grace. A positive value overrides that derivation, and is how a soak or a
    /// test compresses the timeline. A negative value disables the release, leaving an orphaned
    /// holding to the storage node's own expiry.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int AbandonedTransactionReleaseAfterMs { get; init; }

    /// <summary>
    /// Per-bucket shared-point-lock count at which a Serializable+RW transaction escalates from
    /// individual singleton <c>[key,key]</c> range locks to one whole-bucket <c>[null,null)</c>
    /// Shared range lock. Once escalated, subsequent reads on the same bucket need no additional
    /// lock RPCs — the whole-bucket lock already covers them. Old per-point lock entries remain
    /// in tracking and are released at commit/rollback.
    ///
    /// <para>A lower value escalates earlier (fewer RPCs per read, larger lock granularity);
    /// a very high value effectively disables escalation. Tests may set this to 1–3 to exercise
    /// the escalation path without reading thousands of rows.</para>
    ///
    /// <para><b>Why the default is above a page read.</b> The whole-bucket lock conflicts with
    /// every write to the table by another transaction until the reader ends. A read that names a
    /// bounded set of rows (one player's items) must not take it, so the default sits above the row
    /// count of an ordinary OLTP read. It is not higher because the storage node keeps the range
    /// locks of one key space in a list: each acquire, and each write into the key space, walks
    /// that list.</para>
    ///
    /// Default: 1000.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int LockEscalationThreshold { get; init; } = 1000;

    /// <summary>
    /// Maximum concurrently in-flight operations the server executes per <c>CamusSql.BatchExecute</c>
    /// duplex stream before applying backpressure. Bounds one client's fan-out. Default: 64.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int GrpcBatchMaxInFlight { get; init; } = 64;

    /// <summary>
    /// Maximum live prepared statements one <c>CamusSql.BatchExecute</c> stream may register.
    /// <c>0</c> = unbounded. Exceeding it fails the PREPARE with
    /// <see cref="CamusDBErrorCodes.PreparedStatementLimitExceeded"/> rather than evicting an
    /// existing handle, so a client's live handles never stop working underneath it. Default: 512.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int GrpcMaxPreparedStatementsPerStream { get; init; } = 512;

    /// <summary>
    /// Maximum live REST prepared statements one principal may hold on this node. <c>0</c> =
    /// unbounded. Default: 512.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int RestMaxPreparedStatementsPerPrincipal { get; init; } = 512;

    /// <summary>
    /// Maximum live REST prepared statements this node will hold across all principals. <c>0</c> =
    /// unbounded. Guards a single node against a fleet of clients each holding its per-principal
    /// cap. Default: 8192.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int RestMaxPreparedStatements { get; init; } = 8192;

    /// <summary>
    /// How long a REST prepared statement may sit unused before the reaper drops it, in
    /// milliseconds. <c>0</c> disables reaping, so entries then live until they are closed or the
    /// process exits.
    ///
    /// <para>REST has no connection-scoped session the server can trust — connections are pooled,
    /// HTTP/2-multiplexed and load-balanced — so this idle timeout is the backstop for clients that
    /// never close what they prepared. Expiry is also checked on lookup, so an entry that outlives
    /// its timeout between sweeps is never executed. Default: 600000 (10 minutes).</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int PreparedStatementIdleTimeoutMs { get; init; } = 600_000;

    /// <summary>
    /// Interval between REST prepared-statement reaper sweeps, in milliseconds. Default: 60000.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int PreparedStatementSweepIntervalMs { get; init; } = 60_000;

    /// <summary>
    /// Largest statement, in bytes of retained text (database + SQL + parameter names, UTF-16), that
    /// may be prepared on either transport. <c>0</c> = unlimited.
    ///
    /// <para>Counting statements is not the same as bounding memory: a cap of 512 statements permits
    /// 512 × whatever the transport's maximum request size happens to be. This limit is what makes
    /// the count caps meaningful, by bounding the per-entry term. A statement over it is rejected as
    /// invalid input rather than as a quota failure — no amount of closing other statements would
    /// make it fit. Default: 65536 (64 KiB), which is far above any realistic parameterized
    /// statement.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxPreparedStatementBytes { get; init; } = 65_536;

    /// <summary>
    /// Total retained prepared-statement text this node will hold for REST clients, in bytes.
    /// <c>0</c> = unlimited. Default: 67108864 (64 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long RestMaxPreparedStatementBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Retained prepared-statement text one REST principal may hold, in bytes. <c>0</c> = unlimited.
    /// Matters most when authentication is disabled, since every caller then shares one anonymous
    /// principal. Default: 8388608 (8 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long RestMaxPreparedStatementBytesPerPrincipal { get; init; } = 8L * 1024 * 1024;

    /// <summary>
    /// Retained prepared-statement text one <c>BatchExecute</c> stream may hold, in bytes.
    /// <c>0</c> = unlimited. Default: 8388608 (8 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long GrpcMaxPreparedStatementBytesPerStream { get; init; } = 8L * 1024 * 1024;

    /// <summary>
    /// Maximum number of row + secondary-index mutations a single read-write transaction may
    /// accumulate, mirroring Cloud Spanner's per-commit mutation cap.
    ///
    /// <para>One CamusDB mutation = one row-blob write/delete <em>or</em> one secondary-index
    /// entry write/delete. Rows are stored as single KV blobs (not column-per-cell), so each
    /// INSERT counts as <c>1 + K</c> mutations (row + K index entries), and each UPDATE that
    /// touches an indexed column counts <c>1 + 2</c> per changed index (row rewrite + old-entry
    /// delete + new-entry insert). The counter is monotonic — updating the same row twice counts
    /// twice.</para>
    ///
    /// <para>A transaction that would exceed this limit throws
    /// <see cref="CamusDBErrorCodes.TransactionMutationLimitExceeded"/> (<c>CADB0506</c>) before
    /// any of the offending writes are sent to Kahuna. This error is <b>non-retryable</b>: the
    /// caller must split the work into smaller transactions.</para>
    ///
    /// <para><c>&lt;= 0</c> — limit is disabled; equivalent to today's unlimited behaviour.
    /// DDL and index-build transactions always run with limit = 0 regardless of this setting. Without a
    /// limit, the free-disk gate (<see cref="MinFreeDiskBytes"/>) still applies.</para>
    ///
    /// Default: <c>20_000</c> (matches Spanner's historical default).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxMutationsPerTransaction { get; init; } = 20_000;

    /// <summary>
    /// Stored size, in bytes, at or above which a <c>string</c>, <c>bytes</c> or array value moves out
    /// of its row into its own key, when the column's storage strategy allows it (<c>EXTENDED</c> or
    /// <c>EXTERNAL</c>). The size compared is the value after any compression, so a value that
    /// compresses below the threshold stays inline.
    ///
    /// <para>An out-of-line value costs one extra mutation per value on insert and delete, and one
    /// batched fetch per scan batch when a query reads its column. A query that does not name the column
    /// never fetches it, and an update of another column never rewrites it.</para>
    ///
    /// <para>A size decision only: results are identical at any value. <c>&lt;= 0</c> keeps every new
    /// value inline; values already out of line keep reading. Read per statement by the insert and
    /// update paths, so a change applies to the next statement.</para>
    ///
    /// Default: <c>2048</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int LargeValueThresholdBytes { get; init; } = 2048;

    /// <summary>
    /// Whether the writer may LZ4-compress a <c>string</c>, <c>bytes</c> or array value of at least
    /// 256 bytes when the column's storage strategy allows it (<c>EXTENDED</c> or <c>MAIN</c>). Reads
    /// ignore this setting completely: every stored cell records whether it is compressed, so turning
    /// compression off never makes a value unreadable. Read per statement by the insert and update
    /// paths.
    ///
    /// Default: <c>true</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool LargeValueCompressionEnabled { get; init; } = true;

    /// <summary>
    /// Minimum saving, in percent, for a compressed value to be stored compressed. A compressed form
    /// that saves less is discarded and the raw bytes are stored, so data that does not compress (float32
    /// embeddings, images, archives) never pays a decompression on read. Values outside 0–99 are
    /// clamped. Read per statement by the insert and update paths.
    ///
    /// Default: <c>12</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int LargeValueCompressionMinSavingPercent { get; init; } = 12;

    /// <summary>
    /// Rows read and rewritten per transaction by <c>ALTER TABLE ... REWRITE STORAGE</c>, the explicit
    /// conversion of rows written before their current storage rules. Each rewritten row costs
    /// <c>1 + k</c> mutations for <c>k</c> out-of-line values, so this must stay well below
    /// <see cref="MaxMutationsPerTransaction"/> divided by the widest row's cost, or a batch would trip
    /// the mutation limit. Read once per statement.
    ///
    /// Default: <c>200</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int LargeValueRewriteBatchRows { get; init; } = 200;

    /// <summary>
    /// Upper bound, in bytes, on the decoded size of the compressed and out-of-line cells that one read
    /// resolves at a time. A stored row can be far smaller than its values: a compressed cell expands up
    /// to 255 times, and an out-of-line cell is a 16-byte pointer. A scan window, a batch read and a
    /// storage rewrite batch therefore close on this bound as well as on their row count, so a table of
    /// large compressible values cannot make one read hold gigabytes before it returns a row. The bound
    /// uses the lengths the row records, before any value is fetched or decompressed. One row larger than
    /// the bound is resolved alone. <c>&lt;= 0</c> removes the bound.
    ///
    /// <para>Runtime: the table store takes a new value through its options swap, and a storage rewrite
    /// reads it when the statement starts. Node scope: it bounds this node's memory and never changes a
    /// result.</para>
    ///
    /// Default: <c>67108864</c> (64 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long LargeValueResolveBatchBytes { get; init; } = 64L * 1024 * 1024;

    /// <summary>
    /// Maximum nesting depth for view-over-view expansion.
    ///
    /// <para>A backstop, not the defense: a cycle is rejected at DDL time by walking the stored
    /// dependency ids, and the expansion stack rejects a cycle again at read time. This cap only
    /// bounds a legitimately-but-absurdly deep chain, so the failure it produces is a clear error
    /// rather than a stack overflow.</para>
    ///
    /// Default: <c>32</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxViewExpansionDepth { get; init; } = 32;

    /// <summary>
    /// Most bytes the normalized SQL of one view or materialized-view body may have. Checked at
    /// <c>CREATE</c> and <c>CREATE OR REPLACE</c>, where the author can fix it, and refused with
    /// <see cref="CamusDBErrorCodes.ViewComplexityLimitExceeded"/>. Read per statement.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>1048576</c> (1 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long MaxViewDefinitionBytes { get; init; } = 1024 * 1024;

    /// <summary>
    /// Most syntax-tree nodes one view or materialized-view body may have, checked at <c>CREATE</c>.
    /// Bytes alone do not bound the work of a body: a short text can be a deep or wide tree.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>200000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long MaxViewDefinitionNodes { get; init; } = 200_000;

    /// <summary>
    /// Most output columns one view or materialized view may have, checked at <c>CREATE</c>. Matches
    /// PostgreSQL's per-relation column limit.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>1600</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxViewOutputColumns { get; init; } = 1_600;

    /// <summary>
    /// Most relations — tables, views and materialized views — one view body may read directly,
    /// checked at <c>CREATE</c>. Every dependency is an edge that drop, rename and cycle checks walk.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>1000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxViewDirectDependencies { get; init; } = 1_000;

    /// <summary>
    /// Most syntax-tree nodes the expansion of the views one statement reads may produce, counting
    /// every body as often as it is expanded.
    ///
    /// <para>This and <see cref="MaxViewExpandedRelations"/> are what bound a view graph that is
    /// shallow but wide: when each level reads the level below twice, ten levels expand 1024 copies
    /// of the bottom view, and <see cref="MaxViewExpansionDepth"/> — which bounds nesting only — never
    /// trips. Each view is charged before its body is copied, so the statement fails with
    /// <see cref="CamusDBErrorCodes.ViewComplexityLimitExceeded"/> before the memory is spent. The
    /// same budget applies when <c>CREATE VIEW</c> binds a body that reads other views, so an
    /// adversarial definition is refused when it is created.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>2000000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long MaxViewExpandedNodes { get; init; } = 2_000_000;

    /// <summary>
    /// Most view references the expansion of one statement may substitute, counting a view as often
    /// as it is expanded. See <see cref="MaxViewExpandedNodes"/>.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxViewExpandedRelations { get; init; } = 10_000;

    /// <summary>
    /// Rows written per transaction while a materialized-view <c>REFRESH</c> populates its new
    /// contents.
    ///
    /// <para>Must stay below <see cref="MaxMutationsPerTransaction"/>, and by a margin: each row
    /// costs <c>1 + K</c> mutations for a relation with K indexes, so a chunk size close to the
    /// mutation cap would fail on any indexed materialized view. Refresh chunks precisely because a
    /// single-transaction rebuild cannot work for a relation of any real size.</para>
    ///
    /// Default: <c>10_000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaterializedViewRefreshChunkRows { get; init; } = 10_000;

    /// <summary>
    /// Whether this node may run materialized-view refresh work. Turning it off does not disable
    /// materialized views — reads and DDL keep working — it only stops this node from executing a
    /// refresh, for a node that should not carry background work.
    ///
    /// Default: <c>true</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool MaterializedViewRefreshEnabled { get; init; } = true;

    /// <summary>
    /// How many times the background sweep may restart a materialized-view refresh that was
    /// interrupted — by a crashed process, or by a node that lost leadership part-way — before it
    /// gives up and leaves the view holding its previous contents.
    ///
    /// <para>A restart is a fresh rebuild, not a continuation: the interrupted run's partial output is
    /// discarded and the body is read again at a new snapshot. Resuming mid-scan would require the
    /// body's row order to be identical across executions, which the planner does not promise for a
    /// join or an aggregate, and a resumed non-deterministic body produces a materialized view with
    /// duplicated and missing rows.</para>
    ///
    /// <para>The cap is what keeps a rebuild that fails <i>deterministically</i> — a source relation
    /// that no longer satisfies a constraint, say — from being retried forever by a janitor nobody is
    /// watching. Set it to <c>0</c> to disable takeover entirely: the sweep then only reclaims the
    /// abandoned staging storage, and the refresh must be issued again by hand.</para>
    ///
    /// Default: <c>3</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaterializedViewRefreshTakeoverAttempts { get; init; } = 3;

    /// <summary>
    /// Lease, in milliseconds, on the snapshot-floor hold a materialized-view <c>REFRESH</c> takes on
    /// the MVCC history it reads.
    ///
    /// <para>A rebuild reads its source at one pinned snapshot for its whole duration, and the hold is
    /// what keeps revision GC from reclaiming that history under it. The hold is renewed every
    /// lease/3 while the rebuild runs and fails closed — the refresh aborts and the view keeps its
    /// previous contents — once renewal stops being confirmed inside the lease. A longer lease rides
    /// out a longer stall of the renewing node; a shorter one releases history sooner after a node
    /// dies mid-rebuild.</para>
    ///
    /// <para>Separate from <see cref="BranchSnapshotHoldLeaseMs"/>, which the refresh used to borrow:
    /// a branch's hold lives as long as the branch, a refresh's only as long as one rebuild, and an
    /// operator tuning one should not be tuning the other by accident. Read when each refresh acquires
    /// its hold, so a change applies from the next refresh. Must be &gt;= 5000.</para>
    ///
    /// Default: <c>300_000</c> (5 min).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaterializedViewRefreshHoldLeaseMs { get; init; } = 300_000;

    /// <summary>
    /// How long, in milliseconds, a row read of an optimistic read-write transaction waits for a write
    /// that another transaction has staged on the row and not yet committed. Without the wait the read
    /// returns the committed value below that write, and an <c>UPDATE</c> of the row by the reading
    /// transaction then fails with a retryable conflict once the other transaction commits. With it the
    /// read returns the value the other transaction committed, and the update goes through. A set
    /// that still cannot succeed is refused at once instead of after the other commit. A read that
    /// reaches the limit is answered without the wait. <c>0</c> turns the wait off.
    /// Kahuna caps the value at its own limit of 1000 ms.
    /// Default: 100 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int OptimisticIntentWaitMs { get; init; } = 100;

    /// <summary>
    /// Whether an <c>INSERT</c>, <c>UPDATE</c> or <c>DELETE</c> that another transaction holds back waits in
    /// Kahuna for the key. Kahuna wakes the write when the key is free. With false the statement sleeps between
    /// two attempts (1, 2, 4 … up to 50 ms), so a key can be free while every writer of it sleeps. The limit of
    /// the wait is <see cref="LockWaitDeadlineMs"/> with either value, and the wait-die rule is the same. A
    /// pessimistic transaction waits for its key locks before it writes, and sleeps between those attempts with
    /// either value.
    /// Default: true.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool WriteKeyWaitEnabled { get; init; } = true;

    /// <summary>
    /// Whether a Serializable read-write transaction with optimistic locking takes a shared lock on each
    /// single key it reads, and an exclusive lock on each row it updates or deletes. With false, the default,
    /// such a transaction takes no lock for a read of one key: the read is recorded in the transaction's
    /// read set and proved at commit, and a key it read and then wrote is proved as the base of the write.
    /// Its reads are held to one point in time, and its writes give way to an older transaction that read
    /// the key and is still running. Scans keep their range locks in both cases. True restores the locks.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public bool SerializableOptimisticPointLocks { get; init; } = false;

    /// <summary>
    /// Whether the write phase of an <c>UPDATE</c> or <c>DELETE</c> takes a row from the transaction's
    /// own earlier read by key and does not read the row again. It applies to a Serializable read-write
    /// transaction with optimistic locking that proves its single-key reads at commit
    /// (<see cref="SerializableOptimisticPointLocks"/> false), and to a row the transaction read by key
    /// and has not written since. Such a transaction is held to the row version of its first read, so
    /// the second read returns the same row, or reports that the row changed. With the reuse a changed
    /// row is reported by the write or by the commit. False reads the row again.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool TransactionReadReuseEnabled { get; init; } = true;

    /// <summary>
    /// Wall-clock cap, in milliseconds, for a single lock-acquire retry loop during Serializable
    /// conflicts. Bounds deadlock and persistent lock-conflict latency per operation.
    /// Default: 500 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int LockWaitDeadlineMs { get; init; } = 500;

    /// <summary>
    /// Wall-clock cap, in milliseconds, for a lock or write that keeps waiting on a key whose value is
    /// still replicating, or whose previous writer has committed but not yet settled (Kahuna answers
    /// <c>WaitingForReplication</c>). Such a wait is not a lock conflict: no other transaction holds the
    /// key, the store only has not caught up, so it gets its own budget instead of
    /// <see cref="LockWaitDeadlineMs"/>, which stays short to resolve deadlocks (a foreign range lock
    /// answers <c>MustRetry</c>, and a round that meets one is bounded by that deadline whatever else it
    /// met). Sized like Kahuna's own page retry budget for the same answer on a scan. A node that
    /// rewrites many rows a large transaction committed an instant earlier settles that commit in the
    /// background for longer than a lock conflict is allowed to last; a budget below that settlement
    /// fails the statement with <see cref="CamusDBErrorCodes.TransactionMustRetry"/> although nothing
    /// conflicts.
    /// Default: 5000 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int ReplicationWaitDeadlineMs { get; init; } = 5_000;

    /// <summary>
    /// Maximum length (in UTF-16 <c>string.Length</c> units) for any user-facing identifier:
    /// database names, table names, column names, and index names (including rename targets).
    /// <para>
    /// Replaces the former hard-coded 255-character limit with a tighter, configurable cap.
    /// Pre-existing names that exceed this value continue to load — the limit gates only new
    /// creation and rename operations, not existing schema reads.
    /// </para>
    /// <para><c>&lt;= 0</c> — limit is disabled (no length enforcement).</para>
    /// Default: <c>64</c> (matches MySQL / PostgreSQL identifier limits).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxIdentifierLength { get; init; } = 64;

    /// <summary>
    /// Maximum number of user-declared columns allowed per table. Counts the columns visible in
    /// <c>CREATE TABLE</c> and after each <c>ALTER TABLE ADD COLUMN</c>. Internal reserved columns
    /// (e.g. <c>_id</c>) are not user-declarable and do not count toward the cap.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>512</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxColumnsPerTable { get; init; } = 512;

    // ──────────────────────────────────────────────────────────────────────────
    // Spill-to-disk
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Gates all spill-to-disk behaviour. When <c>true</c> (default), each blocking operator writes
    /// sorted runs or partitioned rows to temp files once its buffer reaches
    /// <see cref="SpillThresholdRows"/> rows or <see cref="SpillThresholdBytes"/> estimated bytes.
    /// If the temp store is unwritable and spill is required,
    /// <see cref="CamusDBErrorCodes.SpillStorageUnavailable"/> is thrown, and the operator does not
    /// buffer unbounded memory. When <c>false</c>, blocking operators keep unbounded in-memory
    /// buffers, so a large input can exhaust the process heap, and a hash-join build past
    /// <see cref="HashJoinMaxBuildRows"/> rows or <see cref="HashJoinMaxBuildBytes"/> estimated bytes
    /// falls back to a nested-loop join. The browser playground
    /// sets it to <c>false</c>, because its file system is in memory and a spill there frees no
    /// memory.
    ///
    /// Default: <c>true</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool SpillEnabled { get; init; } = true;

    /// <summary>
    /// Per-operator in-memory row cap before the operator begins spilling to disk.
    /// Applies independently to each blocking operator (sort, hash-join build, GROUP BY, …).
    /// The operator accumulates up to this many rows in memory; when the next row would exceed
    /// the cap, the current in-memory buffer is sorted/serialised and written as a spill run.
    ///
    /// Ignored when <see cref="SpillEnabled"/> is <c>false</c>.
    ///
    /// Default: <c>500_000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SpillThresholdRows { get; init; } = 500_000;

    /// <summary>
    /// Per-operator in-memory byte cap before the operator begins spilling to disk, checked beside
    /// <see cref="SpillThresholdRows"/>: an operator spills when it reaches either cap. A row count
    /// alone does not bound the heap — ten thousand narrow rows and ten thousand rows that each hold
    /// a 64 KiB string differ by three orders of magnitude — so this cap gives each retaining
    /// operator a memory ceiling that does not depend on the row width.
    ///
    /// <para>The bytes are an estimate (<c>RowMemoryEstimator</c>), charged per buffered row from
    /// its representation: the cell count, the string and bytes lengths, and the whole KV buffer a
    /// borrowed row keeps alive. There is no deep object walk, and the estimate errs high. The cap is
    /// per operator, like the row cap, so a statement with several retaining operators, or several
    /// statements at once, can hold a multiple of it.</para>
    ///
    /// <para>It covers the external sort, the bounded top-k retention (which moves to a spilling
    /// selection that keeps about k rows on disk when its retained rows pass the cap), GROUP BY group state, DISTINCT, the hash-join
    /// build and its Grace partitions, and the spill-capable row and value buffers. Group state is
    /// charged when a group is admitted. A built-in aggregate whose state grows inside one group (a
    /// MIN or MAX over strings) is not charged for that growth; the <c>jsonb_agg</c> and
    /// <c>jsonb_object_agg</c> states are, row by row. Ignored when <see cref="SpillEnabled"/> is
    /// <c>false</c>: without spill an operator has nowhere to put the rows, so the spill-off behavior
    /// does not change. One reader applies it with spill off too: a GIN index scan whose candidate
    /// row ids pass this cap or <see cref="SpillThresholdRows"/> continues as a table scan with the
    /// same filter, which needs no disk.
    /// <c>&lt;= 0</c> removes the byte cap and leaves only the row cap. Runtime-mutable and
    /// node-scoped for the same reasons as <see cref="SpillThresholdRows"/>.</para>
    ///
    /// Default: <c>256 MiB</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long SpillThresholdBytes { get; init; } = 256L * 1024 * 1024;

    /// <summary>
    /// Maximum number of simultaneously-open spill-run readers during a k-way merge pass.
    /// When the number of spilled runs exceeds this value, a multi-pass merge is performed:
    /// runs are merged in groups of <c>SpillMergeFanIn</c> until a single merged output remains.
    ///
    /// Ignored when <see cref="SpillEnabled"/> is <c>false</c>.
    ///
    /// Default: <c>16</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SpillMergeFanIn { get; init; } = 16;

    /// <summary>
    /// When set, the query decode path produces slot-backed <c>QueryRow</c> rows — one
    /// <c>ValueSlot[]</c> per row and zero per-cell <c>ColumnValue</c> objects, materialized lazily on
    /// access — so a filtered-out row never allocates a <c>ColumnValue</c> for its projection cells.
    /// The eager <c>ColumnValue[]</c> path (the default) decodes each cell to a <c>ColumnValue</c> up
    /// front. Both paths are value-identical.
    ///
    /// <para>
    /// <b>Default is <c>true</c></b>. It was originally off because the slot path was a
    /// selectivity-dependent trade: with the old whole-row consumers, a non-selective scan or
    /// <c>SELECT *</c> materialized every cell anyway, so the slot array plus lazy cache were pure
    /// overhead (~26% more allocation on <c>SELECT *</c>). That regression case no longer exists:
    /// filter, sort, and the hash operators consume slots natively, and the REST/gRPC response sinks
    /// serialize a projected cell straight from its <c>ValueSlot</c> (<c>QueryRow.TryGetSlot</c>)
    /// without ever materializing a <c>ColumnValue</c> — measured through the real JSON sink,
    /// unfiltered <c>SELECT *</c> is now ~12% faster and ~17% lighter slot-backed, and selective
    /// scans win by more. Set to <c>false</c> as the kill-switch / eager A/B baseline.
    /// See BENCH-RESULTS.md → "Slot-backed decode (A/B)" and "Slot-direct response sinks".
    /// </para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool SlotBackedDecode { get; init; } = true;

    /// <summary>
    /// Global policy for borrowed (zero-copy) decode, which backs a decoded scan row with a
    /// <see cref="CamusDB.Core.Storage.Kv.RowView"/> over the raw KV bytes instead of an eager
    /// <c>ValueSlot[]</c> — an unread cell then decodes nothing (not even to a slot) and no per-row slot
    /// array is allocated, a win on selective scans over wide or string/bytes-heavy rows. Three states,
    /// default <see cref="BorrowedDecodePolicy.Adaptive"/>:
    /// <list type="bullet">
    /// <item><see cref="BorrowedDecodePolicy.Adaptive"/> — the scanner opts in per query for the case it
    ///   strictly wins: a residual filter and no row-retaining operator downstream (see
    ///   <c>QueryScanner.ShouldUseBorrowedDecode</c>). Unfiltered <c>SELECT *</c> and retaining scans stay
    ///   eager. This is the production default.</item>
    /// <item><see cref="BorrowedDecodePolicy.ForceBorrowed"/> — borrowed on <i>every</i> scan, including
    ///   <c>SELECT *</c> (a small loss with no rejects to save on) and retaining scans (whose
    ///   retained-memory cost is not yet bounded by copy-on-retain). For A/B measurement.</item>
    /// <item><see cref="BorrowedDecodePolicy.ForceEager"/> — borrowed off everywhere: the kill-switch /
    ///   eager A/B baseline.</item>
    /// </list>
    /// Takes precedence over <see cref="SlotBackedDecode"/> when both would apply. Per-scan control lives
    /// on <see cref="CamusDB.Core.Storage.Kv.RowEncoder.RowDecodeState.BorrowedDecode"/>; each accessed
    /// cell materializes at most once (the row caches it), so borrowed never re-decodes a cell.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public BorrowedDecodePolicy BorrowedDecode { get; init; } = BorrowedDecodePolicy.Adaptive;

    /// <summary>
    /// Upper bound on a single spill-run record's declared payload length, checked before the
    /// reader allocates or rents a buffer for it. A spill file is trusted engine output, but the
    /// frame-length prefix is still read straight off disk, so a corrupt or truncated file could
    /// otherwise name an absurd length and drive an <see cref="OutOfMemoryException"/> or a huge
    /// pool rent. A length that is negative or exceeds this cap is rejected as
    /// <see cref="CamusDBErrorCodes.SpillStorageUnavailable"/> instead. Generous by default so it
    /// never trips on a legitimately wide row (large Bytes/Array columns).
    ///
    /// Default: <c>256 MiB</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int SpillMaxFrameBytes { get; init; } = 256 * 1024 * 1024;

    /// <summary>
    /// Limit on the total bytes of all live spill files on this node, summed over every query that
    /// spills at the same time. A write that would pass it fails its statement with
    /// <see cref="CamusDBErrorCodes.SpillLimitExceeded"/>, and the statement's spill files are deleted.
    ///
    /// <para>Spill files share the volume with the storage engine, and a storage engine that hits a
    /// full disk enters an error state that a restart does not clear. This limit stops one large query
    /// from taking that space. A spill also never takes the volume below
    /// <see cref="MinFreeDiskBytes"/>, the watermark that stops writes of rows, whatever this limit is: that check
    /// fails with <see cref="CamusDBErrorCodes.InsufficientDiskSpace"/>. Size this limit to the space
    /// the node can lend to temporary files.</para>
    ///
    /// <para><c>&lt;= 0</c> removes the total limit; the free-space floor still applies.
    /// Node-scoped: disks fill per node. Runtime-mutable: each spill scope reads the value from the
    /// options of its statement, so a change applies from the next spilling statement. Ignored when
    /// <see cref="SpillEnabled"/> is <c>false</c>.</para>
    ///
    /// Default: <c>8 GiB</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long SpillMaxTotalBytes { get; init; } = 8L * 1024 * 1024 * 1024;

    /// <summary>
    /// <b>Test-only override.</b> When non-null, replaces <see cref="SpillThresholdRows"/> with
    /// this value for every operator, forcing spill on tiny inputs so the spill code path runs
    /// deterministically in unit tests without large data sets. Has no production use.
    ///
    /// Operators read this via <see cref="SpillEffectiveThreshold"/>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int? ForceSpillThresholdRows { get; init; } = null;

    /// <summary>
    /// Returns the effective spill-row threshold: <see cref="ForceSpillThresholdRows"/> when set
    /// (test override), otherwise <see cref="SpillThresholdRows"/>.
    /// </summary>
    public int SpillEffectiveThreshold => ForceSpillThresholdRows ?? SpillThresholdRows;

    /// <summary>
    /// Returns the effective per-operator byte cap: <see cref="SpillThresholdBytes"/> when it is
    /// positive, otherwise <see cref="long.MaxValue"/> (no byte cap). Operators compare their
    /// estimated buffered bytes against this value only when <see cref="SpillEnabled"/> is set.
    /// </summary>
    public long SpillEffectiveThresholdBytes => SpillThresholdBytes > 0 ? SpillThresholdBytes : long.MaxValue;

    /// <summary>
    /// Maximum number of user-visible secondary indexes allowed per table. The implicit primary-key
    /// index (<c>~pk</c>) and any internal <c>~</c>-prefixed indexes are exempt and do not count.
    /// Checked on each <c>ALTER INDEX ADD INDEX / ADD UNIQUE</c> operation.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>64</c> (matches MySQL's per-table secondary-index cap).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxIndexesPerTable { get; init; } = 64;

    /// <summary>
    /// Maximum number of columns a single index may span, counting <b>both</b> its key columns and its
    /// stored/payload (<c>INCLUDE</c>) columns. Guards against a covering index that duplicates an
    /// unbounded amount of row data into every entry value. Checked at DDL time when an index is
    /// created (standalone <c>CREATE/ALTER INDEX</c> and inline <c>CREATE TABLE</c> constraints).
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>32</c> (matches SQL Server's key+included column ceiling).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxIndexColumns { get; init; } = 32;

    /// <summary>
    /// Maximum encoded byte size of an index entry's stored/payload (<c>INCLUDE</c>) tuple. Guards
    /// against a single oversized <c>String</c>/<c>Bytes</c>/<c>Array</c> included value bloating every
    /// index entry, its replication, and the enclosing transaction batch. Checked at write time
    /// (INSERT/UPDATE/backfill) after the tuple is encoded and before the KV mutation is issued; a row
    /// whose tuple exceeds this is rejected with <see cref="CamusDBErrorCodes.SchemaLimitExceeded"/>.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>4096</c> (4 KiB); tune against Kahuna's preferred value/batch sizes.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxIndexIncludeTupleBytes { get; init; } = 4096;

    /// <summary>
    /// Maximum number of tables allowed in a single database. Checked at <c>CREATE TABLE</c>
    /// time against the database's current persisted table set. <c>CREATE TABLE IF NOT EXISTS</c>
    /// that resolves to an already-existing table is exempt — the table already counts.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxTablesPerDatabase { get; init; } = 10_000;

    /// <summary>
    /// Maximum number of databases the registry may hold. Checked at <c>CREATE DATABASE</c>, at a
    /// branch create and at a relink, under the registry's write lock, against this node's view of
    /// the registry. Each database costs a descriptor, a transaction manager and a schema-log
    /// subscription on every node that opens it, so without a cap a loop of short statements grows
    /// memory and meta keys with no bound. A create refused by this cap gets
    /// <see cref="CamusDBErrorCodes.SchemaLimitExceeded"/>.
    ///
    /// <para>The count is the registry cache of the node that runs the create. Two creates on two
    /// nodes at the same moment can each see one free slot, so the cluster can go past the cap by the
    /// number of nodes that create at once. That is acceptable for a resource bound; it is not a
    /// uniqueness guarantee.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxDatabases { get; init; } = 10_000;

    /// <summary>
    /// Largest inline SQL statement this node parses, in UTF-8 bytes. Checked before the parse, so a
    /// statement over the limit costs no lexer or parser work and no parse-tree memory. A unique
    /// statement always misses the parse cache, so without this bound every request can make the node
    /// parse a statement as large as the request body. A refused statement gets
    /// <see cref="CamusDBErrorCodes.StatementTooLarge"/>.
    ///
    /// <para>Bound parameter values do not count: they are not parsed. A large bulk INSERT can bind its
    /// values instead of inlining them. A prepared statement has its own, smaller limit,
    /// <see cref="MaxPreparedStatementBytes"/>, because the node keeps its text.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>8388608</c> (8 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxStatementBytes { get; init; } = 8 * 1024 * 1024;

    /// <summary>
    /// Most rows one response of a buffered transport may hold: <c>/execute-sql-query</c>,
    /// <c>/query</c>, and the RETURNING rows that the stream endpoints collect before their commit. These
    /// transports keep the whole result in memory before they send the first byte, so without a bound
    /// one short statement such as <c>SELECT * FROM a, b</c> over two tables of 100,000 rows fills the
    /// managed heap and the process dies with no error to the caller. A result past the cap is refused with
    /// <see cref="CamusDBErrorCodes.ResultSetTooLarge"/> and its transaction is rolled back.
    ///
    /// <para>The streaming transports (<c>/execute-sql-query-stream</c> and the gRPC query stream) send
    /// rows as they are read and are not bounded by this setting. A caller that needs a larger result
    /// uses one of them, or pages with <c>LIMIT</c>/<c>OFFSET</c>.</para>
    ///
    /// <para>Each query that a trigger or a procedure sends through its SQL session has the same bound, on
    /// every transport, because the session gives the whole result to the C# code.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>1000000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxBufferedResultRows { get; init; } = 1_000_000;

    /// <summary>
    /// Most estimated memory, in bytes, that one response of a buffered transport, or one query of a
    /// trigger or a procedure, may hold. The companion of <see cref="MaxBufferedResultRows"/>: a row count
    /// alone allows a result of a million wide rows. The estimate is the one the query result cache uses, and
    /// it errs high.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>268435456</c> (256 MiB).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long MaxBufferedResultBytes { get; init; } = 256L * 1024 * 1024;

    /// <summary>
    /// Most steps of the recursive term of one recursive CTE (<c>WITH RECURSIVE</c>) that may make rows.
    /// A recursion with no end otherwise runs until the disk is full, because a statement has no time
    /// limit. The first row of a step past the limit fails the statement with
    /// <see cref="CamusDBErrorCodes.RecursiveQueryLimitExceeded"/>, so a recursion of exactly this many
    /// steps ends normally. The recursive UNION reads the value from its database's options each time it
    /// runs, so a change applies to the next statement. Cluster scope: a node with another value would
    /// fail a statement that another node runs.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxRecursiveCteIterations { get; init; } = 10_000;

    /// <summary>
    /// Most rows that one run of a recursive CTE may make, the rows of the non-recursive term included.
    /// The work table of each step spills to disk under the spill settings, and a recursion with UNION
    /// keeps one copy of each row in memory to drop the rows it already returned, so this bounds both.
    /// A row past the limit fails the statement with <see cref="CamusDBErrorCodes.RecursiveQueryLimitExceeded"/>.
    /// Read and scoped as <see cref="MaxRecursiveCteIterations"/> is.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000000</c> (about 1 GB of narrow rows).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long MaxRecursiveCteRows { get; init; } = 10_000_000;

    /// <summary>
    /// Most rows that one read of a function in <c>FROM</c>, such as <c>generate_series</c>, may make.
    /// One short statement can ask for a series of a trillion rows, and a statement has no time limit by default,
    /// so without this limit an aggregate, a sort or a filter over that series runs for hours.
    /// The count includes the rows that a filter then drops, because each row costs the work to make it.
    /// The row past the limit fails the statement with
    /// <see cref="CamusDBErrorCodes.TableFunctionRowLimitExceeded"/>.
    /// <para>The count applies to each read. A <c>LIMIT</c> that stops the read early keeps the read under
    /// the limit, so <c>LIMIT 10</c> over a larger series returns its rows. A join that reads the function
    /// again starts a new count. The check runs while the rows are made, because the value of a parameter
    /// argument is known only then.</para>
    /// <para>The leaf scan reads the value from its database's options at the start of each read, so a
    /// change applies to the next statement. Cluster scope: a node with another value would fail a
    /// statement that another node runs.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>5000000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public long MaxTableFunctionRows { get; init; } = 5_000_000;

    /// <summary>
    /// Most relations one SQL statement may read. A statement past the limit fails with
    /// <see cref="CamusDBErrorCodes.TooManyTablesInStatement"/> before it is bound or planned.
    /// Planning time and memory grow about with the square of the relations in one join block, and
    /// nothing else bounds the relations of a whole statement: the nesting limit stops one block at
    /// about 300, but many blocks of that size stay within it.
    /// <para>The count covers the tables, materialized views and functions in <c>FROM</c> of every
    /// join, subquery, derived table, CTE and view body, after view expansion, and the table that an
    /// <c>UPDATE</c> or <c>DELETE</c> changes. A derived table, view or CTE reference counts as the
    /// relations of its query, or as one when it reads none. See
    /// <see cref="SQLParser.StatementTableCount"/>.</para>
    /// <para>The SQL entry points read the value for each statement, so a change applies to the next
    /// statement. Cluster scope: a node with another value would refuse a statement that another node
    /// runs, and a view body that one node accepts.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>64</c>, the most leaves the join graph of one block handles.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxTablesPerStatement { get; init; } = 64;

    /// <summary>
    /// Most milliseconds one SQL statement may run. A statement still running at the limit fails with
    /// <see cref="CamusDBErrorCodes.StatementTimeout"/>; the transaction rules of any failed statement
    /// apply, so nothing it wrote is kept.
    /// <para>The budgets of an inline function apply to one call, and a statement can call a function
    /// once per row, so this is the setting that bounds <c>SELECT f(x) FROM big_table</c>. It bounds
    /// plain SQL too.</para>
    /// <para>A read stops wherever it is, through its cancellation token. A write never observes a
    /// cancel once it has written, so it checks the time itself, at each row it reads or writes and in
    /// each inline function call and trigger it runs. The SQL that a trigger or a procedure runs is part
    /// of the statement that fired it and has the same deadline. Schema DDL is not bounded, except
    /// <c>CREATE TABLE … AS</c>. Each automatic retry of a Serializable autocommit statement starts
    /// its own clock. See <see cref="CommandsExecutor.StatementDeadline"/>.</para>
    /// <para>The engine reads the value at the start of each statement, so a change applies to the next
    /// statement. Cluster scope: the same statement must get the same limit on every node.</para>
    /// <para><c>&lt;= 0</c> — no limit.</para>
    /// Default: <c>0</c>, as in PostgreSQL: a limit would fail long statements that work today.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int StatementTimeoutMs { get; init; }

    /// <summary>
    /// Most explicit transactions (<c>/start-transaction</c>, gRPC <c>BeginTransaction</c> and the
    /// <c>BEGIN</c> of a batch stream) that this node keeps open at one time. Each one holds tracking
    /// state, and after its first write a Kahuna session, its locks and its key set, until a commit,
    /// a rollback or the idle reaper ends it. Without a cap a loop of empty begins grows that state
    /// with no bound. A begin past the cap is refused with
    /// <see cref="CamusDBErrorCodes.ConcurrencyLimitExceeded"/>, which the caller can retry after other
    /// transactions end. Autocommit statements are not counted and never refused by this cap.
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxOpenExplicitTransactions { get; init; } = 10_000;

    /// <summary>
    /// Most client connections (HTTP, HTTPS and gRPC listeners together) this node accepts at one
    /// time. A connection past the cap is closed when it is accepted, before a request is read. The
    /// Raft listener is not counted, so peer traffic is never refused by this cap.
    /// <para>The check reads the current snapshot for each accepted connection, so a new value applies
    /// to the next connection. Connections that are already open are not closed.</para>
    /// <para><c>&lt;= 0</c> — limit is disabled.</para>
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxClientConnections { get; init; } = 10_000;

    /// <summary>
    /// PBKDF2-HMAC-SHA256 iteration count used when hashing a user password
    /// (<c>CREATE USER … IDENTIFIED …</c> / <c>ALTER USER … IDENTIFIED …</c>). Deliberately high so a
    /// stolen catalog cannot be brute-forced cheaply; the value in force is stored <b>with</b> each
    /// credential so raising this later does not invalidate existing hashes (they verify at their own
    /// stored count and can be upgraded on next login in the enforcement phase). OWASP's current
    /// PBKDF2-HMAC-SHA256 floor is 600,000.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int PasswordHashIterations { get; init; } = 600_000;

    /// <summary>
    /// Master switch for SQL authentication and authorization. When <c>false</c> (the default and the
    /// state of every existing deployment), no credentials are required and no privilege checks run —
    /// the auth catalog is inert metadata and behavior is exactly as before Phase 2. When <c>true</c>,
    /// requests must present a valid bearer token and every statement is privilege-checked; the server
    /// refuses to start with auth enabled and no superuser in the catalog unless a bootstrap secret is
    /// supplied (fail-closed — never an open admin window).
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool AuthenticationEnabled { get; init; } = false;

    /// <summary>
    /// One-time bootstrap superuser name, read from an external secret provider / environment at
    /// startup (never a plaintext password in <c>config.yml</c>). Empty when unset. Paired with
    /// <see cref="BootstrapSuperuserPassword"/>: on a start with no superuser in the catalog they create
    /// exactly one via a transactional create-if-absent; once a superuser exists the bootstrap values are
    /// ignored with a warning. Ordinary accounts do not count.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public string BootstrapSuperuser { get; init; } = "";

    /// <summary>Bootstrap superuser cleartext password from the external secret. Empty when unset. Used
    /// once at first start and never persisted in cleartext — see <see cref="BootstrapSuperuser"/>.</summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public string BootstrapSuperuserPassword { get; init; } = "";

    /// <summary>
    /// Server-side key used to HMAC access-token secrets before they are stored in the session
    /// catalog, so a catalog leak does not yield usable tokens. Common to every cluster node, sourced
    /// from an external secret/environment, never stored in the catalog. When empty (auth disabled or
    /// unconfigured) tokens are not issued. A future key id enables rotation.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public string AccessTokenServerKey { get; init; } = "";

    /// <summary>
    /// Absolute lifetime of an access token. Short by design — there is no sliding expiry or refresh
    /// token initially; re-login is the refresh. Expired tokens are rejected with
    /// <see cref="CamusDBErrorCodes.AuthenticationFailed"/>.
    ///
    /// <para>The lifetime bounds how long a token may be <em>presented</em>. A long-lived stream that
    /// presented it while it was valid is not ended by the expiry alone, only by a logout, a
    /// revocation, a password change or a dropped account — see <see cref="Auth.StreamAuthority"/>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public TimeSpan AccessTokenTtl { get; init; } = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Maximum staleness of a per-node authorization cache hit. A token/privilege snapshot cached on
    /// one node is trusted for at most this long before it revalidates the credential/authorization
    /// epochs against the catalog, so a revoke on another node takes effect within this bound. Set to
    /// zero to force an authoritative lookup on every request (immediate revocation, higher cost).
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public TimeSpan AuthenticationCacheTtl { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Maximum number of password-verification (PBKDF2) operations allowed to run concurrently across
    /// all logins. Bounds the CPU an attacker can tie up with a login flood, since each verification is
    /// deliberately expensive. Excess logins queue briefly; sustained saturation surfaces as
    /// <see cref="CamusDBErrorCodes.TooManyAuthAttempts"/>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int LoginKdfMaxConcurrency { get; init; } = 8;

    /// <summary>Maximum failed-or-succeeded login attempts per normalized account per rolling minute
    /// before further attempts are rejected with <see cref="CamusDBErrorCodes.TooManyAuthAttempts"/>.</summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int LoginMaxAttemptsPerMinute { get; init; } = 20;

    /// <summary>
    /// Maximum login attempts from one source address per rolling minute, counted across every account
    /// that source names.
    ///
    /// <para>This is the ceiling that actually bounds a flood, and it exists because the per-account
    /// ceiling above cannot. An account name is attacker-chosen, so a caller that varies it never
    /// reaches the per-account limit and never stops. A source address is not chosen by the request, so
    /// one flooder occupies one counter here however many accounts it names.</para>
    ///
    /// <para>Deliberately far above <see cref="LoginMaxAttemptsPerMinute"/>: several legitimate users
    /// can share one address behind a proxy or a NAT gateway, and this ceiling must not refuse them.
    /// It is a flood stop, not a brute-force stop — the per-account ceiling is the brute-force stop.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int LoginMaxAttemptsPerSourcePerMinute { get; init; } = 200;

    /// <summary>Upper bound on the per-node authenticated-principal cache size, so random/invalid token
    /// ids cannot grow it without bound.</summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int AuthenticationCacheMaxEntries { get; init; } = 10_000;

    /// <summary>
    /// Upper bound on the login rate-limiter's tracked keys, applied to the per-source counters and to
    /// the finer per-(account, source) counters separately. Beyond it the limiter purges expired
    /// windows, so a flood of unique account or source values cannot grow memory without bound.
    ///
    /// <para>The two maps behave differently when a purge cannot free space, and the difference is the
    /// point. The per-source map fails login closed, because filling it needs that many distinct
    /// source addresses and that is itself an attack. The per-(account, source) map instead stops
    /// recording new keys and lets the request through to the per-source ceiling, because its keys
    /// carry an attacker-chosen account name and failing closed there would let one caller refuse
    /// logins for everyone.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int LoginRateLimitMaxEntries { get; init; } = 100_000;

    /// <summary>
    /// How often the background sweep deletes session records whose absolute expiry has passed.
    ///
    /// <para>Sessions have no storage TTL, and the token lifetime is short with re-login as the only
    /// refresh, so without this sweep every login that is not followed by a logout leaves a key in the
    /// auth bucket forever. The growth is not just storage: the drop-user path scans that bucket, so
    /// dead sessions make an unrelated statement slower over time.</para>
    ///
    /// <para>Set to <c>&lt;= 0</c> to switch the sweep off. The interval is read once when the sweep
    /// starts, which is why this is restart-class.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int SessionReaperIntervalMs { get; init; } = 300_000;

    /// <summary>
    /// How long a session record is kept after its absolute expiry before the sweep deletes it.
    ///
    /// <para>An expired record authenticates nobody, but it is evidence. A long-lived stream is allowed
    /// to outlive its token, provided the token merely ran out; a logout or a revocation must still end
    /// it. Both leave the same trace at the token level — the token stops resolving — so at the moment
    /// of expiry the stream looks the record up: present and unrevoked means an ordinary expiry,
    /// anything else means the session was ended early. This window is how long that lookup has to
    /// happen, so it must comfortably exceed clock skew between nodes plus how late a busy node may run
    /// the lookup. A stream that misses the window is ended, which is safe but disruptive.</para>
    ///
    /// <para>Cluster-scoped because any node may sweep, and the shortest setting in the fleet is the
    /// one that takes effect. Read per sweep, but the sweep's owner is built once.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int ExpiredSessionRetentionMs { get; init; } = 300_000;

    /// <summary>
    /// Whether this node attaches advisory routing metadata to SQL responses for clients that
    /// negotiated it (<c>routingAcceptVersion = 1</c> on the request). The metadata is a pure
    /// response-side hint — it never changes execution, isolation, locking, or commit handling —
    /// so leaving it on is safe; turning it off is the immediate kill switch for the feature.
    ///
    /// <para>Restart-class because the resolver latches it at construction: emission is advisory
    /// local behavior, and a node answering with or without hints needs no fleet agreement.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool SqlRoutingAdviceEnabled { get; init; } = true;

    /// <summary>
    /// Maximum age, in milliseconds, this node advertises for its routing advice. Clients measure
    /// it with a monotonic clock from receipt and may clamp it further. Short on purpose: the
    /// advice is a placement belief that a leader transfer silently invalidates, and expiry is the
    /// mechanism that heals a stale belief without any invalidation protocol.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int SqlRoutingAdviceTtlMs { get; init; } = 5_000;


    /// <summary>
    /// When authentication is enabled, refuse credential-bearing requests that arrive over a plaintext
    /// (non-TLS) connection, since a bearer token or password on the wire is trivially stolen. A
    /// loopback peer is exempted so single-host development works without certificates. Default
    /// <c>true</c> (secure by default); set false only for a trusted network where TLS is terminated
    /// elsewhere.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool RequireTlsWhenAuthEnabled { get; init; } = true;

    /// <summary>
    /// Shared secret authenticating node-to-node cluster forwarding routes (<c>/internal/*</c>) when
    /// authentication is enabled, so a public user cannot drive them. Sourced from an external secret /
    /// environment, common to every node. When authentication is enabled and this is empty, the
    /// internal routes are refused (fail-closed) — they must be configured before a cluster runs with
    /// auth on.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public string NodeSecret { get; init; } = "";

    /// <summary>
    /// Number of row ids buffered from a non-covering secondary-index scan before issuing one
    /// <c>GetRowsBatch</c> call. Batching collapses N sequential Kahuna actor round-trips into
    /// one per page, keeping primary-row fetches snapshot-consistent with the scan via the
    /// transaction's <c>ReadTimestamp</c>.
    ///
    /// <para>Increasing this value reduces the number of batch calls (fewer round-trips) at the
    /// cost of buffering more ids and deferring the first decoded row further from the first
    /// index entry seen. Decreasing it reduces latency for the first result but increases the
    /// per-batch call overhead. A value of 1 degrades to per-entry fetching (no batching).</para>
    ///
    /// Default: <c>64</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int IndexScanFetchBatchSize { get; init; } = 64;

    /// <summary>
    /// The largest number of row-id ranges one full table scan reads at the same time, in a single-table
    /// query or a join leaf. A reader fetches, decodes and filters one range on the thread pool, and the
    /// ranges are consumed in row-id order, so the rows and their order never depend on this value.
    ///
    /// <para><c>1</c> reads the table with one reader. A higher value makes a scan shorter and uses more
    /// cores while it runs. All scans of a node share one reader slot for every two cores, so concurrent
    /// scans get fewer readers each. A scan the store cannot divide has one reader whatever the
    /// value is; <see cref="Storage.Kv.KvTableStore.TrySplitRowScanAsync"/> lists those cases. Read per
    /// statement from the live options snapshot, so a runtime change applies to the next query.</para>
    ///
    /// Default: <c>4</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int MaxQueryParallelism { get; init; } = 4;

    /// <summary>
    /// Largest hash-join build side (in rows) that may be broadcast to remote probe-span
    /// fragments when distributed query execution is enabled. The decision is made at
    /// execution time, after the build hash table exists, so it gates on the build's
    /// <b>actual</b> row count — never on a cardinality estimate. <c>0</c> disables broadcast
    /// joins entirely.
    ///
    /// <para>Node-scoped on purpose: broadcasting is a coordinator-local strategy choice
    /// (results are identical either way), so per-node divergence changes performance, not
    /// semantics. Read per statement from the database's live options snapshot, so a runtime
    /// change applies to the next query.</para>
    ///
    /// Default: <c>10000</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int BroadcastJoinMaxBuildRows { get; init; } = 10_000;

    /// <summary>
    /// Enables per-lock-acquisition debug log lines (<c>LogLevel.Debug</c>). When <c>false</c>
    /// (default), no lock-trace messages are emitted regardless of the host logging configuration.
    /// Enable only for targeted diagnostics — a busy workload emits one line per lock acquired.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool LockTracingEnabled { get; init; } = false;

    /// <summary>
    /// Enables per-step query-execution trace log lines (<c>LogLevel.Information</c>). When
    /// <c>false</c> (default), no step-trace messages are emitted. Enable only for targeted
    /// diagnostics — each query emits one line per plan step executed.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public bool QueryTracingEnabled { get; init; } = false;

    /// <summary>
    /// Maximum time, in milliseconds, allowed for a single POSIX-style regex match evaluation
    /// (<c>~</c>, <c>~*</c>, <c>!~</c>, <c>!~*</c>). A match that exceeds this limit throws
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> (in WHERE/HAVING) or
    /// <see cref="CamusDBErrorCodes.CheckConstraintViolation"/> (inside a CHECK constraint) to
    /// guard against ReDoS on pathological patterns.
    /// Set via <c>regex_match_timeout_ms</c> in <c>config.yml</c>. Default: <c>250</c> ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int RegexMatchTimeoutMs { get; init; } = 250;

    /// <summary>
    /// Maximum number of compiled <c>Regex</c> instances the engine caches, keyed by
    /// <c>(pattern, ignoreCase)</c>. When the cache is full, new patterns are still compiled
    /// and evaluated but the result is not stored. This bounds memory growth from many distinct
    /// one-off patterns while never failing a query because the cache is full.
    /// Set via <c>regex_cache_max_entries</c> in <c>config.yml</c>. Default: <c>1024</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int RegexCacheMaxEntries { get; init; } = 1024;

    /// <summary>
    /// How the embedded storage node sizes the cache budgets left unset: <see cref="MemoryProfile.Prod"/>
    /// scales them to the machine, <see cref="MemoryProfile.Dev"/> pins them to small fixed values so a
    /// node can share a developer machine. Set via <c>memory_profile</c> in <c>config.yml</c> or
    /// <c>--memory-profile</c>. Default: <see cref="MemoryProfile.Prod"/>.
    ///
    /// <para>Restart-class because it is consumed once, by <c>EmbeddedKahunaOptionsBuilder</c>, to build
    /// the node's options before it starts; the caches it sizes are allocated at that point and are
    /// never re-read. Node-scoped because how much memory one node may use is a property of the box it
    /// runs on — a fleet of differently-sized machines is expected to disagree about it.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public MemoryProfile MemoryProfile { get; init; } = MemoryProfile.Prod;

    /// <summary>
    /// Absolute paths of the C# extension assemblies this node loads at startup in SAFE mode. A SAFE
    /// assembly passes a static metadata check first (an allow-list of referenced assemblies and a
    /// ban on file, network, process, reflection-invoke and P/Invoke APIs), and its load context
    /// refuses any other assembly at run time. The check is a guardrail for operator-reviewed code,
    /// not a sandbox: an extension runs in the server process with the server's rights.
    ///
    /// <para>Restart-class: the <c>CommandExecutor</c> constructor loads the assemblies and compiles
    /// their functions once, and nothing reloads them. Node-scoped because each node deploys its own
    /// files; every node of a cluster must still deploy the same files, which the trigger binding
    /// checks by SHA-256. A relative path, a missing file and a path that is also in
    /// <see cref="UnsafeExtensionAssemblies"/> each fail the engine's construction.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public IReadOnlyList<string> ExtensionAssemblies { get; init; } = [];

    /// <summary>
    /// Absolute paths of C# extension assemblies this node loads at startup <b>without</b> the SAFE
    /// check: no metadata scan and no load-time allow-list. Use it only for reviewed code that needs
    /// an API the SAFE rules refuse. Each unsafe load logs a warning, and <c>SHOW EXTENSIONS</c>
    /// reports its trust as <c>unsafe</c>. Restart-class and node-scoped for the reasons given on
    /// <see cref="ExtensionAssemblies"/>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public IReadOnlyList<string> UnsafeExtensionAssemblies { get; init; } = [];

    /// <summary>
    /// When true, <c>CREATE FUNCTION ... LANGUAGE csharp</c> is accepted: a user with the
    /// <c>CREATE</c> privilege on a database can define a SQL function whose body is C# source, which
    /// the server compiles in memory. Off by default. With it off the statement is refused with
    /// <c>CADB0841</c>; functions that exist still run, so a restart with the setting off does not
    /// break a view or a CHECK constraint that calls one.
    ///
    /// <para>Restart-class: the engine builds its compiler, and warms it, once in the constructor.
    /// Cluster scope: a function created on one node must be accepted by all of them.</para>
    ///
    /// <para>Set via <c>inline_functions_enabled</c> in <c>config.yml</c>. Default: <c>false</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool InlineFunctionsEnabled { get; init; }

    /// <summary>
    /// When true, <c>CREATE TRIGGER ... LANGUAGE csharp AS $$ body $$</c> is accepted: a user with the
    /// <c>ALTER</c> privilege on a table can define a row trigger whose body is C# source. Off by
    /// default, and separate from <see cref="InlineFunctionsEnabled"/>: a trigger body runs SQL and has
    /// side effects, where a function body is pure, so an operator can allow one and not the other.
    /// With it off the statement is refused with <c>CADB0841</c>; triggers that exist still fire.
    ///
    /// <para>Restart-class and cluster scope, for the reasons given on <see cref="InlineFunctionsEnabled"/>.
    /// The compiler is the one of inline functions, built when either setting is on.</para>
    ///
    /// <para>Set via <c>inline_triggers_enabled</c> in <c>config.yml</c>. Default: <c>false</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool InlineTriggersEnabled { get; init; }

    /// <summary>
    /// When true, <c>CREATE PROCEDURE ... LANGUAGE csharp AS $$ body $$</c> is accepted: a user with the
    /// <c>CREATE</c> privilege on a database can define a procedure whose body is C# source, and run it with
    /// <c>CALL</c>. Off by default, and separate from <see cref="InlineFunctionsEnabled"/> and
    /// <see cref="InlineTriggersEnabled"/>, so an operator allows each kind of body on its own. With it off
    /// the statement is refused with <c>CADB0841</c>; procedures that exist still run.
    ///
    /// <para>Restart-class and cluster scope, for the reasons given on <see cref="InlineFunctionsEnabled"/>.
    /// The limits of one call are those of an inline function: <see cref="InlineFunctionCallTimeoutMs"/>,
    /// <see cref="InlineFunctionAllocationLimitBytes"/> and <see cref="InlineFunctionArrayLimit"/>. The time
    /// that the body waits for its own SQL does not count.</para>
    ///
    /// <para>Set via <c>inline_procedures_enabled</c> in <c>config.yml</c>. Default: <c>false</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public bool InlineProceduresEnabled { get; init; }

    /// <summary>
    /// The longest one call of an inline function may run, in milliseconds. The body checks it at the
    /// start of every loop body, lambda and local function, so a call ends at most one framework call
    /// after the limit, with <c>CADB0840</c>. Zero or less disables the limit.
    ///
    /// <para>Restart-class: each compiled function's adapter keeps the value it was built with.
    /// Cluster scope: a statement must fail or pass the same on every node.</para>
    ///
    /// <para>Set via <c>inline_function_call_timeout_ms</c> in <c>config.yml</c>. Default: <c>1000</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int InlineFunctionCallTimeoutMs { get; init; } = 1000;

    /// <summary>
    /// The managed memory one call of an inline function may allocate, in bytes, counted on the
    /// calling thread from the start of the call. The count includes memory the call already gave
    /// back, so it bounds work as well as size. A single framework call can go over it before the
    /// next check; the heap hard limit of the process is the backstop for that. Zero or less disables
    /// the limit. Restart-class and cluster scope for the reasons given on
    /// <see cref="InlineFunctionCallTimeoutMs"/>.
    ///
    /// <para>Set via <c>inline_function_allocation_limit_bytes</c> in <c>config.yml</c>. Default:
    /// <c>16777216</c> (16 MiB).</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public long InlineFunctionAllocationLimitBytes { get; init; } = 16L * 1024 * 1024;

    /// <summary>
    /// The largest array, in elements, that the body of an inline function may create with
    /// <c>new T[n]</c>. Zero or less disables the limit. Restart-class and cluster scope for the
    /// reasons given on <see cref="InlineFunctionCallTimeoutMs"/>.
    ///
    /// <para>Set via <c>inline_function_array_limit</c> in <c>config.yml</c>. Default:
    /// <c>1048576</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int InlineFunctionArrayLimit { get; init; } = 1_048_576;

    /// <summary>
    /// The largest body of an inline function, in UTF-8 bytes. A longer body is refused before the
    /// compiler reads it. Restart-class; cluster scope, because a body one node accepts must compile on
    /// the others.
    ///
    /// <para>Set via <c>inline_function_source_limit_bytes</c> in <c>config.yml</c>. Default:
    /// <c>65536</c> (64 KiB).</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int InlineFunctionSourceLimitBytes { get; init; } = 64 * 1024;

    /// <summary>
    /// The longest one compile of an inline function may take, in milliseconds, the wait for a compile
    /// slot included. A compile that takes longer fails the statement with <c>CADB0838</c>, never the
    /// node. Restart-class; node scope, because it protects this node's cores.
    ///
    /// <para>Set via <c>inline_function_compile_timeout_ms</c> in <c>config.yml</c>. Default:
    /// <c>10000</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int InlineFunctionCompileTimeoutMs { get; init; } = 10_000;

    /// <summary>
    /// How many inline functions this node compiles at the same time. Each compile uses one core, so
    /// this is the number of cores that <c>CREATE FUNCTION</c> statements, and first calls after a
    /// restart, can take together. Restart-class; node scope, because nodes can differ in size.
    ///
    /// <para>Set via <c>inline_function_compile_concurrency</c> in <c>config.yml</c>. Default:
    /// <c>2</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int InlineFunctionCompileConcurrency { get; init; } = 2;

    /// <summary>
    /// The most inline functions one database may hold. Each function is compiled code in the memory
    /// of every node that calls it. Zero or less disables the limit. Restart-class; cluster scope,
    /// because the node that runs <c>CREATE FUNCTION</c> decides for all.
    ///
    /// <para>Set via <c>max_inline_functions_per_database</c> in <c>config.yml</c>. Default:
    /// <c>256</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Cluster)]
    public int MaxInlineFunctionsPerDatabase { get; init; } = 256;

    /// <summary>
    /// The most statements that compile inline C# one user may run per minute on a node:
    /// <c>CREATE [OR REPLACE] FUNCTION ... LANGUAGE csharp</c> and <c>CREATE TRIGGER ... LANGUAGE csharp</c>.
    /// Each one compiles the body on the node that runs it, and every node compiles a changed function
    /// or trigger again at its next call. The compile limits bound one compile; this one bounds how
    /// often one user can start them. A statement past the limit fails with <c>CADB0848</c> before it
    /// compiles. Superusers, and every client when authentication is off, are not limited. Zero or less
    /// disables the limit.
    ///
    /// <para>A count that drains by this value each minute: a user can run this many such statements at
    /// once, and then one every <c>60 / value</c> seconds. The count is kept on each node (see
    /// <see cref="Extensions.Inline.InlineDefinitionRateLimiter"/>).</para>
    ///
    /// <para>Runtime-class: the DDL services read it from the database's current options for each
    /// statement. Cluster scope: the node that runs the statement decides, and that is the schema
    /// leader of the database, so every node must give the same answer.</para>
    ///
    /// <para>Set via <c>max_inline_definitions_per_user_per_minute</c> in <c>config.yml</c>. Default:
    /// <c>60</c>.</para>
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Cluster)]
    public int MaxInlineDefinitionsPerUserPerMinute { get; init; } = 60;


    /// <summary>
    /// Resolved Kahuna engine overrides from <c>config.yml</c>. Applied when constructing embedded
    /// nodes in cluster and standalone modes.
    /// </summary>
    public Config.Models.KahunaOptionsConfig Kahuna { get; init; } = new();

    /// <summary>
    /// Which configuration layer supplied each setting, keyed by the underscored YAML name (nested
    /// section keys use their dotted form, e.g. <c>kahuna.wal_sync_writes</c>). Populated by
    /// <see cref="Config.ConfigResolver.Resolve"/> and extended by the host for the environment-only
    /// settings it applies afterwards.
    ///
    /// <para>Purely diagnostic — nothing in the engine reads it to decide behavior; it exists so
    /// <c>SHOW VARIABLES</c> can report not just a value but the layer it came from. Absent keys were
    /// never overridden and are <see cref="Config.ConfigValueSource.Default"/>, which is why the
    /// default is an empty map rather than a fully-populated one: an options record built directly by
    /// a test has no provenance to report, and reporting "default" for all of it is correct.</para>
    /// </summary>
    public IReadOnlyDictionary<string, Config.ConfigValueSource> ValueSources { get; init; }
        = new Dictionary<string, Config.ConfigValueSource>(StringComparer.OrdinalIgnoreCase);

    // ──────────────────────────────────────────────────────────────────────────
    // Point-read row-id cache
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Lets a point lookup by primary key remember which row id the key resolved to, so the next
    /// lookup of the same key reads the row directly instead of reading the primary-key index entry
    /// first: one KV read per point SELECT or UPDATE locate instead of two. A row id is allocated once
    /// and never reused and a primary key cannot change, so a remembered mapping can only be stale by
    /// pointing at a deleted row, which the row read reports; the lookup then falls back to the index
    /// read and forgets the entry. Root databases only. Default <c>true</c>: measured at +4-8% ops/s on
    /// the cluster bank workload and qualified by the two-hour fault soak with kills, pauses and slow
    /// disks. Set <c>point_read_row_id_cache_enabled: false</c> in <c>config.yml</c> to turn it off.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool PointReadRowIdCacheEnabled { get; init; } = true;

    /// <summary>
    /// Maximum remembered key → row-id mappings per table on this node. The cache is cleared when the
    /// bound is reached and repopulates from the next lookups. Default: 1 000 000.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public int PointReadRowIdCacheMaxEntries { get; init; } = 1_000_000;

    // ──────────────────────────────────────────────────────────────────────────
    // Query result cache
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Enables the per-node in-memory query result cache (default <c>true</c>). The cache is
    /// opt-in per query — only a <c>SELECT</c> carrying a <c>{cache=…}</c> hint is ever cached —
    /// so with the feature on, hints work without extra configuration. When set to <c>false</c>,
    /// every <c>{cache=…}</c> hint is a bypass and no cache is constructed, so no per-write gate
    /// bookkeeping or cache memory is incurred. Set via <c>query_result_cache_enabled</c> in
    /// <c>config.yml</c>.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool QueryResultCacheEnabled { get; init; } = true;

    /// <summary>
    /// Default TTL in milliseconds for cache entries that do not carry a per-hint TTL override.
    /// Entries that survive this interval without an invalidating write are expired by the
    /// background sweep. In a cluster the interval begins at the snapshot of the statement, so the rows of a hit
    /// are never older than the TTL. For a strict entry, and on a single node, it begins when the entry is stored.
    /// Default: 5 000 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheDefaultTtlMs { get; init; } = 5_000;

    /// <summary>Maximum number of entries the cache may hold (LRU eviction when exceeded). Default: 1 024.</summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheMaxEntries { get; init; } = 1_024;

    /// <summary>
    /// Maximum total bytes across all cached entries, as an estimate of their rows and their dependencies.
    /// Default: 64 MiB.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long QueryResultCacheMaxBytes { get; init; } = 64 * 1024 * 1024;

    /// <summary>Maximum bytes for a single cache entry. Results larger than this are bypassed. Default: 1 MiB.</summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public long QueryResultCacheMaxEntryBytes { get; init; } = 1 * 1024 * 1024;

    /// <summary>Maximum rows in a single cache entry. Results larger than this are bypassed. Default: 10 000.</summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheMaxEntryRows { get; init; } = 10_000;

    /// <summary>
    /// Maximum number of dependencies (range + point + schema facts combined) per entry.
    /// When exceeded, the implementation must either promote to a coarser range or bypass
    /// — never store an entry with an incomplete dependency set. Default: 4 096.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheMaxDeps { get; init; } = 4_096;

    /// <summary>
    /// Maximum number of row keys per entry. A table that reaches it is covered by its whole row range in the
    /// place of its row keys, and a strict entry is not stored. Default: 2 048.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheMaxPointDeps { get; init; } = 2_048;

    /// <summary>Maximum range dependencies per entry before promotion or bypass. Default: 256.</summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheMaxRanges { get; init; } = 256;

    /// <summary>
    /// How long, in milliseconds, a cached query waits for the run of another caller with the same query. After
    /// this time one waiter runs the query too, and the others wait for that run. A caller waits up to 4 times
    /// this value in total, and then runs the query on its own. Default: 250 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheSingleFlightWaitMs { get; init; } = 250;

    /// <summary>
    /// Maximum number of keys that the check of one strict entry reads. The check reads the rows of the result
    /// and the keys that the query read of each index, and every row of a table that the query scanned. A read of an
    /// index that finds nothing counts as one key. A query above the limit runs with no cache. Default: 10 000.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheStrictValidationMaxKeys { get; init; } = 10_000;

    /// <summary>
    /// How often, in milliseconds, the background sweep removes expired entries. Default: 10 000 ms.
    /// The same sweep closes the watches that no entry needs
    /// (<see cref="QueryResultCacheWatchIdleCloseMs"/>).
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheSweepIntervalMs { get; init; } = 10_000;

    /// <summary>
    /// In cluster mode, evict a cached result when another node commits a write to a table it read. The node
    /// then keeps one Kahuna watch for each table that a cached query reads. With <c>false</c>, or in
    /// standalone mode, there are no watches, and a write of another node shows after the TTL of the entry.
    /// Read once, when the engine starts. Default: true.
    /// </summary>
    [ConfigSetting(ConfigMutability.Restart, ConfigScope.Node)]
    public bool QueryResultCacheClusterEvictionEnabled { get; init; } = true;

    /// <summary>
    /// How long, in milliseconds, a watch stays open with no cached result that needs it. The background sweep
    /// closes it, so the watch lives up to one <see cref="QueryResultCacheSweepIntervalMs"/> longer. The next
    /// cached query on the table opens it again. Default: 60 000 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheWatchIdleCloseMs { get; init; } = 60_000;

    /// <summary>
    /// How long, in milliseconds, the first cached query on a table waits for its watch. The registration is
    /// local and takes no time in the normal case. It waits while the ranges of the table change. After this
    /// time the query runs, and its result is stored with no watch. Default: 1 000 ms.
    /// </summary>
    [ConfigSetting(ConfigMutability.Runtime, ConfigScope.Node)]
    public int QueryResultCacheWatchOpenTimeoutMs { get; init; } = 1_000;
}
