
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core;
using CamusDB.Core.Config;
using CamusDB.Core.Transactions;
using Kahuna.Shared.KeyValue;
using YamlDotNet.Serialization;

namespace CamusDB.Core.Config.Models;

public class ConfigDefinition
{
    /// <summary>
    /// Root keys the operator actually supplied, as underscored YAML names — populated by
    /// <see cref="ConfigReader"/> from the parsed document and extended by
    /// <see cref="ConfigResolver.ApplyCliOverrides"/> for every flag that took effect.
    /// <para>
    /// This exists because several settings need a default that depends on the rest of the
    /// configuration (see <see cref="ConfigResolver.ApplyEffectiveDefaults"/>), and a property
    /// initializer cannot tell "the operator chose this value" from "nobody said anything". Reading
    /// the value alone would silently override an explicit choice that happens to equal the default.
    /// </para>
    /// </summary>
    [YamlIgnore]
    public HashSet<string> ProvidedKeys { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Which layer supplied each key, as underscored YAML names (nested sections use their dotted
    /// form, e.g. <c>kahuna.wal_sync_writes</c>). Keys absent from the map were never overridden and
    /// are <see cref="ConfigValueSource.Default"/>.
    /// <para>
    /// This is finer-grained than <see cref="ProvidedKeys"/> and answers a different question.
    /// <see cref="ProvidedKeys"/> asks "did the operator say anything about this key?" so a
    /// context-dependent default can avoid overriding an explicit choice; it records only the handful
    /// of keys those defaults consult, and it cannot tell a file value from a flag. This map records
    /// every override and which layer won, purely so the value can be reported back.
    /// </para>
    /// <para>
    /// Writers record themselves as they apply their layer — <see cref="ConfigReader"/> for the
    /// document, <see cref="ConfigResolver.ApplyCliOverrides"/> for flags, <see cref="ConfigResolver.Resolve"/>
    /// and the host for environment variables — so a later layer overwriting a value also overwrites
    /// its provenance, and the recorded source stays the one that actually took effect.
    /// </para>
    /// </summary>
    [YamlIgnore]
    public Dictionary<string, ConfigValueSource> KeySources { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>
    /// Records that <paramref name="source"/> supplied <paramref name="key"/>, replacing any layer
    /// recorded earlier. Call from the code that applies the value, not from a later pass, so the two
    /// cannot disagree.
    /// </summary>
    public void RecordSource(string key, ConfigValueSource source) => KeySources[key] = source;

    public string DataDir { get; set; } = "";

    public string Mode { get; set; } = "standalone";

    /// <summary>
    /// How the embedded node sizes the cache budgets left unset: <c>prod</c> (the default) scales them
    /// to the machine's memory, <c>dev</c> pins them to small fixed values. Parsed by
    /// <see cref="ParseMemoryProfile"/>; maps to <c>CamusDBOptions.MemoryProfile</c>.
    /// </summary>
    public string MemoryProfile { get; set; } = "prod";

    public string NodeName { get; set; } = "";

    public string RaftHost { get; set; } = "localhost";

    public int RaftPort { get; set; } = 7070;

    /// <summary>
    /// Raft partition count. The initializer value is not the effective default:
    /// <see cref="ConfigResolver.ApplyEffectiveDefaults"/> replaces an unset value with 1 in standalone
    /// mode and 3 in cluster mode, because one partition keeps every standalone transaction on the
    /// one-phase commit path. Must be &gt;= 1. Maps to <c>EmbeddedKahunaOptions.InitialPartitions</c>.
    /// </summary>
    public int InitialPartitions { get; set; } = 3;

    public List<string> Peers { get; set; } = [];

    /// <summary>
    /// Per-peer HTTP base addresses, parallel to <see cref="Peers"/>.
    /// Entry i is the HTTP URL for the node whose Raft endpoint is Peers[i].
    /// When populated and Peers.Count == HttpPeers.Count, the endpoint map uses
    /// these explicit addresses instead of the uniform-port fallback.
    /// Format: "host:httpPort" (e.g. "192.168.1.10:5095").
    /// </summary>
    public List<string> HttpPeers { get; set; } = [];

    /// <summary>Absolute paths of SAFE extension assemblies. Maps to
    /// <c>CamusDBOptions.ExtensionAssemblies</c>.</summary>
    public List<string> ExtensionAssemblies { get; set; } = [];

    /// <summary>Absolute paths of extension assemblies loaded without the SAFE check. Maps to
    /// <c>CamusDBOptions.UnsafeExtensionAssemblies</c>.</summary>
    public List<string> UnsafeExtensionAssemblies { get; set; } = [];

    /// <summary>Accept <c>CREATE FUNCTION ... LANGUAGE csharp</c>. Maps to
    /// <c>CamusDBOptions.InlineFunctionsEnabled</c>. Default false.</summary>
    public bool InlineFunctionsEnabled { get; set; }

    /// <summary>Accept <c>CREATE TRIGGER ... LANGUAGE csharp</c>. Maps to
    /// <c>CamusDBOptions.InlineTriggersEnabled</c>. Default false.</summary>
    public bool InlineTriggersEnabled { get; set; }

    /// <summary>Accept <c>CREATE PROCEDURE ... LANGUAGE csharp</c>. Maps to
    /// <c>CamusDBOptions.InlineProceduresEnabled</c>. Default false.</summary>
    public bool InlineProceduresEnabled { get; set; }

    /// <summary>Longest call of an inline function, in milliseconds. &lt;= 0 disables. Maps to
    /// <c>CamusDBOptions.InlineFunctionCallTimeoutMs</c>. Default 1000.</summary>
    public int InlineFunctionCallTimeoutMs { get; set; } = 1000;

    /// <summary>Managed bytes one call of an inline function may allocate. &lt;= 0 disables. Maps to
    /// <c>CamusDBOptions.InlineFunctionAllocationLimitBytes</c>. Default 16 MiB.</summary>
    public long InlineFunctionAllocationLimitBytes { get; set; } = 16L * 1024 * 1024;

    /// <summary>Largest array, in elements, an inline function may create. &lt;= 0 disables. Maps to
    /// <c>CamusDBOptions.InlineFunctionArrayLimit</c>. Default 1 048 576.</summary>
    public int InlineFunctionArrayLimit { get; set; } = 1_048_576;

    /// <summary>Largest body of an inline function, in UTF-8 bytes. Must be &gt; 0. Maps to
    /// <c>CamusDBOptions.InlineFunctionSourceLimitBytes</c>. Default 64 KiB.</summary>
    public int InlineFunctionSourceLimitBytes { get; set; } = 64 * 1024;

    /// <summary>Longest compile of an inline function, in milliseconds. Must be &gt; 0. Maps to
    /// <c>CamusDBOptions.InlineFunctionCompileTimeoutMs</c>. Default 10 000.</summary>
    public int InlineFunctionCompileTimeoutMs { get; set; } = 10_000;

    /// <summary>Inline functions compiled at the same time on this node. Must be &gt; 0. Maps to
    /// <c>CamusDBOptions.InlineFunctionCompileConcurrency</c>. Default 2.</summary>
    public int InlineFunctionCompileConcurrency { get; set; } = 2;

    /// <summary>Most inline functions per database. &lt;= 0 disables. Maps to
    /// <c>CamusDBOptions.MaxInlineFunctionsPerDatabase</c>. Default 256.</summary>
    public int MaxInlineFunctionsPerDatabase { get; set; } = 256;

    /// <summary>Most statements that compile inline C# one user who is not a superuser may run per
    /// minute on a node. &lt;= 0 disables. Maps to
    /// <c>CamusDBOptions.MaxInlineDefinitionsPerUserPerMinute</c>. Default 60.</summary>
    public int MaxInlineDefinitionsPerUserPerMinute { get; set; } = 60;

    /// <summary>
    /// Join a <b>running</b> cluster as a new member instead of bootstrapping one, using
    /// <see cref="Peers"/> as the seed list. The node enters the committed roster as a learner and
    /// is promoted to voter once caught up. Explicit, never inferred: a fresh node must not decide
    /// on its own whether it is forming a cluster or joining one — booting a would-be joiner
    /// without this flag forms a separate cluster (split brain), and booting a founding node with
    /// it fails to find a cluster to join. Requires cluster mode and at least one peer. Maps to
    /// <c>EmbeddedKahunaOptions.JoinExistingSeeds</c>.
    /// </summary>
    public bool JoinExisting { get; set; }

    /// <summary>
    /// Id (GUID) of the leaf backup a joining node seeds itself from before it joins, or null for an
    /// ordinary join. The node replays the chain ending at this backup into its store and writes a
    /// committed checkpoint into its Raft WAL at each partition's restored index. It then presents to
    /// the leader at that index and receives only the entries after it, instead of presenting at
    /// index 0 and receiving a full snapshot that overwrites the restored store.
    ///
    /// <para>The data directory must already hold the restored image of the same chain (the output of
    /// <c>POST /v1/restore</c>, copied in), because the replay starts from the full backup's state
    /// and does not install it. The WAL must be empty, so a node that already ran, or a bootstrap
    /// that failed half way, is refused instead of re-seeded over its own log. Requires
    /// <see cref="JoinExisting"/> and <c>kahuna.backup_dir</c> (the catalog the chain is read from).
    /// A string here so a malformed id is reported by name at config time; read it through
    /// <see cref="PitrBootstrapLeafBackupId"/>. See <c>docs/backups-and-point-in-time-recovery.md</c>.</para>
    /// </summary>
    public string? PitrBootstrapFrom { get; set; }

    /// <summary>
    /// The point in time, in Unix epoch milliseconds, that <see cref="PitrBootstrapFrom"/> seeds the
    /// node to. 0 (the default) seeds to the latest point the chain covers. A non-zero value must
    /// match the <c>targetTimeMs</c> the data directory was restored with: the replay and the WAL
    /// checkpoints follow this value, so a different one leaves the store and the log at two
    /// different points.
    /// </summary>
    public long PitrBootstrapTargetTimeMs { get; set; }

    /// <summary>
    /// <see cref="PitrBootstrapFrom"/> parsed, or null when no bootstrap is configured. Only valid
    /// after <see cref="Validate"/>, which rejects an id that does not parse.
    /// </summary>
    [YamlIgnore]
    public Guid? PitrBootstrapLeafBackupId =>
        string.IsNullOrWhiteSpace(PitrBootstrapFrom) ? null : Guid.Parse(PitrBootstrapFrom);

    /// <summary>
    /// How long a DDL proposer waits for every live node to ack the previous schema
    /// version before giving up (the two-version gate). Milliseconds; must be &gt; 0.
    /// Maps to <c>EmbeddedKahuna.SchemaAckWaitTimeout</c>.
    /// </summary>
    public int SchemaAckWaitTimeoutMs { get; set; } = 30_000;

    /// <summary>
    /// How long since the schema leader last heard from a live member (via Raft activity)
    /// before the gate presumes it down and stops blocking on it. Milliseconds, or <c>-1</c>
    /// for an infinite lease (strict — wait on every configured member, no DDL liveness under a
    /// node failure). Must be &gt; 0 or exactly -1. Default 30 s, so a node death does not freeze
    /// subsequent DDL while a healthy-but-idle follower is never false-evicted.
    /// Maps to <c>EmbeddedKahuna.SchemaAckLiveNodeLease</c>.
    /// </summary>
    public int SchemaAckLiveNodeLeaseMs { get; set; } = 30_000;

    /// <summary>
    /// Minimum interval between background flushes of advisory table statistics to
    /// durable storage, in milliseconds, per table. <c>0</c> flushes after every change;
    /// <c>-1</c> disables auto-flush (persist only on explicit flush / close); a positive
    /// value caps flush frequency. Maps to <c>CamusDBOptions.StatsFlushIntervalMs</c>.
    /// </summary>
    public int StatsFlushIntervalMs { get; set; } = 5000;

    /// <summary>
    /// Age, in milliseconds, at which a planner call makes a node read the stored statistics of a table
    /// again in the background, to learn what other nodes wrote. <c>0</c> disables the refresh.
    /// Maps to <c>CamusDBOptions.StatsRefreshIntervalMs</c>.
    /// </summary>
    public int StatsRefreshIntervalMs { get; set; } = 30_000;

    /// <summary>
    /// The most values per column that a manual <c>ANALYZE</c> holds in memory; past it, the histogram
    /// comes from a uniform sample of this size. The scan always reads the whole table. <c>0</c> =
    /// hold every value. Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.StatsAnalyzeSampleRows</c>.
    /// </summary>
    public int StatsAnalyzeSampleRows { get; set; } = 100_000;

    /// <summary>
    /// Number of equi-depth histogram buckets <c>ANALYZE</c> builds per column. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.StatsHistogramBuckets</c>.
    /// </summary>
    public int StatsHistogramBuckets { get; set; } = 100;

    /// <summary>
    /// The most common values <c>ANALYZE</c> keeps per column next to its histogram, with their row
    /// counts. <c>0</c> = no list. Maps to <c>CamusDBOptions.StatsTopValues</c>.
    /// </summary>
    public int StatsTopValues { get; set; } = 100;

    /// <summary>
    /// The most columns of one table <c>ANALYZE</c> collects statistics for: the indexed leading
    /// columns first, then the others in declaration order. <c>0</c> = indexed leading columns only.
    /// Must be <c>&gt;= 0</c>. Maps to <c>CamusDBOptions.StatsAnalyzeMaxColumns</c>.
    /// </summary>
    public int StatsAnalyzeMaxColumns { get; set; } = 32;

    /// <summary>
    /// The largest dimension table, in rows, whose filtered rows the join planner reads at plan
    /// time to price a probe at the named keys' shares. <c>0</c> = off. Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.StatsPlanTimeLookupMaxRows</c>.
    /// </summary>
    public int StatsPlanTimeLookupMaxRows { get; set; } = 2000;

    // ── Automatic (background) ANALYZE ────────────────────────────────────────────────────────────
    // Keeps optimizer statistics fresh without a user running ANALYZE, while staying low-priority:
    // lock-free snapshot reads, bounded-memory sampling, a throttled scan, and load backoff. On by
    // default. See docs/automatic-analyze.md.

    /// <summary>Master switch for automatic background <c>ANALYZE</c>. Maps to <c>CamusDBOptions.AutoAnalyzeEnabled</c>.</summary>
    public bool AutoAnalyzeEnabled { get; set; } = true;

    /// <summary>
    /// Interval between auto-analyze staleness sweeps, in milliseconds. Only the registry leader
    /// sweeps (once per cluster). <c>&lt;= 0</c> also disables the loop.
    /// Maps to <c>CamusDBOptions.AutoAnalyzeCheckIntervalMs</c>.
    /// </summary>
    public int AutoAnalyzeCheckIntervalMs { get; set; } = 60_000;

    /// <summary>
    /// Proportional staleness trigger: a table is stale once mutations since the last ANALYZE reach
    /// <c>fraction · row_count + min_stale_rows</c>. Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.AutoAnalyzeFractionStaleRows</c>.
    /// </summary>
    public double AutoAnalyzeFractionStaleRows { get; set; } = 0.20;

    /// <summary>
    /// Absolute mutation floor before a table is ever considered stale. Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.AutoAnalyzeMinStaleRows</c>.
    /// </summary>
    public long AutoAnalyzeMinStaleRows { get; set; } = 500;

    /// <summary>
    /// Maximum background analyses running at once on a node. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.AutoAnalyzeMaxConcurrent</c>.
    /// </summary>
    public int AutoAnalyzeMaxConcurrent { get; set; } = 1;

    /// <summary>
    /// Scan-rate cap for a background analyze, in rows/second (the CPU/IO throttle). <c>&lt;= 0</c>
    /// disables throttling. Maps to <c>CamusDBOptions.AutoAnalyzeMaxRowsPerSecond</c>.
    /// </summary>
    public int AutoAnalyzeMaxRowsPerSecond { get; set; } = 50_000;

    /// <summary>
    /// Reservoir sample size per column for background histograms — the memory bound. Must be
    /// <c>&gt;= 1</c>. Maps to <c>CamusDBOptions.AutoAnalyzeHistogramSampleRows</c>.
    /// </summary>
    public int AutoAnalyzeHistogramSampleRows { get; set; } = 10_000;

    /// <summary>
    /// HyperLogLog precision (index bits) for background NDV sketches; register count is
    /// <c>2^precision</c>. Must be in <c>4..16</c>. Maps to <c>CamusDBOptions.AutoAnalyzeHllPrecision</c>.
    /// </summary>
    public int AutoAnalyzeHllPrecision { get; set; } = 11;

    /// <summary>
    /// Foreground requests in progress above which a background analyze slows down in proportion to the
    /// load. It is never skipped or cancelled for load. <c>&lt;= 0</c> disables the slowdown.
    /// Maps to <c>CamusDBOptions.AutoAnalyzeLoadPauseThreshold</c>.
    /// </summary>
    public int AutoAnalyzeLoadPauseThreshold { get; set; } = 32;

    /// <summary>
    /// Rows the background scan processes between successive mid-scan re-checks of ownership and load.
    /// Must be <c>&gt;= 1</c>. Maps to <c>CamusDBOptions.AutoAnalyzeOwnershipCheckRows</c>.
    /// </summary>
    public int AutoAnalyzeOwnershipCheckRows { get; set; } = 1000;

    /// <summary>
    /// Master switch for the row-level TTL sweep. Maps to <c>CamusDBOptions.TtlEnabled</c>.
    /// </summary>
    public bool TtlEnabled { get; set; } = true;

    /// <summary>
    /// Fallback for the per-table <c>ttl_job_cron</c> storage parameter. Must be a supported
    /// <c>@macro</c> form. Maps to <c>CamusDBOptions.TtlDefaultJobCron</c>.
    /// </summary>
    public string TtlDefaultJobCron { get; set; } = "@daily";

    /// <summary>
    /// Fallback for <c>ttl_select_batch_size</c>. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.TtlDefaultSelectBatchSize</c>.
    /// </summary>
    public int TtlDefaultSelectBatchSize { get; set; } = 500;

    /// <summary>
    /// Fallback for <c>ttl_delete_batch_size</c>. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.TtlDefaultDeleteBatchSize</c>.
    /// </summary>
    public int TtlDefaultDeleteBatchSize { get; set; } = 100;

    /// <summary>
    /// Fallback for <c>ttl_select_rate_limit</c>, rows/second; <c>0</c> is unlimited. Must be
    /// <c>&gt;= 0</c>. Maps to <c>CamusDBOptions.TtlDefaultSelectRateLimit</c>.
    /// </summary>
    public int TtlDefaultSelectRateLimit { get; set; } = 0;

    /// <summary>
    /// Fallback for <c>ttl_delete_rate_limit</c>, rows/second; <c>0</c> is unlimited. Must be
    /// <c>&gt;= 0</c>. Maps to <c>CamusDBOptions.TtlDefaultDeleteRateLimit</c>.
    /// </summary>
    public int TtlDefaultDeleteRateLimit { get; set; } = 100;

    /// <summary>
    /// Spans a TTL run divides a table's keyspace into. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.TtlSpansPerTable</c>.
    /// </summary>
    public int TtlSpansPerTable { get; set; } = 64;

    /// <summary>
    /// Spans one node processes at once. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.TtlMaxConcurrentSpansPerNode</c>.
    /// </summary>
    public int TtlMaxConcurrentSpansPerNode { get; set; } = 1;

    /// <summary>
    /// Foreground-load threshold above which the sweep pauses. <c>&lt;= 0</c> disables load backoff.
    /// Maps to <c>CamusDBOptions.TtlLoadPauseThreshold</c>.
    /// </summary>
    public int TtlLoadPauseThreshold { get; set; } = 16;

    /// <summary>
    /// Span claim lease in milliseconds. Must be <c>&gt;= 1</c>.
    /// Maps to <c>CamusDBOptions.TtlSpanLeaseMs</c>.
    /// </summary>
    public int TtlSpanLeaseMs { get; set; } = 30_000;

    /// <summary>
    /// Span lease renewal interval in milliseconds. Must be <c>&gt;= 1</c> and strictly less than
    /// <c>ttl_span_lease_ms</c>. Maps to <c>CamusDBOptions.TtlSpanLeaseRenewIntervalMs</c>.
    /// </summary>
    public int TtlSpanLeaseRenewIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// Sliding TTL for the SQL parser AST cache, in seconds.
    /// Each cache hit extends the deadline by this interval.
    /// <c>0</c> disables the cache entirely (every parse re-lexes from scratch).
    /// Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.SqlParserCacheTtlSeconds</c>.
    /// </summary>
    public int SqlParserCacheTtlSeconds { get; set; } = 300;

    /// <summary>
    /// Maximum number of distinct SQL texts the parser AST cache may hold.
    /// When the cap is reached, a new statement replaces one that was not used recently.
    /// <c>0</c> = unbounded (no cap).
    /// Must be <c>&gt;= 0</c>.
    /// Maps to <c>CamusDBOptions.SqlParserCacheMaxEntries</c>.
    /// </summary>
    public int SqlParserCacheMaxEntries { get; set; } = 2048;

    /// <summary>
    /// How often, in seconds, the background sweep task removes expired SQL parser cache
    /// entries. Must be <c>&gt; 0</c>.
    /// Maps to <c>CamusDBOptions.SqlParserCacheSweepSeconds</c>.
    /// </summary>
    public int SqlParserCacheSweepSeconds { get; set; } = 60;

    /// <summary>
    /// Approximate ceiling, in bytes, on what the SQL parser AST cache may retain. The entry cap
    /// bounds the cache by count, which does not bound its memory; a stream of large unique
    /// statements (a logical restore) fills it with ASTs it will never get a hit on.
    /// <c>0</c> disables the byte bound. Maps to <c>CamusDBOptions.SqlParserCacheMaxBytes</c>.
    /// </summary>
    public long SqlParserCacheMaxBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Retention window, in milliseconds, for orphaned (deferred-dropped) databases/tables before the
    /// garbage collector may physically reclaim them. <c>&lt;= 0</c> keeps orphans until an explicit
    /// FORCE drop / manual purge. Maps to <c>CamusDBOptions.OrphanRetentionMs</c> (yml
    /// <c>orphan_retention_ms</c>). Default 7 days.
    /// </summary>
    public long OrphanRetentionMs { get; set; } = 7L * 24 * 60 * 60 * 1000;

    /// <summary>
    /// Observes the embedded Kommander/Kahuna meters in-process so <c>SHOW ENGINE STATS</c> can
    /// report them. Maps to <c>CamusDBOptions.EngineMetricsEnabled</c> (yml
    /// <c>engine_metrics_enabled</c>). Default on.
    /// </summary>
    public bool EngineMetricsEnabled { get; set; } = true;

    /// <summary>
    /// Records statements slower than <see cref="SlowQueryLogThresholdMs"/> into a bounded in-memory
    /// ring readable with <c>SHOW SLOW QUERIES</c>. Maps to
    /// <c>CamusDBOptions.SlowQueryLogEnabled</c> (yml <c>slow_query_log_enabled</c>). Default off.
    /// </summary>
    public bool SlowQueryLogEnabled { get; set; } = false;

    /// <summary>
    /// Duration in milliseconds at or above which a statement is recorded. Must be &gt;= 0.
    /// Maps to <c>CamusDBOptions.SlowQueryLogThresholdMs</c> (yml
    /// <c>slow_query_log_threshold_ms</c>). Default 1000.
    /// </summary>
    public int SlowQueryLogThresholdMs { get; set; } = 1000;

    /// <summary>
    /// Entries the slow query log keeps before it overwrites the oldest. Must be &gt; 0.
    /// Maps to <c>CamusDBOptions.SlowQueryLogMaxEntries</c> (yml
    /// <c>slow_query_log_max_entries</c>). Default 200.
    /// </summary>
    public int SlowQueryLogMaxEntries { get; set; } = 200;

    /// <summary>
    /// Characters of SQL text one entry stores before it is truncated. Must be &gt; 0.
    /// Maps to <c>CamusDBOptions.SlowQueryLogMaxSqlLength</c> (yml
    /// <c>slow_query_log_max_sql_length</c>). Default 4096.
    /// </summary>
    public int SlowQueryLogMaxSqlLength { get; set; } = 4096;

    /// <summary>
    /// Accumulates per-shape statement totals readable with <c>SHOW STATEMENT STATS</c>. Maps to
    /// <c>CamusDBOptions.StatementStatsEnabled</c> (yml <c>statement_stats_enabled</c>). Default off.
    /// </summary>
    public bool StatementStatsEnabled { get; set; } = false;

    /// <summary>
    /// Statement shapes held at most. Must be &gt; 0. Maps to
    /// <c>CamusDBOptions.StatementStatsMaxShapes</c> (yml <c>statement_stats_max_shapes</c>).
    /// Default 2000.
    /// </summary>
    public int StatementStatsMaxShapes { get; set; } = 2000;

    /// <summary>
    /// Counts per-index reads and writes readable with <c>SHOW INDEX USAGE</c>. Maps to
    /// <c>CamusDBOptions.IndexUsageEnabled</c> (yml <c>index_usage_enabled</c>). Default on.
    /// </summary>
    public bool IndexUsageEnabled { get; set; } = true;

    /// <summary>
    /// Lists running statements for <c>SHOW QUERIES</c> and <c>CANCEL QUERY</c>.
    /// Maps to <c>CamusDBOptions.QueryActivityEnabled</c> (yml <c>query_activity_enabled</c>). Default true.
    /// </summary>
    public bool QueryActivityEnabled { get; set; } = true;

    /// <summary>
    /// Characters of SQL text one <c>SHOW QUERIES</c> row shows. Must be &gt; 0.
    /// Maps to <c>CamusDBOptions.QueryActivityMaxSqlLength</c> (yml
    /// <c>query_activity_max_sql_length</c>). Default 1024.
    /// </summary>
    public int QueryActivityMaxSqlLength { get; set; } = 1024;

    /// <summary>
    /// Per-peer wait, in milliseconds, of the cluster activity statements. Must be &gt; 0.
    /// Maps to <c>CamusDBOptions.ClusterActivityPeerTimeoutMs</c> (yml
    /// <c>cluster_activity_peer_timeout_ms</c>). Default 2000.
    /// </summary>
    public int ClusterActivityPeerTimeoutMs { get; set; } = 2000;

    /// <summary>
    /// Most cluster activity statements that may ask the peers at one time on this node.
    /// Maps to <c>CamusDBOptions.ClusterActivityMaxConcurrentFanOuts</c> (yml
    /// <c>cluster_activity_max_concurrent_fan_outs</c>). &lt;= 0 disables. Default 8.
    /// </summary>
    public int ClusterActivityMaxConcurrentFanOuts { get; set; } = 8;

    /// <summary>
    /// Serves the browser operator dashboard on the HTTP port. Maps to
    /// <c>CamusDBOptions.DashboardEnabled</c> (yml <c>dashboard_enabled</c>). Default on.
    /// </summary>
    public bool DashboardEnabled { get; set; } = true;

    /// <summary>
    /// Refresh interval, in seconds, of the dashboard's load panel. Maps to
    /// <c>CamusDBOptions.DashboardRefreshSeconds</c> (yml <c>dashboard_refresh_seconds</c>).
    /// Default 2.
    /// </summary>
    public int DashboardRefreshSeconds { get; set; } = 2;

    /// <summary>
    /// Interval, in milliseconds, of the background orphan-reclamation sweep. <c>&lt;= 0</c> disables
    /// the loop. Maps to <c>CamusDBOptions.OrphanReclaimIntervalMs</c> (yml
    /// <c>orphan_reclaim_interval_ms</c>). Default 5 minutes.
    /// </summary>
    public int OrphanReclaimIntervalMs { get; set; } = 5 * 60 * 1000;

    /// <summary>
    /// How long a database may sit unused before this node releases its descriptor, in milliseconds.
    /// <c>&lt;= 0</c> disables idle eviction. Maps to <c>CamusDBOptions.DatabaseIdleEvictionMs</c>
    /// (yml <c>database_idle_eviction_ms</c>). Default 15 minutes.
    /// </summary>
    public int DatabaseIdleEvictionMs { get; set; } = 15 * 60 * 1000;

    /// <summary>
    /// Interval of the cluster-mode schema freshness sweep that probes every open database's
    /// durable checkpoint version and reloads a schema that silently fell behind, in milliseconds.
    /// <c>&lt;= 0</c> disables the sweep. Maps to <c>CamusDBOptions.SchemaFreshnessCheckIntervalMs</c>
    /// (yml <c>schema_freshness_check_interval_ms</c>). Default 10 seconds.
    /// </summary>
    public int SchemaFreshnessCheckIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// Interval of the sweep that resumes staged schema changes (index builds, column fills,
    /// constraint validations) whose driver is gone, on every open database this node leads, in
    /// milliseconds. <c>&lt;= 0</c> disables the sweep. Maps to
    /// <c>CamusDBOptions.CoordinatorJobSweepIntervalMs</c> (yml <c>coordinator_job_sweep_interval_ms</c>).
    /// Default 10 seconds.
    /// </summary>
    public int CoordinatorJobSweepIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// Interval at which a node probes the durable checkpoint of a control log (a database's schema
    /// log, or the cluster-settings log) whose Raft partition it does not host under replica
    /// placement, in milliseconds. <c>&lt;= 0</c> disables the fast probe. Maps to
    /// <c>CamusDBOptions.UnhostedControlLogProbeIntervalMs</c>
    /// (yml <c>unhosted_control_log_probe_interval_ms</c>). Default 250 milliseconds.
    /// </summary>
    public int UnhostedControlLogProbeIntervalMs { get; set; } = 250;

    /// <summary>
    /// Enables cost-based access-path selection in the query planner.
    /// When <c>true</c> (default), the planner costs all viable index steps for ANALYZEd tables
    /// and picks the cheapest. When <c>false</c>, the rule-based (score-based) path is used
    /// unchanged. Maps to <c>CamusDBOptions.CostBasedAccessPathEnabled</c>.
    /// </summary>
    public bool CostBasedAccessPathEnabled { get; set; } = true;

    /// <summary>
    /// Enables cost-based join-order enumeration (System-R–style DP).
    /// When <c>true</c> (default), the planner prices all left-deep orderings and picks the
    /// cheapest. When <c>false</c>, the rule-based heuristic is used unchanged.
    /// Maps to <c>CamusDBOptions.CostBasedJoinOrderEnabled</c>.
    /// </summary>
    public bool CostBasedJoinOrderEnabled { get; set; } = true;

    /// <summary>
    /// Enables the query plan cache.
    /// When <c>false</c> (default), the cache is built but never consulted, unlike the two
    /// cost-based planner switches, which default on.
    /// Maps to <c>CamusDBOptions.PlanCacheEnabled</c>.
    /// </summary>
    public bool PlanCacheEnabled { get; set; } = false;

    /// <summary>
    /// Maximum LRU entries in the plan cache (0 = effectively disabled even when
    /// <c>plan_cache_enabled</c> is true). Maps to <c>CamusDBOptions.PlanCacheMaxEntries</c>.
    /// </summary>
    public int PlanCacheMaxEntries { get; set; } = 512;

    /// <summary>
    /// Enables reuse of a SELECT statement's binding across executions of the same cached SQL
    /// text. On by default; it changes no statement semantics. Maps to
    /// <c>CamusDBOptions.BoundQueryCacheEnabled</c>.
    /// </summary>
    public bool BoundQueryCacheEnabled { get; set; } = true;

    /// <summary>
    /// Per-match timeout in milliseconds for the regex operators <c>~</c> / <c>~*</c> / <c>!~</c> /
    /// <c>!~*</c>; a match that exceeds it is rejected rather than allowed to run unbounded (ReDoS
    /// guard). Must be &gt; 0. Maps to <c>CamusDBOptions.RegexMatchTimeoutMs</c>.
    /// </summary>
    public int RegexMatchTimeoutMs { get; set; } = 250;

    /// <summary>
    /// Maximum number of compiled regex patterns cached (keyed by pattern + case-sensitivity).
    /// 0 disables caching — patterns are still compiled and evaluated, just never retained.
    /// Maps to <c>CamusDBOptions.RegexCacheMaxEntries</c>.
    /// </summary>
    public int RegexCacheMaxEntries { get; set; } = 1024;

    /// <summary>Numeric Raft node id for cluster mode. Maps to <c>EmbeddedKahunaOptions.NodeId</c>.</summary>
    public int RaftNodeId { get; set; } = 1;

    /// <summary>HTTP API listen port. Default 5095.</summary>
    public int HttpPort { get; set; } = 5095;

    /// <summary>HTTPS API listen port when a certificate is configured. Default 7141.</summary>
    public int HttpsPort { get; set; } = 7141;

    /// <summary>Path to a PFX certificate for the HTTPS API port; empty disables HTTPS.</summary>
    public string HttpsCertificate { get; set; } = "";

    /// <summary>
    /// Whether the HTTPS API port also serves HTTP/3 over QUIC, next to HTTP/1.1 and HTTP/2.
    /// Default <c>false</c>.
    ///
    /// <para>It applies to the HTTPS port only. HTTP/3 runs only over TLS, so the plain HTTP port and
    /// a node without <see cref="HttpsCertificate"/> cannot serve it; the setting then has no effect
    /// and <see cref="CamusDB.Core.Config.Http3StartupChecks"/> says so at startup. The Raft and client gRPC ports are not
    /// affected: they stay HTTP/2 only.</para>
    ///
    /// <para>A client reaches HTTP/3 in two ways. A client that knows the port serves it can connect
    /// over QUIC directly. Any other client connects over TCP first and receives an <c>Alt-Svc</c>
    /// header that the web server adds to every response, and a browser then moves to QUIC on the same
    /// port number. QUIC uses UDP, so the port must be open for UDP as well as TCP.</para>
    ///
    /// <para>The web server needs the platform QUIC library (<c>libmsquic</c> on Linux and macOS, the
    /// built-in one on Windows 11 and Windows Server 2022). Where it is missing, the port keeps serving
    /// HTTP/1.1 and HTTP/2 and the startup check reports why HTTP/3 is off.</para>
    ///
    /// <para>Read once when the listener binds, so a change takes a restart.</para>
    /// </summary>
    public bool Http3Enabled { get; set; }

    /// <summary>Path to a PFX certificate for the Raft gRPC port in cluster mode.</summary>
    public string RaftCertificate { get; set; } = "";

    /// <summary>
    /// Path to a PFX certificate for the client-facing gRPC port. Empty falls back to
    /// <see cref="RaftCertificate"/>, and the listener binds plaintext <c>h2c</c> when both are empty.
    ///
    /// <para>It is separate from the Raft certificate because the two listeners face different
    /// networks. The Raft port is peer-only and an internal certificate suffices; the gRPC port faces
    /// clients, which need one their own trust store accepts. One shared file forces those two
    /// audiences to agree on a certificate, and generally they cannot.</para>
    /// </summary>
    public string GrpcCertificate { get; set; } = "";

    /// <summary>
    /// Whether the client-facing gRPC port serves TLS at all. <c>true</c> (the default) keeps the
    /// behaviour above: the port uses <see cref="GrpcCertificate"/>, falls back to
    /// <see cref="RaftCertificate"/>, and binds plaintext only when both are empty. <c>false</c> binds
    /// plaintext <c>h2c</c> even when a certificate is configured, without touching the Raft port.
    ///
    /// <para>It exists because the two listeners share one certificate setting by default: a node that
    /// must keep its peer traffic encrypted has no way to serve clients in the clear, which is what a
    /// deployment that terminates TLS in front of the node (a sidecar, ingress or service mesh) needs,
    /// and what a benchmark that separates the cost of TLS from the cost of the database needs. Clients
    /// then connect with <c>http://</c>; a connection string that carries credentials to a non-loopback
    /// plaintext endpoint is refused by the client unless it says <c>AllowInsecureCredentials=true</c>.</para>
    /// </summary>
    public bool GrpcTlsEnabled { get; set; } = true;

    /// <summary>
    /// Whether this node reaches its peers' HTTP endpoints over TLS.
    ///
    /// <para>It selects the scheme the peer resolver builds for the three node-to-node HTTP channels:
    /// schema-DDL forwarding, cluster-settings forwarding, and query-fragment exchange. Two of those
    /// carry the shared node secret in a header, so while this is off that secret crosses the wire in
    /// the clear and anyone who can observe peer traffic holds it.</para>
    ///
    /// <para>An <see cref="HttpPeers"/> entry that already carries its own scheme wins for that peer.
    /// This setting decides the scheme for entries that do not, and for the uniform-port fallback used
    /// when a peer is missing from that list.</para>
    ///
    /// <para>Default <c>false</c>, which is what every existing cluster does today. Turning it on
    /// requires the peers to actually serve HTTPS on their HTTP port.</para>
    /// </summary>
    public bool PeerTlsEnabled { get; set; } = false;

    /// <summary>
    /// Whether node-to-node Raft and Kahuna traffic authenticates each peer by a client certificate
    /// (mutual TLS). Default <c>false</c>. It applies in cluster mode only.
    ///
    /// <para>When on, the Raft port asks every caller for a client certificate and accepts it only if it
    /// chains to <see cref="RaftPeerCa"/> and allows client authentication. This node presents
    /// <see cref="RaftCertificate"/> as its own client certificate when it dials a peer, so that file
    /// must allow client authentication as well as server authentication.</para>
    ///
    /// <para>It is what lets authentication and a multi-node cluster work together. The Raft and Kahuna
    /// gRPC services carry no user token, so with authentication on the HTTP authentication layer has
    /// no way to admit them except by a verified peer certificate. Without it a node refuses its peers'
    /// consensus traffic and the cluster never forms; startup refuses that combination
    /// (<see cref="CamusDB.Core.Config.ClusterAuthenticationStartupCheck"/>).</para>
    ///
    /// <para>Read once when the listener binds and the Raft transport is built, so a change takes a
    /// restart. So does a new certificate: Kommander loads the client certificate once.</para>
    /// </summary>
    public bool RaftMutualTlsEnabled { get; set; } = false;

    /// <summary>
    /// Path to a PEM file with the CA certificate(s) that peer client certificates must chain to when
    /// <see cref="RaftMutualTlsEnabled"/> is on. Empty by default.
    ///
    /// <para>Use a CA that issues certificates for this cluster's nodes only. Every certificate that
    /// chains to it is accepted as a peer, so a CA shared with other clusters or services lets their
    /// certificates in too. The system trust store is never consulted, for the same reason.</para>
    /// </summary>
    public string RaftPeerCa { get; set; } = "";

    /// <summary>
    /// When authentication is enabled, refuse credential-bearing requests arriving over a plaintext
    /// (non-TLS) connection — a bearer token or password on the wire is trivially stolen. Loopback
    /// peers are exempt either way, so single-host development needs no certificate. Default
    /// <c>true</c> (secure by default); set <c>false</c> only where TLS terminates in front of the
    /// node (a sidecar, ingress, or service mesh), because that hop is invisible to the server and it
    /// would otherwise reject every forwarded request.
    ///
    /// <para>Unlike the token key and bootstrap credentials — which are secrets and are read only from
    /// the environment so they never land in a config file — this is a deployment-topology policy flag
    /// with no secret value, so it is configurable from YAML and the CLI.</para>
    ///
    /// <para>Maps to <c>CamusDBOptions.RequireTlsWhenAuthEnabled</c>. Inert while authentication is
    /// disabled.</para>
    /// </summary>
    public bool RequireTlsWhenAuthEnabled { get; set; } = true;

    /// <summary>
    /// When <c>true</c>, binds a dedicated client-facing gRPC HTTP/2 port (<see cref="GrpcPort"/>)
    /// and registers the <c>CamusSql</c> and <c>CamusRows</c> services plus gRPC reflection.
    /// Defaults to <c>true</c> — the operator must consciously disable the gRPC endpoint.
    /// </summary>
    public bool GrpcEnabled { get; set; } = true;

    /// <summary>
    /// Port for the client-facing gRPC listener (HTTP/2 only). Ignored when
    /// <see cref="GrpcEnabled"/> is <c>false</c>. Default 5096.
    /// When <see cref="RaftCertificate"/> is set the same cert is reused for TLS here; otherwise
    /// the listener binds plaintext HTTP/2 (<c>h2c</c>), which is fine for local/dev use.
    /// </summary>
    public int GrpcPort { get; set; } = 5096;

    /// <summary>
    /// Maximum number of concurrently in-flight operations the server will execute per
    /// <c>CamusSql.BatchExecute</c> duplex stream before applying backpressure (the read loop stops
    /// pulling new requests until a slot frees). Bounds a single client's fan-out. Must be &gt; 0.
    /// Default 64. Maps to <c>CamusDBOptions.GrpcBatchMaxInFlight</c>.
    /// </summary>
    public int GrpcBatchMaxInFlight { get; set; } = 64;

    /// <summary>
    /// Cluster-wide default isolation when a transaction omits an explicit level:
    /// <c>serializable</c> or <c>read_committed</c>.
    /// </summary>
    public string DefaultIsolationLevel { get; set; } = "serializable";

    /// <summary>
    /// Cluster-wide default locking strategy when a transaction omits an explicit locking selection:
    /// <c>pessimistic</c> (acquire-then-write, block on conflict) or <c>optimistic</c> (defer conflict
    /// detection to read-set validation at commit). Default is <c>pessimistic</c>.
    /// </summary>
    public string DefaultTransactionLocking { get; set; } = "pessimistic";

    /// <summary>
    /// Cluster-wide default admission priority when a transaction omits one: <c>background</c>,
    /// <c>low</c>, <c>normal</c>, <c>high</c>, or <c>critical</c>. Default is <c>normal</c>.
    ///
    /// <para>Consulted only by the Kahuna node's admission gate, which is off while
    /// <c>kahuna.max_concurrent_sessions</c> is zero (its default) — so changing this has no effect
    /// until a concurrency ceiling is configured.</para>
    /// </summary>
    public string DefaultTransactionPriority { get; set; } = "normal";

    /// <summary>
    /// Milliseconds a transaction queues at the node's admission gate before being refused with a
    /// retryable error. <c>0</c> (the default) leaves the node's own default budget in force.
    ///
    /// <para>Distinct from <c>max_serializable_transaction_lifetime_ms</c>, which bounds how long an
    /// admitted transaction may live. Inert while <c>kahuna.max_concurrent_sessions</c> is zero, and
    /// clamped by the node to <c>kahuna.max_admission_wait_ms</c>.</para>
    /// </summary>
    public int TransactionAdmissionWaitMs { get; set; }

    /// <summary>
    /// Initial range-lock TTL in milliseconds. The coordinator renews a live session's range locks on
    /// its collection-interval tick, so this must exceed that interval (60 s by default) or a lock
    /// lapses before the first renewal. &lt;= 0 disables expiry. Default 150 000.
    /// </summary>
    public int RangeLockExpiresMs { get; set; } = 150_000;

    /// <summary>Absolute Serializable+RW transaction lifetime cap in milliseconds. &lt;= 0 disables.</summary>
    public int MaxSerializableTransactionLifetimeMs { get; set; } = 3_600_000;

    /// <summary>
    /// How long a transaction's Kahuna session may go without a renewal from its node before the session node
    /// rolls it back. Maps to <c>CamusDBOptions.TransactionClientLeaseMs</c> (yml
    /// <c>transaction_client_lease_ms</c>). <c>0</c> turns it off; otherwise at least 1 000. Default 10 000.
    /// </summary>
    public int TransactionClientLeaseMs { get; set; } = 10_000;

    /// <summary>
    /// Schema DDL inside an explicit transaction commits and rolls back with it. Maps to
    /// <c>CamusDBOptions.TransactionalDdlEnabled</c> (yml <c>transactional_ddl_enabled</c>). Default on, the
    /// same as <c>CamusDBOptions.Default</c>, so a config file that does not name the key keeps it on.
    /// </summary>
    public bool TransactionalDdlEnabled { get; set; } = true;

    /// <summary>
    /// Milliseconds a transaction's change set may stay pending before the resolver ends it. Maps to
    /// <c>CamusDBOptions.TransactionalDdlResolveAfterMs</c> (yml <c>transactional_ddl_resolve_after_ms</c>).
    /// Default 30 000; 0 resolves at the next run.
    /// </summary>
    public int TransactionalDdlResolveAfterMs { get; set; } = 30_000;

    /// <summary>
    /// The largest edition deadline in milliseconds. Maps to <c>CamusDBOptions.EditionMaxDeadlineMs</c>
    /// (yml <c>edition_max_deadline_ms</c>). Default 30 days.
    /// </summary>
    public long EditionMaxDeadlineMs { get; set; } = 30L * 24 * 60 * 60 * 1000;

    /// <summary>
    /// The smallest edition deadline in milliseconds. Maps to <c>CamusDBOptions.EditionMinDeadlineMs</c>
    /// (yml <c>edition_min_deadline_ms</c>). Default 60 000.
    /// </summary>
    public long EditionMinDeadlineMs { get; set; } = 60_000;

    /// <summary>
    /// How often each node checks edition deadlines, in milliseconds. Maps to
    /// <c>CamusDBOptions.EditionDeadlineCheckIntervalMs</c> (yml <c>edition_deadline_check_interval_ms</c>). Zero or
    /// less stops the checks. Default 5 000.
    /// </summary>
    public int EditionDeadlineCheckIntervalMs { get; set; } = 5_000;

    /// <summary>
    /// How often the leader of the registry partition removes the database aliases whose deadline passed, in
    /// milliseconds. Maps to <c>CamusDBOptions.DatabaseAliasCheckIntervalMs</c> (yml
    /// <c>database_alias_check_interval_ms</c>). Zero or less stops the removals. Default 10 000.
    /// </summary>
    public int DatabaseAliasCheckIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// The window of recent use of a previous edition, in milliseconds. Maps to
    /// <c>CamusDBOptions.EditionRecentUseMs</c> (yml <c>edition_recent_use_ms</c>). Zero or less turns the
    /// completion guard off. Default 60 000.
    /// </summary>
    public long EditionRecentUseMs { get; set; } = 60_000;

    /// <summary>
    /// The number of finished editions that <c>SHOW EDITIONS</c> keeps. Maps to
    /// <c>CamusDBOptions.EditionHistoryLimit</c> (yml <c>edition_history_limit</c>). Zero or less keeps all. Default 20.
    /// </summary>
    public int EditionHistoryLimit { get; set; } = 20;

    /// <summary>
    /// Total wall-clock budget in milliseconds for retrying one commit/rollback/close against the
    /// coordinator's non-terminal <c>MustRetry</c> before surfacing CADB0509. &lt;= 0 attempts the
    /// finalize once. Default 15 000 (15 s).
    /// </summary>
    public int TransactionFinalizeRetryBudgetMs { get; set; } = 15_000;

    /// <summary>
    /// Total wall-clock budget in milliseconds for retrying a monotonic id counter (database id, table
    /// id, registry generation) against <c>MustRetry</c> before failing the statement with CADB0535.
    /// &lt;= 0 attempts the call once. Default 10 000 (10 s).
    /// </summary>
    public int SequenceRetryBudgetMs { get; set; } = 10_000;

    /// <summary>
    /// Idle timeout in milliseconds for explicit (client-driven) transactions before the background
    /// reaper rolls them back. Counts from the end of the last statement; a transaction with a running
    /// statement is not idle. &lt;= 0 disables the reaper. Default 300 000 (5 min).
    /// </summary>
    public int TransactionIdleTimeoutMs { get; set; } = 300_000;

    /// <summary>Reaper sweep interval in milliseconds. Must be &gt; 0. Default 30 000 (30 s).</summary>
    public int TransactionReaperIntervalMs { get; set; } = 30_000;

    /// <summary>
    /// Age in milliseconds past which a rollback answered with "unknown transaction" releases the
    /// transaction's holdings from the client-side key mirror. <c>0</c> — the default — derives it from
    /// the Kahuna session-timeout ceiling plus the coordinator's reclaim grace; a positive value
    /// overrides that; a negative value disables the release.
    /// </summary>
    public int AbandonedTransactionReleaseAfterMs { get; set; }

    /// <summary>
    /// Idle timeout in milliseconds for a REST prepared statement before the reaper drops it.
    /// &lt;= 0 disables reaping, leaving handles alive until closed or the process exits. gRPC handles
    /// are unaffected — they die with their stream. Default 600 000 (10 min).
    /// </summary>
    public int PreparedStatementIdleTimeoutMs { get; set; } = 600_000;

    /// <summary>Prepared-statement reaper sweep interval in milliseconds. Default 60 000 (1 min).</summary>
    public int PreparedStatementSweepIntervalMs { get; set; } = 60_000;

    /// <summary>Live prepared statements one BatchExecute stream may hold. 0 = unbounded. Default 512.</summary>
    public int GrpcMaxPreparedStatementsPerStream { get; set; } = 512;

    /// <summary>Live REST prepared statements one principal may hold. 0 = unbounded. Default 512.</summary>
    public int RestMaxPreparedStatementsPerPrincipal { get; set; } = 512;

    /// <summary>Live REST prepared statements a node holds in total. 0 = unbounded. Default 8192.</summary>
    public int RestMaxPreparedStatements { get; set; } = 8192;

    /// <summary>
    /// Largest single statement (database + SQL + parameter names, UTF-16 bytes) that may be
    /// prepared on either transport. 0 = unlimited. This is what makes the count caps bound memory.
    /// Default 65536 (64 KiB).
    /// </summary>
    public int MaxPreparedStatementBytes { get; set; } = 65_536;

    /// <summary>Retained REST prepared-statement bytes per node. 0 = unlimited. Default 64 MiB.</summary>
    public long RestMaxPreparedStatementBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>Retained REST prepared-statement bytes per principal. 0 = unlimited. Default 8 MiB.</summary>
    public long RestMaxPreparedStatementBytesPerPrincipal { get; set; } = 8L * 1024 * 1024;

    /// <summary>Retained prepared-statement bytes per BatchExecute stream. 0 = unlimited. Default 8 MiB.</summary>
    public long GrpcMaxPreparedStatementBytesPerStream { get; set; } = 8L * 1024 * 1024;

    /// <summary>Per-bucket shared-point-lock count before whole-bucket escalation. Default 1000.</summary>
    public int LockEscalationThreshold { get; set; } = 1000;

    /// <summary>How long a row read of an optimistic read-write transaction waits for another transaction's uncommitted write of the row. 0 = no wait. Default 100 ms.</summary>
    public int OptimisticIntentWaitMs { get; set; } = 100;

    /// <summary>Whether a batched write that another transaction holds back waits in Kahuna, which wakes it when the key is free, and does not sleep between attempts. Default true.</summary>
    public bool WriteKeyWaitEnabled { get; set; } = true;

    public bool SerializableOptimisticPointLocks { get; set; } = false;

    /// <summary>Whether an UPDATE or DELETE of a Serializable optimistic transaction takes a row from the transaction's own earlier read by key and does not read it again. Default true.</summary>
    public bool TransactionReadReuseEnabled { get; set; } = true;

    /// <summary>Wall-clock cap per lock-acquire retry loop for Serializable conflicts. Default 500 ms.</summary>
    public int LockWaitDeadlineMs { get; set; } = 500;

    /// <summary>Wall-clock cap for a lock or write waiting on replication or on a committed predecessor's settlement. Default 5000 ms.</summary>
    public int ReplicationWaitDeadlineMs { get; set; } = 5_000;

    /// <summary>
    /// Opt tables into Kahuna key-range routing. Overridden by <c>CAMUS_KEY_RANGE_SHARDING</c> when set.
    /// </summary>
    public bool KeyRangeSharding { get; set; }

    /// <summary>
    /// Whether a node that does not lead a partition answers reads at a past timestamp from its own copy.
    /// Default false. In a cluster it requires <c>kahuna.commit_admission_lag_ms</c> above 0. Maps to
    /// <see cref="CamusDBOptions.FollowerReadsEnabled"/>.
    /// </summary>
    public bool FollowerReadsEnabled { get; set; }

    /// <summary>
    /// Planner fragmentation of eligible read-only scans into per-span Gather fragments.
    /// Default false. Maps to <c>CamusDBOptions.DistributedQueryExecutionEnabled</c>.
    /// </summary>
    public bool DistributedQueryExecution { get; set; }

    /// <summary>Max UTF-16 length for any identifier (db, table, column, index). &lt;= 0 disables. Default 64.</summary>
    public int MaxIdentifierLength { get; set; } = 64;

    /// <summary>Max user-declared columns per table. &lt;= 0 disables. Default 512.</summary>
    public int MaxColumnsPerTable { get; set; } = 512;

    /// <summary>Max user-visible secondary indexes per table (PK exempt). &lt;= 0 disables. Default 64.</summary>
    public int MaxIndexesPerTable { get; set; } = 64;

    /// <summary>Max tables per database. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxTablesPerDatabase { get; set; } = 10_000;

    /// <summary>Max databases in the registry. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxDatabases { get; set; } = 10_000;

    /// <summary>Largest inline SQL statement parsed, in UTF-8 bytes. &lt;= 0 disables. Default 8 MiB.</summary>
    public int MaxStatementBytes { get; set; } = 8 * 1024 * 1024;

    /// <summary>Most rows one buffered response may hold. &lt;= 0 disables. Default 1 000 000.</summary>
    public int MaxBufferedResultRows { get; set; } = 1_000_000;

    /// <summary>Most estimated bytes one buffered response may hold. &lt;= 0 disables. Default 256 MiB.</summary>
    public long MaxBufferedResultBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>Most steps of one recursive CTE that may make rows. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxRecursiveCteIterations { get; set; } = 10_000;

    /// <summary>Most rows one run of a recursive CTE may make. &lt;= 0 disables. Default 10 000 000.</summary>
    public long MaxRecursiveCteRows { get; set; } = 10_000_000;

    /// <summary>Most rows one read of a function in FROM may make. &lt;= 0 disables. Default 5 000 000.</summary>
    public long MaxTableFunctionRows { get; set; } = 5_000_000;

    /// <summary>Most relations one SQL statement may read. &lt;= 0 disables. Default 64.</summary>
    public int MaxTablesPerStatement { get; set; } = 64;

    /// <summary>Most milliseconds one SQL statement may run. &lt;= 0 disables. Default 0 (no limit).</summary>
    public int StatementTimeoutMs { get; set; }

    /// <summary>Most explicit transactions open at one time on this node. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxOpenExplicitTransactions { get; set; } = 10_000;

    /// <summary>Most client connections open at one time on this node. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxClientConnections { get; set; } = 10_000;

    /// <summary>
    /// Max key + stored/payload (<c>INCLUDE</c>) columns in one index. Guards a covering index from
    /// duplicating unbounded row data into every entry. &lt;= 0 disables. Default 32.
    /// Maps to <c>CamusDBOptions.MaxIndexColumns</c>.
    /// </summary>
    public int MaxIndexColumns { get; set; } = 32;

    /// <summary>
    /// Max encoded byte size of one index entry's INCLUDE tuple, checked at write time. The index key
    /// does not count toward it. &lt;= 0 disables. Default 4096 (4 KiB). Maps to
    /// <c>CamusDBOptions.MaxIndexIncludeTupleBytes</c>.
    /// </summary>
    public int MaxIndexIncludeTupleBytes { get; set; } = 4096;

    /// <summary>
    /// Max rows one user transaction may mutate before it is rejected. &lt;= 0 disables (unlimited);
    /// DDL and index builds always run unlimited. The free-disk gate (<see cref="MinFreeDiskBytes"/>)
    /// applies without a limit too. Default 20 000. Maps to
    /// <c>CamusDBOptions.MaxMutationsPerTransaction</c>.
    /// </summary>
    public int MaxMutationsPerTransaction { get; set; } = 20_000;

    /// <summary>
    /// Stored size (bytes) at or above which a large column value moves out of its row. &lt;= 0 keeps
    /// every new value inline. Default 2048. Maps to <c>CamusDBOptions.LargeValueThresholdBytes</c>.
    /// </summary>
    public int LargeValueThresholdBytes { get; set; } = 2048;

    /// <summary>
    /// Whether the writer may LZ4-compress large column values. Default true. Maps to
    /// <c>CamusDBOptions.LargeValueCompressionEnabled</c>.
    /// </summary>
    public bool LargeValueCompressionEnabled { get; set; } = true;

    /// <summary>
    /// Minimum percent a compressed value must save to be kept. Default 12. Maps to
    /// <c>CamusDBOptions.LargeValueCompressionMinSavingPercent</c>.
    /// </summary>
    public int LargeValueCompressionMinSavingPercent { get; set; } = 12;

    /// <summary>
    /// Rows per transaction for <c>ALTER TABLE ... REWRITE STORAGE</c>. Default 200. Maps to
    /// <c>CamusDBOptions.LargeValueRewriteBatchRows</c>.
    /// </summary>
    public int LargeValueRewriteBatchRows { get; set; } = 200;

    /// <summary>
    /// Decoded bytes of large values one read resolves at a time; <c>&lt;= 0</c> removes the bound.
    /// Default 64 MiB. Maps to <c>CamusDBOptions.LargeValueResolveBatchBytes</c>.
    /// </summary>
    public long LargeValueResolveBatchBytes { get; set; } = 64L * 1024 * 1024;

    /// <summary>
    /// Max nesting depth for view-over-view expansion; a backstop behind the DDL-time cycle check.
    /// Default 32. Maps to <c>CamusDBOptions.MaxViewExpansionDepth</c>.
    /// </summary>
    public int MaxViewExpansionDepth { get; set; } = 32;

    /// <summary>Most bytes of one normalized view body, checked at CREATE. &lt;= 0 disables. Default 1 MiB.</summary>
    public long MaxViewDefinitionBytes { get; set; } = 1024 * 1024;

    /// <summary>Most syntax-tree nodes of one view body, checked at CREATE. &lt;= 0 disables. Default 200 000.</summary>
    public long MaxViewDefinitionNodes { get; set; } = 200_000;

    /// <summary>Most output columns of one view, checked at CREATE. &lt;= 0 disables. Default 1600.</summary>
    public int MaxViewOutputColumns { get; set; } = 1_600;

    /// <summary>Most relations one view body reads directly, checked at CREATE. &lt;= 0 disables. Default 1000.</summary>
    public int MaxViewDirectDependencies { get; set; } = 1_000;

    /// <summary>Most syntax-tree nodes the view expansion of one statement produces. &lt;= 0 disables. Default 2 000 000.</summary>
    public long MaxViewExpandedNodes { get; set; } = 2_000_000;

    /// <summary>Most view references the expansion of one statement substitutes. &lt;= 0 disables. Default 10 000.</summary>
    public int MaxViewExpandedRelations { get; set; } = 10_000;

    /// <summary>
    /// Free-space watermark (bytes) on the data directory's volume below which new writes of rows and
    /// index entries are refused with CADB0536, index builds included; reads and DDL that writes only
    /// schema keys, such as DROP and TRUNCATE, stay admitted. &lt;= 0 disables.
    /// Default 64 MiB. Maps to <c>CamusDBOptions.MinFreeDiskBytes</c>.
    /// </summary>
    public long MinFreeDiskBytes { get; set; } = 64 * 1024 * 1024;

    /// <summary>
    /// Rows written per transaction while a materialized view is refreshed. Must stay well below
    /// <see cref="MaxMutationsPerTransaction"/>. Default 10 000. Maps to
    /// <c>CamusDBOptions.MaterializedViewRefreshChunkRows</c>.
    /// </summary>
    public int MaterializedViewRefreshChunkRows { get; set; } = 10_000;

    /// <summary>
    /// Whether this node may execute materialized-view refresh work. Default true. Maps to
    /// <c>CamusDBOptions.MaterializedViewRefreshEnabled</c>.
    /// </summary>
    public bool MaterializedViewRefreshEnabled { get; set; } = true;

    /// <summary>
    /// How many times the background sweep may restart an interrupted materialized-view refresh
    /// before giving up; 0 disables takeover and only reclaims the abandoned staging storage.
    /// Default 3. Maps to <c>CamusDBOptions.MaterializedViewRefreshTakeoverAttempts</c>.
    /// </summary>
    public int MaterializedViewRefreshTakeoverAttempts { get; set; } = 3;

    /// <summary>
    /// Lease, in milliseconds, on the snapshot-floor hold a materialized-view refresh takes on the
    /// history it reads; renewed every lease/3 while the rebuild runs. Must be &gt;= 5000. Default
    /// 300 000 (5 min). Maps to <c>CamusDBOptions.MaterializedViewRefreshHoldLeaseMs</c>.
    /// </summary>
    public int MaterializedViewRefreshHoldLeaseMs { get; set; } = 300_000;

    /// <summary>
    /// Lease window, in milliseconds, for a branch's snapshot-floor hold on its parent's MVCC history;
    /// the leader-owned renewer must renew well inside it for as long as the branch exists. Must be
    /// &gt;= 5000: the renewer never ticks faster than once per second (renewing every lease/3), and a
    /// lease at or below its tick would be guaranteed to lapse between sweeps — and a lapse exposes
    /// the hold to the reaper, whose purge is what fails the branch closed (a lapse the renewer
    /// catches first is revived, not lost). Default 300 000 (5 min). Maps to
    /// <c>CamusDBOptions.BranchSnapshotHoldLeaseMs</c>.
    /// </summary>
    public int BranchSnapshotHoldLeaseMs { get; set; } = 300_000;

    /// <summary>
    /// Total wall-clock budget in milliseconds for retrying a Kahuna snapshot-floor hold acquire
    /// against <c>MustRetry</c> before the statement fails with CADB0504. &lt;= 0 attempts the
    /// acquire once. Default 10 000 (10 s).
    /// </summary>
    public int SnapshotHoldRetryBudgetMs { get; set; } = 10_000;

    /// <summary>
    /// Enables spill-to-disk for blocking query operators (sort, GROUP BY, DISTINCT,
    /// hash join, derived-table materialization, DELETE/UPDATE row buffers).
    /// When <c>true</c> (default), each operator spills sorted runs or partitioned rows to temp
    /// files once its buffer reaches <see cref="SpillThresholdRows"/> rows or
    /// <see cref="SpillThresholdBytes"/> estimated bytes; when <c>false</c>, every operator keeps
    /// its in-memory path. Maps to <c>CamusDBOptions.SpillEnabled</c>.
    /// </summary>
    public bool SpillEnabled { get; set; } = true;

    /// <summary>
    /// Per-operator in-memory row cap before the operator begins spilling to disk.
    /// Must be &gt; 0. Ignored when <see cref="SpillEnabled"/> is <c>false</c>.
    /// Maps to <c>CamusDBOptions.SpillThresholdRows</c>.
    /// </summary>
    public int SpillThresholdRows { get; set; } = 500_000;

    /// <summary>
    /// Per-operator in-memory byte cap (estimated) before the operator begins spilling to disk,
    /// checked beside <see cref="SpillThresholdRows"/>. <c>&lt;= 0</c> removes the byte cap.
    /// Ignored when <see cref="SpillEnabled"/> is <c>false</c>.
    /// Maps to <c>CamusDBOptions.SpillThresholdBytes</c>.
    /// </summary>
    public long SpillThresholdBytes { get; set; } = 256L * 1024 * 1024;

    /// <summary>
    /// Maximum number of simultaneously-open spill-run readers during a k-way merge pass.
    /// When the number of spilled runs exceeds this value, a multi-pass merge is performed.
    /// Must be &gt; 0. Ignored when <see cref="SpillEnabled"/> is <c>false</c>.
    /// Maps to <c>CamusDBOptions.SpillMergeFanIn</c>.
    /// </summary>
    public int SpillMergeFanIn { get; set; } = 16;

    /// <summary>
    /// Enables per-step query-execution trace log lines. Off by default — each query emits one line
    /// per plan step executed. Maps to <c>CamusDBOptions.QueryTracingEnabled</c>.
    /// </summary>
    public bool QueryTracingEnabled { get; set; } = false;

    /// <summary>
    /// Enables per-lock-acquisition debug log lines. Off by default — a busy workload emits one line
    /// per lock acquired. Maps to <c>CamusDBOptions.LockTracingEnabled</c>.
    /// </summary>
    public bool LockTracingEnabled { get; set; } = false;

    /// <summary>
    /// Drop-intent fence lease, in milliseconds. Must be &gt; 0 and comfortably above
    /// <see cref="FenceLeaseRenewIntervalMs"/>. Default 30 000. Maps to <c>CamusDBOptions.FenceLeaseMs</c>.
    /// </summary>
    public int FenceLeaseMs { get; set; } = 30_000;

    /// <summary>
    /// How often a fence holder renews its drop-intent lease, in milliseconds. Must be &gt; 0 and
    /// strictly under <see cref="FenceLeaseMs"/> — a renew interval at or above the lease lets a live
    /// holder's lease lapse under it. Default 10 000. Maps to
    /// <c>CamusDBOptions.FenceLeaseRenewIntervalMs</c>.
    /// </summary>
    public int FenceLeaseRenewIntervalMs { get; set; } = 10_000;

    /// <summary>
    /// How long a cluster node trusts a read of the database registry's generation stamp, in
    /// milliseconds. DROP/RENAME DATABASE wait out one lease. Must be &gt;= 0 and identical on every node;
    /// 0 reads the stamp on every resolve. Default 250. Maps to
    /// <c>CamusDBOptions.RegistryGenerationLeaseMs</c>.
    /// </summary>
    public int RegistryGenerationLeaseMs { get; set; } = 250;

    /// <summary>
    /// Max keys the non-transactional DROP DATABASE keyspace purge scans and deletes per batch, one
    /// delete round trip per batch. Must be &gt;= 1. Default 512. Maps to
    /// <c>CamusDBOptions.KeyspacePurgeBatchSize</c>.
    /// </summary>
    public int KeyspacePurgeBatchSize { get; set; } = 512;

    /// <summary>
    /// Row ids buffered from a non-covering index scan before one batched row fetch. Must be &gt;= 1
    /// (1 degrades to per-entry fetching). Default 64. Maps to
    /// <c>CamusDBOptions.IndexScanFetchBatchSize</c>.
    /// </summary>
    public int IndexScanFetchBatchSize { get; set; } = 64;

    /// <summary>
    /// Largest number of ranges one full table scan reads at the same time. Must be &gt;= 1; 1 reads
    /// the table with one reader. Default 4. Maps to <c>CamusDBOptions.MaxQueryParallelism</c>.
    /// </summary>
    public int MaxQueryParallelism { get; set; } = 4;

    /// <summary>
    /// Largest hash-join build side (rows) eligible for broadcast to remote probe fragments.
    /// Must be &gt;= 0; 0 disables broadcast joins. Default 10 000. Maps to
    /// <c>CamusDBOptions.BroadcastJoinMaxBuildRows</c>.
    /// </summary>
    public int BroadcastJoinMaxBuildRows { get; set; } = 10_000;

    /// <summary>
    /// Rows the hash-join build phase may materialise before degrading to nested-loop, applied only
    /// while spill is disabled. Must be &gt;= 1. Default 1 000 000. Maps to
    /// <c>CamusDBOptions.HashJoinMaxBuildRows</c>.
    /// </summary>
    public int HashJoinMaxBuildRows { get; set; } = 1_000_000;

    /// <summary>
    /// Estimated bytes the hash-join build phase may hold before it falls back to nested-loop,
    /// applied only while spill is disabled. <c>&lt;= 0</c> removes the byte limit. Default 1 GiB.
    /// Maps to <c>CamusDBOptions.HashJoinMaxBuildBytes</c>.
    /// </summary>
    public long HashJoinMaxBuildBytes { get; set; } = 1L * 1024 * 1024 * 1024;

    /// <summary>
    /// Weight per byte shipped over the network in the planner's network cost model; 0 disables
    /// network costing. Must be &gt;= 0. Default 0.01. Maps to <c>CamusDBOptions.NetWeight</c>.
    /// </summary>
    public double NetWeight { get; set; } = 0.01;

    /// <summary>
    /// Slot-backed (lazy) query decode; <c>false</c> is the eager kill-switch / A/B baseline.
    /// Default true. Maps to <c>CamusDBOptions.SlotBackedDecode</c>.
    /// </summary>
    public bool SlotBackedDecode { get; set; } = true;

    /// <summary>
    /// Borrowed (zero-copy) decode policy: <c>adaptive</c>, <c>force_eager</c>, or
    /// <c>force_borrowed</c>. Default <c>adaptive</c>. Maps to <c>CamusDBOptions.BorrowedDecode</c>.
    /// </summary>
    public string BorrowedDecode { get; set; } = "adaptive";

    /// <summary>
    /// Upper bound on a single spill-run record's declared payload length, in bytes, checked before
    /// the reader allocates for it. Must be &gt; 0. Default 268 435 456 (256 MiB). Maps to
    /// <c>CamusDBOptions.SpillMaxFrameBytes</c>.
    /// </summary>
    public int SpillMaxFrameBytes { get; set; } = 256 * 1024 * 1024;

    /// <summary>
    /// Limit on the total bytes of all live spill files on this node. A spill write that would pass
    /// it fails its statement with CADB0549. &lt;= 0 removes the limit (the <c>min_free_disk_bytes</c>
    /// floor still applies). Default 8 589 934 592 (8 GiB). Maps to
    /// <c>CamusDBOptions.SpillMaxTotalBytes</c>.
    /// </summary>
    public long SpillMaxTotalBytes { get; set; } = 8L * 1024 * 1024 * 1024;

    /// <summary>
    /// Default read-set validation when a transaction omits one: <c>none</c> or
    /// <c>track_and_validate</c>. Default <c>none</c>. Maps to
    /// <c>CamusDBOptions.DefaultReadValidation</c>.
    /// </summary>
    public string DefaultReadValidation { get; set; } = "none";

    /// <summary>
    /// Default commit-decision durability when a transaction omits one: <c>best_effort</c> or
    /// <c>durable</c>. Default <c>best_effort</c>. Maps to
    /// <c>CamusDBOptions.DefaultDecisionDurability</c>.
    /// </summary>
    public string DefaultDecisionDurability { get; set; } = "best_effort";

    /// <summary>
    /// PBKDF2-HMAC-SHA256 iteration count for hashing user passwords. The value in force is stored
    /// with each credential, so raising it later never invalidates existing hashes. Must be &gt;= 1.
    /// Default 600 000 (OWASP's floor). Maps to <c>CamusDBOptions.PasswordHashIterations</c>.
    /// </summary>
    public int PasswordHashIterations { get; set; } = 600_000;

    /// <summary>
    /// Concurrent password-verification (PBKDF2) operations allowed across all logins. Must be
    /// &gt;= 1. Default 8. Maps to <c>CamusDBOptions.LoginKdfMaxConcurrency</c>.
    /// </summary>
    public int LoginKdfMaxConcurrency { get; set; } = 8;

    /// <summary>
    /// Login attempts per normalized account per rolling minute before rejection. Must be &gt;= 1.
    /// Default 20. Maps to <c>CamusDBOptions.LoginMaxAttemptsPerMinute</c>.
    /// </summary>
    public int LoginMaxAttemptsPerMinute { get; set; } = 20;

    /// <summary>
    /// Login attempts from one source address per rolling minute, counted across every account that
    /// source names. Must be &gt;= 1. Default 200. Maps to
    /// <c>CamusDBOptions.LoginMaxAttemptsPerSourcePerMinute</c>.
    ///
    /// <para>Set it well above <c>login_max_attempts_per_minute</c>: several legitimate users can
    /// share one address behind a proxy or a NAT gateway. This ceiling stops a flood; the per-account
    /// one stops a brute-force attempt.</para>
    /// </summary>
    public int LoginMaxAttemptsPerSourcePerMinute { get; set; } = 200;

    /// <summary>
    /// Upper bound on the login rate-limiter's tracked keys, applied separately to the per-source and
    /// per-(account, source) counters. Must be &gt;= 1. Default 100 000. Maps to
    /// <c>CamusDBOptions.LoginRateLimitMaxEntries</c>.
    /// </summary>
    public int LoginRateLimitMaxEntries { get; set; } = 100_000;

    /// <summary>
    /// How often the background sweep deletes expired session records, in milliseconds. Default
    /// 300 000 (five minutes); <c>&lt;= 0</c> switches the sweep off. Maps to
    /// <c>CamusDBOptions.SessionReaperIntervalMs</c>.
    /// </summary>
    public int SessionReaperIntervalMs { get; set; } = 300_000;

    /// <summary>
    /// How long an expired session record is kept before the sweep deletes it, in milliseconds, so a
    /// live stream can still tell an expired session from a revoked one. Must be &gt;= 0. Default
    /// 300 000 (five minutes). Maps to <c>CamusDBOptions.ExpiredSessionRetentionMs</c>.
    /// </summary>
    public int ExpiredSessionRetentionMs { get; set; } = 300_000;

    /// <summary>
    /// Whether SQL responses carry advisory routing metadata for clients that negotiated it.
    /// Default <c>true</c>. Maps to <c>CamusDBOptions.SqlRoutingAdviceEnabled</c>.
    /// </summary>
    public bool SqlRoutingAdviceEnabled { get; set; } = true;

    /// <summary>
    /// Maximum advertised age of routing advice, in milliseconds. Must be between 1 and 600 000.
    /// Default 5 000. Maps to <c>CamusDBOptions.SqlRoutingAdviceTtlMs</c>.
    /// </summary>
    public int SqlRoutingAdviceTtlMs { get; set; } = 5_000;

    /// <summary>
    /// Maximum staleness, in milliseconds, of a per-node authorization cache hit; 0 forces an
    /// authoritative lookup on every request. Must be &gt;= 0. Default 1 000. Maps to
    /// <c>CamusDBOptions.AuthenticationCacheTtl</c>.
    /// </summary>
    public long AuthenticationCacheTtl { get; set; } = 1_000;

    /// <summary>
    /// Upper bound on the per-node authenticated-principal cache size. Must be &gt;= 1.
    /// Default 10 000. Maps to <c>CamusDBOptions.AuthenticationCacheMaxEntries</c>.
    /// </summary>
    public int AuthenticationCacheMaxEntries { get; set; } = 10_000;

    /// <summary>
    /// Absolute access-token lifetime, in milliseconds. Must be &gt; 0. Default 900 000 (15 min).
    /// Maps to <c>CamusDBOptions.AccessTokenTtl</c>.
    /// </summary>
    public long AccessTokenTtl { get; set; } = 15 * 60 * 1000;

    /// <summary>Allow-listed Kahuna engine tunables for cluster and standalone nodes.</summary>
    public KahunaOptionsConfig Kahuna { get; set; } = new();

    /// <summary>Opt-in observability settings; effective in both standalone and cluster mode when enabled.</summary>
    public DiagnosticsConfig Diagnostics { get; set; } = new();

    // ──────────────────────────────────────────────────────────────────────────
    // Point-read row-id cache
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>Lets a primary-key point lookup remember the row id it resolved to and skip the index read next time. Default: true. Maps to <c>CamusDBOptions.PointReadRowIdCacheEnabled</c>.</summary>
    public bool PointReadRowIdCacheEnabled { get; set; } = true;

    /// <summary>Maximum remembered key → row-id mappings per table. Default: 1 000 000. Maps to <c>CamusDBOptions.PointReadRowIdCacheMaxEntries</c>.</summary>
    public int PointReadRowIdCacheMaxEntries { get; set; } = 1_000_000;

    // ──────────────────────────────────────────────────────────────────────────
    // Query result cache
    // ──────────────────────────────────────────────────────────────────────────

    /// <summary>Enables the per-node in-memory query result cache. Default: true. Maps to <c>CamusDBOptions.QueryResultCacheEnabled</c>.</summary>
    public bool QueryResultCacheEnabled { get; set; } = true;

    /// <summary>Default TTL in milliseconds for cache entries without a per-hint override. Default: 5 000 ms. Maps to <c>CamusDBOptions.QueryResultCacheDefaultTtlMs</c>.</summary>
    public int QueryResultCacheDefaultTtlMs { get; set; } = 5_000;

    /// <summary>Maximum entries held by the cache (LRU eviction when exceeded). Default: 1 024. Maps to <c>CamusDBOptions.QueryResultCacheMaxEntries</c>.</summary>
    public int QueryResultCacheMaxEntries { get; set; } = 1_024;

    /// <summary>Maximum total bytes across all cached entries. Default: 64 MiB. Maps to <c>CamusDBOptions.QueryResultCacheMaxBytes</c>.</summary>
    public long QueryResultCacheMaxBytes { get; set; } = 64 * 1024 * 1024;

    /// <summary>Maximum bytes for a single cache entry; oversized results are bypassed. Default: 1 MiB. Maps to <c>CamusDBOptions.QueryResultCacheMaxEntryBytes</c>.</summary>
    public long QueryResultCacheMaxEntryBytes { get; set; } = 1 * 1024 * 1024;

    /// <summary>Maximum rows in a single cache entry; oversized results are bypassed. Default: 10 000. Maps to <c>CamusDBOptions.QueryResultCacheMaxEntryRows</c>.</summary>
    public int QueryResultCacheMaxEntryRows { get; set; } = 10_000;

    /// <summary>Maximum combined dep facts (range + point + schema) per entry before bypass. Default: 4 096. Maps to <c>CamusDBOptions.QueryResultCacheMaxDeps</c>.</summary>
    public int QueryResultCacheMaxDeps { get; set; } = 4_096;

    /// <summary>Maximum row keys per entry. At the limit the row range of the table takes their place, and a strict entry is not stored. Default: 2 048. Maps to <c>CamusDBOptions.QueryResultCacheMaxPointDeps</c>.</summary>
    public int QueryResultCacheMaxPointDeps { get; set; } = 2_048;

    /// <summary>Maximum range deps per entry before promotion or bypass. Default: 256. Maps to <c>CamusDBOptions.QueryResultCacheMaxRanges</c>.</summary>
    public int QueryResultCacheMaxRanges { get; set; } = 256;

    /// <summary>
    /// How long a cached query waits for one run of the same query, in milliseconds; 4 times that in total. Default: 250 ms.
    /// Property spelling is deliberately <c>Singleflight</c> (one word) so the underscored YAML key
    /// binds as <c>query_result_cache_singleflight_wait_ms</c> — the documented key — rather than
    /// <c>..._single_flight_...</c>. Maps to <c>CamusDBOptions.QueryResultCacheSingleFlightWaitMs</c>.
    /// </summary>
    public int QueryResultCacheSingleflightWaitMs { get; set; } = 250;

    /// <summary>Max keys that the check of one strict entry reads, where an index read that finds nothing counts as one; a query above it runs with no cache. Default: 10 000. Maps to <c>CamusDBOptions.QueryResultCacheStrictValidationMaxKeys</c>.</summary>
    public int QueryResultCacheStrictValidationMaxKeys { get; set; } = 10_000;

    /// <summary>Background sweep interval in milliseconds for TTL expiry. Default: 10 000 ms. Maps to <c>CamusDBOptions.QueryResultCacheSweepIntervalMs</c>.</summary>
    public int QueryResultCacheSweepIntervalMs { get; set; } = 10_000;

    /// <summary>Whether a write of another node evicts cached results in cluster mode. Default: true. Maps to <c>CamusDBOptions.QueryResultCacheClusterEvictionEnabled</c>.</summary>
    public bool QueryResultCacheClusterEvictionEnabled { get; set; } = true;

    /// <summary>How long, in milliseconds, a cache watch stays open with no cached result that needs it. Default: 60 000 ms. Maps to <c>CamusDBOptions.QueryResultCacheWatchIdleCloseMs</c>.</summary>
    public int QueryResultCacheWatchIdleCloseMs { get; set; } = 60_000;

    /// <summary>How long, in milliseconds, a cached query waits for the watch of its table. Default: 1 000 ms. Maps to <c>CamusDBOptions.QueryResultCacheWatchOpenTimeoutMs</c>.</summary>
    public int QueryResultCacheWatchOpenTimeoutMs { get; set; } = 1_000;

    public bool IsClusterMode => Mode == "cluster" || Peers.Count > 0;

    /// <summary>Parses <see cref="DefaultIsolationLevel"/> to the engine enum.</summary>
    public CamusIsolationLevel ParseDefaultIsolationLevel()
    {
        return DefaultIsolationLevel switch
        {
            "serializable" => CamusIsolationLevel.Serializable,
            "read_committed" => CamusIsolationLevel.ReadCommitted,
            _ => throw Invalid(
                "'default_isolation_level' must be 'serializable' or 'read_committed', got '" +
                DefaultIsolationLevel + "'"),
        };
    }

    /// <summary>Parses <see cref="DefaultTransactionLocking"/> to the Kahuna enum.</summary>
    public KeyValueTransactionLocking ParseDefaultTransactionLocking()
    {
        return DefaultTransactionLocking switch
        {
            "pessimistic" => KeyValueTransactionLocking.Pessimistic,
            "optimistic" => KeyValueTransactionLocking.Optimistic,
            _ => throw Invalid(
                "'default_transaction_locking' must be 'pessimistic' or 'optimistic', got '" +
                DefaultTransactionLocking + "'"),
        };
    }

    /// <summary>Parses <see cref="DefaultTransactionPriority"/> to the Kahuna enum.</summary>
    public TransactionPriority ParseDefaultTransactionPriority()
    {
        return DefaultTransactionPriority switch
        {
            "background" => TransactionPriority.Background,
            "low" => TransactionPriority.Low,
            "normal" => TransactionPriority.Normal,
            "high" => TransactionPriority.High,
            "critical" => TransactionPriority.Critical,
            _ => throw Invalid(
                "'default_transaction_priority' must be one of 'background', 'low', 'normal', 'high', " +
                "'critical', got '" + DefaultTransactionPriority + "'"),
        };
    }

    /// <summary>Parses <see cref="BorrowedDecode"/> to the engine enum.</summary>
    public BorrowedDecodePolicy ParseBorrowedDecode()
    {
        return BorrowedDecode switch
        {
            "adaptive" => BorrowedDecodePolicy.Adaptive,
            "force_eager" => BorrowedDecodePolicy.ForceEager,
            "force_borrowed" => BorrowedDecodePolicy.ForceBorrowed,
            _ => throw Invalid(
                "'borrowed_decode' must be 'adaptive', 'force_eager' or 'force_borrowed', got '" +
                BorrowedDecode + "'"),
        };
    }

    /// <summary>
    /// Parses <see cref="MemoryProfile"/> to the engine enum. Spelled out here rather than parsed with
    /// <c>Enum.TryParse</c> so an unknown value names the two accepted tokens instead of listing CLR
    /// member names an operator would then have to guess the casing of.
    /// </summary>
    public Config.MemoryProfile ParseMemoryProfile()
    {
        return MemoryProfile switch
        {
            "prod" => Config.MemoryProfile.Prod,
            "dev" => Config.MemoryProfile.Dev,
            _ => throw Invalid(
                "'memory_profile' must be 'prod' or 'dev', got '" + MemoryProfile + "'"),
        };
    }

    /// <summary>Parses <see cref="DefaultReadValidation"/> to the Kahuna enum.</summary>
    public ReadValidation ParseDefaultReadValidation()
    {
        return DefaultReadValidation switch
        {
            "none" => ReadValidation.None,
            "track_and_validate" => ReadValidation.TrackAndValidate,
            _ => throw Invalid(
                "'default_read_validation' must be 'none' or 'track_and_validate', got '" +
                DefaultReadValidation + "'"),
        };
    }

    /// <summary>Parses <see cref="DefaultDecisionDurability"/> to the Kahuna enum.</summary>
    public DecisionDurability ParseDefaultDecisionDurability()
    {
        return DefaultDecisionDurability switch
        {
            "best_effort" => DecisionDurability.BestEffort,
            "durable" => DecisionDurability.Durable,
            _ => throw Invalid(
                "'default_decision_durability' must be 'best_effort' or 'durable', got '" +
                DefaultDecisionDurability + "'"),
        };
    }

    /// <summary>
    /// Validates the configuration, throwing <see cref="CamusDBException"/> with
    /// <see cref="CamusDBErrorCodes.InvalidConfig"/> on the first problem found.
    /// Called by <c>ConfigReader.Read</c> so a malformed config fails fast at startup
    /// rather than producing confusing behaviour later (e.g. a zero ack timeout that
    /// makes the two-version gate give up instantly).
    /// </summary>
    public void Validate()
    {
        if (Mode is not ("standalone" or "cluster"))
            throw Invalid($"'mode' must be 'standalone' or 'cluster', got '{Mode}'");

        if (RaftPort is <= 0 or > 65535)
            throw Invalid($"'raft_port' must be in 1..65535, got {RaftPort}");

        if (InitialPartitions < 1)
            throw Invalid($"'initial_partitions' must be >= 1, got {InitialPartitions}");

        if (SchemaAckWaitTimeoutMs <= 0)
            throw Invalid(
                $"'schema_ack_wait_timeout_ms' must be > 0, got {SchemaAckWaitTimeoutMs}");

        if (SchemaAckLiveNodeLeaseMs is not (-1 or > 0))
            throw Invalid(
                "'schema_ack_live_node_lease_ms' must be > 0 or -1 (infinite), got " +
                SchemaAckLiveNodeLeaseMs);

        if (StatsFlushIntervalMs < -1)
            throw Invalid(
                "'stats_flush_interval_ms' must be >= 0 (interval), 0 (immediate), or -1 " +
                $"(disabled), got {StatsFlushIntervalMs}");

        if (StatsRefreshIntervalMs < 0)
            throw Invalid(
                "'stats_refresh_interval_ms' must be > 0 (interval) or 0 (disabled), got " +
                StatsRefreshIntervalMs);

        if (EditionMinDeadlineMs <= 0)
            throw Invalid($"'edition_min_deadline_ms' must be > 0, got {EditionMinDeadlineMs}");

        if (EditionMaxDeadlineMs < EditionMinDeadlineMs)
            throw Invalid($"'edition_max_deadline_ms' ({EditionMaxDeadlineMs}) must be >= 'edition_min_deadline_ms' ({EditionMinDeadlineMs})");

        if (TransactionalDdlResolveAfterMs < 0)
            throw Invalid($"'transactional_ddl_resolve_after_ms' must be >= 0 (0 = resolve at the next run), got {TransactionalDdlResolveAfterMs}");

        if (StatsAnalyzeSampleRows < 0)
            throw Invalid($"'stats_analyze_sample_rows' must be >= 0 (0 = hold every value), got {StatsAnalyzeSampleRows}");

        if (StatsHistogramBuckets < 1)
            throw Invalid($"'stats_histogram_buckets' must be >= 1, got {StatsHistogramBuckets}");

        if (StatsTopValues < 0)
            throw Invalid($"'stats_top_values' must be >= 0 (0 = no most-common-value list), got {StatsTopValues}");

        if (StatsAnalyzeMaxColumns < 0)
            throw Invalid($"'stats_analyze_max_columns' must be >= 0 (0 = indexed leading columns only), got {StatsAnalyzeMaxColumns}");

        if (StatsPlanTimeLookupMaxRows < 0)
            throw Invalid($"'stats_plan_time_lookup_max_rows' must be >= 0 (0 = no plan-time lookup), got {StatsPlanTimeLookupMaxRows}");

        if (AutoAnalyzeFractionStaleRows < 0)
            throw Invalid($"'auto_analyze_fraction_stale_rows' must be >= 0, got {AutoAnalyzeFractionStaleRows}");

        if (AutoAnalyzeMinStaleRows < 0)
            throw Invalid($"'auto_analyze_min_stale_rows' must be >= 0, got {AutoAnalyzeMinStaleRows}");

        if (AutoAnalyzeMaxConcurrent < 1)
            throw Invalid($"'auto_analyze_max_concurrent' must be >= 1, got {AutoAnalyzeMaxConcurrent}");

        if (AutoAnalyzeHistogramSampleRows < 1)
            throw Invalid($"'auto_analyze_histogram_sample_rows' must be >= 1, got {AutoAnalyzeHistogramSampleRows}");

        if (AutoAnalyzeHllPrecision is < 4 or > 16)
            throw Invalid($"'auto_analyze_hll_precision' must be in 4..16, got {AutoAnalyzeHllPrecision}");

        if (AutoAnalyzeOwnershipCheckRows < 1)
            throw Invalid($"'auto_analyze_ownership_check_rows' must be >= 1, got {AutoAnalyzeOwnershipCheckRows}");

        if (TtlDefaultSelectBatchSize < 1)
            throw Invalid($"'ttl_default_select_batch_size' must be >= 1, got {TtlDefaultSelectBatchSize}");

        if (TtlDefaultDeleteBatchSize < 1)
            throw Invalid($"'ttl_default_delete_batch_size' must be >= 1, got {TtlDefaultDeleteBatchSize}");

        if (TtlDefaultSelectRateLimit < 0)
            throw Invalid(
                $"'ttl_default_select_rate_limit' must be >= 0 (0 = unlimited), got {TtlDefaultSelectRateLimit}");

        if (TtlDefaultDeleteRateLimit < 0)
            throw Invalid(
                $"'ttl_default_delete_rate_limit' must be >= 0 (0 = unlimited), got {TtlDefaultDeleteRateLimit}");

        if (TtlSpansPerTable < 1)
            throw Invalid($"'ttl_spans_per_table' must be >= 1, got {TtlSpansPerTable}");

        if (TtlMaxConcurrentSpansPerNode < 1)
            throw Invalid($"'ttl_max_concurrent_spans_per_node' must be >= 1, got {TtlMaxConcurrentSpansPerNode}");

        if (TtlSpanLeaseMs < 1)
            throw Invalid($"'ttl_span_lease_ms' must be >= 1, got {TtlSpanLeaseMs}");

        if (TtlSpanLeaseRenewIntervalMs < 1)
            throw Invalid($"'ttl_span_lease_renew_interval_ms' must be >= 1, got {TtlSpanLeaseRenewIntervalMs}");

        // A renew interval at or above the lease lets a live owner's lease lapse under it: the span
        // becomes reclaimable while its owner is still deleting, and two workers process it at once.
        if (TtlSpanLeaseRenewIntervalMs >= TtlSpanLeaseMs)
            throw Invalid(
                $"'ttl_span_lease_renew_interval_ms' ({TtlSpanLeaseRenewIntervalMs}) must be < " +
                $"'ttl_span_lease_ms' ({TtlSpanLeaseMs})");

        if (!Catalogs.Models.TtlCron.IsSupported(TtlDefaultJobCron))
            throw Invalid(
                $"'ttl_default_job_cron' must be one of {Catalogs.Models.TtlCron.SupportedForMessage}, " +
                $"got '{TtlDefaultJobCron}'");

        // The renewer's minimum tick is 1 second (it renews every lease/3, never faster than once a
        // second). A lease that is not comfortably above that tick lapses between sweeps, and a
        // lapsed hold permanently fails the branch closed — refuse the configuration instead.
        if (BranchSnapshotHoldLeaseMs < 5000)
            throw Invalid($"'branch_snapshot_hold_lease_ms' must be >= 5000 (the renewer ticks at most once a second and needs a wide margin inside the lease), got {BranchSnapshotHoldLeaseMs}");

        // Same floor as the branch hold, for the same reason: the refresh renews every lease/3 and
        // fails closed once renewal stops being confirmed, so a lease near the renewal tick would
        // abort rebuilds that were never actually stalled.
        if (MaterializedViewRefreshHoldLeaseMs < 5000)
            throw Invalid($"'materialized_view_refresh_hold_lease_ms' must be >= 5000 (the hold is renewed every lease/3 and needs a wide margin inside the lease), got {MaterializedViewRefreshHoldLeaseMs}");

        if (SqlParserCacheTtlSeconds < 0)
            throw Invalid(
                $"'sql_parser_cache_ttl_seconds' must be >= 0 (0 = disabled), got {SqlParserCacheTtlSeconds}");

        if (SqlParserCacheMaxEntries < 0)
            throw Invalid(
                $"'sql_parser_cache_max_entries' must be >= 0 (0 = unbounded), got {SqlParserCacheMaxEntries}");

        if (SqlParserCacheSweepSeconds <= 0)
            throw Invalid(
                $"'sql_parser_cache_sweep_seconds' must be > 0, got {SqlParserCacheSweepSeconds}");

        if (SqlParserCacheMaxBytes < 0)
            throw Invalid(
                $"'sql_parser_cache_max_bytes' must be >= 0 (0 = unbounded), got {SqlParserCacheMaxBytes}");

        if (RegexMatchTimeoutMs <= 0)
            throw Invalid(
                $"'regex_match_timeout_ms' must be > 0, got {RegexMatchTimeoutMs}");

        if (InlineFunctionSourceLimitBytes <= 0)
            throw Invalid(
                $"'inline_function_source_limit_bytes' must be > 0, got {InlineFunctionSourceLimitBytes}");

        if (InlineFunctionCompileTimeoutMs <= 0)
            throw Invalid(
                $"'inline_function_compile_timeout_ms' must be > 0, got {InlineFunctionCompileTimeoutMs}");

        if (InlineFunctionCompileConcurrency <= 0)
            throw Invalid(
                $"'inline_function_compile_concurrency' must be > 0, got {InlineFunctionCompileConcurrency}");


        if (RegexCacheMaxEntries < 0)
            throw Invalid(
                $"'regex_cache_max_entries' must be >= 0 (0 = no caching), got {RegexCacheMaxEntries}");

        if (HttpPort is <= 0 or > 65535)
            throw Invalid($"'http_port' must be in 1..65535, got {HttpPort}");

        if (HttpsPort is <= 0 or > 65535)
            throw Invalid($"'https_port' must be in 1..65535, got {HttpsPort}");

        if (GrpcPort is <= 0 or > 65535)
            throw Invalid($"'grpc_port' must be in 1..65535, got {GrpcPort}");

        if (RaftNodeId <= 0)
            throw Invalid($"'raft_node_id' must be > 0, got {RaftNodeId}");

        if (DefaultIsolationLevel is not ("serializable" or "read_committed"))
            throw Invalid(
                "'default_isolation_level' must be 'serializable' or 'read_committed', got '" +
                DefaultIsolationLevel + "'");

        if (DefaultTransactionLocking is not ("pessimistic" or "optimistic"))
            throw Invalid(
                "'default_transaction_locking' must be 'pessimistic' or 'optimistic', got '" +
                DefaultTransactionLocking + "'");

        if (DefaultTransactionPriority is not ("background" or "low" or "normal" or "high" or "critical"))
            throw Invalid(
                "'default_transaction_priority' must be one of 'background', 'low', 'normal', 'high', " +
                "'critical', got '" + DefaultTransactionPriority + "'");

        if (TransactionAdmissionWaitMs < 0)
            throw Invalid(
                "'transaction_admission_wait_ms' must be >= 0 (0 leaves the node default in force), got " +
                TransactionAdmissionWaitMs);

        // Renewals run every quarter of the lease, and the session node checks it every 5 s at most, so a
        // lease below one second renews many times a second and still reaps no sooner.
        if (TransactionClientLeaseMs != 0 && TransactionClientLeaseMs < 1_000)
            throw Invalid(
                "'transaction_client_lease_ms' must be 0 (off) or at least 1000, got " + TransactionClientLeaseMs);

        if (LockEscalationThreshold <= 0)
            throw Invalid($"'lock_escalation_threshold' must be > 0, got {LockEscalationThreshold}");

        if (OptimisticIntentWaitMs < 0)
            throw Invalid($"'optimistic_intent_wait_ms' must be >= 0, got {OptimisticIntentWaitMs}");
        if (LockWaitDeadlineMs <= 0)
            throw Invalid($"'lock_wait_deadline_ms' must be > 0, got {LockWaitDeadlineMs}");

        if (ReplicationWaitDeadlineMs <= 0)
            throw Invalid($"'replication_wait_deadline_ms' must be > 0, got {ReplicationWaitDeadlineMs}");

        if (TransactionReaperIntervalMs <= 0)
            throw Invalid($"'transaction_reaper_interval_ms' must be > 0, got {TransactionReaperIntervalMs}");

        // Releasing a transaction's holdings from the client-side key mirror is only sound once no live
        // session can still own them, and a session may live for the whole serializable lifetime. An
        // explicit age below that lifetime could strip a running transaction of its locks after a
        // finalize was merely mis-routed during a leader change, so reject it rather than let the two
        // knobs disagree. 0 (derive) and a negative value (disable) are exempt: neither claims an age.
        if (AbandonedTransactionReleaseAfterMs > 0
            && MaxSerializableTransactionLifetimeMs > 0
            && AbandonedTransactionReleaseAfterMs < MaxSerializableTransactionLifetimeMs)
            throw Invalid(
                $"'abandoned_transaction_release_after_ms' ({AbandonedTransactionReleaseAfterMs}) must be >= " +
                $"'max_serializable_transaction_lifetime_ms' ({MaxSerializableTransactionLifetimeMs}); " +
                "a smaller age could release the holdings of a transaction that is still running");

        // Prepared-statement knobs. The sweep interval must be positive: the reaper would otherwise
        // have to invent a value, and a typo like -1 would silently become a scan loop rather than the
        // startup error it is. Caps and budgets use 0 for "unbounded", so a negative value is a typo
        // that would read as unbounded and silently disable the limit the operator meant to set.
        if (PreparedStatementSweepIntervalMs <= 0)
            throw Invalid($"'prepared_statement_sweep_interval_ms' must be > 0, got {PreparedStatementSweepIntervalMs}");

        if (GrpcMaxPreparedStatementsPerStream < 0)
            throw Invalid($"'grpc_max_prepared_statements_per_stream' must be >= 0 (0 = unbounded), got {GrpcMaxPreparedStatementsPerStream}");

        if (RestMaxPreparedStatementsPerPrincipal < 0)
            throw Invalid($"'rest_max_prepared_statements_per_principal' must be >= 0 (0 = unbounded), got {RestMaxPreparedStatementsPerPrincipal}");

        if (RestMaxPreparedStatements < 0)
            throw Invalid($"'rest_max_prepared_statements' must be >= 0 (0 = unbounded), got {RestMaxPreparedStatements}");

        if (MaxPreparedStatementBytes < 0)
            throw Invalid($"'max_prepared_statement_bytes' must be >= 0 (0 = unlimited), got {MaxPreparedStatementBytes}");

        if (RestMaxPreparedStatementBytes < 0)
            throw Invalid($"'rest_max_prepared_statement_bytes' must be >= 0 (0 = unlimited), got {RestMaxPreparedStatementBytes}");

        if (RestMaxPreparedStatementBytesPerPrincipal < 0)
            throw Invalid($"'rest_max_prepared_statement_bytes_per_principal' must be >= 0 (0 = unlimited), got {RestMaxPreparedStatementBytesPerPrincipal}");

        if (GrpcMaxPreparedStatementBytesPerStream < 0)
            throw Invalid($"'grpc_max_prepared_statement_bytes_per_stream' must be >= 0 (0 = unlimited), got {GrpcMaxPreparedStatementBytesPerStream}");

        if (SpillThresholdRows <= 0)
            throw Invalid($"'spill_threshold_rows' must be > 0, got {SpillThresholdRows}");

        if (SpillMergeFanIn <= 0)
            throw Invalid($"'spill_merge_fan_in' must be > 0, got {SpillMergeFanIn}");

        if (SpillMaxFrameBytes <= 0)
            throw Invalid($"'spill_max_frame_bytes' must be > 0, got {SpillMaxFrameBytes}");

        if (FenceLeaseMs <= 0)
            throw Invalid($"'fence_lease_ms' must be > 0, got {FenceLeaseMs}");

        if (FenceLeaseRenewIntervalMs <= 0)
            throw Invalid($"'fence_lease_renew_interval_ms' must be > 0, got {FenceLeaseRenewIntervalMs}");

        // A renew interval at or above the lease lets a live fence holder's lease lapse under it: the
        // drop-intent fence frees while its owner is still purging, and a concurrent RELINK/GC can act
        // on an id whose keyspace is mid-destruction.
        if (FenceLeaseRenewIntervalMs >= FenceLeaseMs)
            throw Invalid(
                $"'fence_lease_renew_interval_ms' ({FenceLeaseRenewIntervalMs}) must be < " +
                $"'fence_lease_ms' ({FenceLeaseMs})");

        if (RegistryGenerationLeaseMs < 0)
            throw Invalid($"'registry_generation_lease_ms' must be >= 0, got {RegistryGenerationLeaseMs}");

        if (KeyspacePurgeBatchSize < 1)
            throw Invalid($"'keyspace_purge_batch_size' must be >= 1, got {KeyspacePurgeBatchSize}");

        if (IndexScanFetchBatchSize < 1)
            throw Invalid($"'index_scan_fetch_batch_size' must be >= 1, got {IndexScanFetchBatchSize}");

        if (MaxQueryParallelism < 1)
            throw Invalid($"'max_query_parallelism' must be >= 1, got {MaxQueryParallelism}");

        if (BroadcastJoinMaxBuildRows < 0)
            throw Invalid($"'broadcast_join_max_build_rows' must be >= 0 (0 disables broadcast joins), got {BroadcastJoinMaxBuildRows}");

        if (HashJoinMaxBuildRows < 1)
            throw Invalid($"'hash_join_max_build_rows' must be >= 1, got {HashJoinMaxBuildRows}");

        if (NetWeight < 0)
            throw Invalid($"'net_weight' must be >= 0 (0 disables network costing), got {NetWeight}");

        if (PasswordHashIterations < 1)
            throw Invalid($"'password_hash_iterations' must be >= 1, got {PasswordHashIterations}");

        if (LoginKdfMaxConcurrency < 1)
            throw Invalid($"'login_kdf_max_concurrency' must be >= 1, got {LoginKdfMaxConcurrency}");

        if (LoginMaxAttemptsPerMinute < 1)
            throw Invalid($"'login_max_attempts_per_minute' must be >= 1, got {LoginMaxAttemptsPerMinute}");

        if (LoginMaxAttemptsPerSourcePerMinute < 1)
            throw Invalid(
                $"'login_max_attempts_per_source_per_minute' must be >= 1, got {LoginMaxAttemptsPerSourcePerMinute}");

        if (LoginRateLimitMaxEntries < 1)
            throw Invalid($"'login_rate_limit_max_entries' must be >= 1, got {LoginRateLimitMaxEntries}");

        if (SqlRoutingAdviceTtlMs is < 1 or > 600_000)
            throw Invalid($"'sql_routing_advice_ttl_ms' must be between 1 and 600000, got {SqlRoutingAdviceTtlMs}");

        if (AuthenticationCacheTtl < 0)
            throw Invalid(
                "'authentication_cache_ttl' must be >= 0 ms (0 = authoritative lookup on every request), got " +
                AuthenticationCacheTtl);

        if (AuthenticationCacheMaxEntries < 1)
            throw Invalid($"'authentication_cache_max_entries' must be >= 1, got {AuthenticationCacheMaxEntries}");

        if (ExpiredSessionRetentionMs < 0)
            throw Invalid($"'expired_session_retention_ms' must be >= 0 ms, got {ExpiredSessionRetentionMs}");

        if (AccessTokenTtl <= 0)
            throw Invalid($"'access_token_ttl' must be > 0 ms, got {AccessTokenTtl}");

        if (SlowQueryLogThresholdMs < 0)
            throw Invalid(
                "'slow_query_log_threshold_ms' must be >= 0 ms (0 = record every statement), got " +
                SlowQueryLogThresholdMs);

        if (SlowQueryLogMaxEntries < 1)
            throw Invalid($"'slow_query_log_max_entries' must be >= 1, got {SlowQueryLogMaxEntries}");

        if (SlowQueryLogMaxSqlLength < 1)
            throw Invalid($"'slow_query_log_max_sql_length' must be >= 1, got {SlowQueryLogMaxSqlLength}");

        if (StatementStatsMaxShapes < 1)
            throw Invalid($"'statement_stats_max_shapes' must be >= 1, got {StatementStatsMaxShapes}");

        if (QueryActivityMaxSqlLength < 1)
            throw Invalid($"'query_activity_max_sql_length' must be >= 1, got {QueryActivityMaxSqlLength}");

        if (ClusterActivityPeerTimeoutMs < 1)
            throw Invalid($"'cluster_activity_peer_timeout_ms' must be >= 1 ms, got {ClusterActivityPeerTimeoutMs}");

        // Each refreshed row costs one mutation per index plus the row itself, so a chunk size at
        // or near the mutation cap fails on any indexed materialized view — and it fails mid-
        // refresh, at a distance from the setting that caused it. Require a 2x margin.
        if (MaxMutationsPerTransaction > 0 && (long)MaterializedViewRefreshChunkRows * 2 > MaxMutationsPerTransaction)
            throw Invalid(
                $"'materialized_view_refresh_chunk_rows' ({MaterializedViewRefreshChunkRows}) must be at most half of " +
                $"'max_mutations_per_transaction' ({MaxMutationsPerTransaction}); each refreshed row costs one mutation " +
                "per index, so a chunk near the cap fails on any indexed materialized view");

        if (LargeValueRewriteBatchRows <= 0)
            throw Invalid($"'large_value_rewrite_batch_rows' ({LargeValueRewriteBatchRows}) must be greater than zero");

        // A rewritten row costs its row key plus one mutation per out-of-line value, so a batch near the
        // mutation cap fails on the first wide row. Require the same 2x margin as a refresh chunk.
        if (MaxMutationsPerTransaction > 0 && (long)LargeValueRewriteBatchRows * 2 > MaxMutationsPerTransaction)
            throw Invalid(
                $"'large_value_rewrite_batch_rows' ({LargeValueRewriteBatchRows}) must be at most half of " +
                $"'max_mutations_per_transaction' ({MaxMutationsPerTransaction}); each rewritten row costs one mutation " +
                "per out-of-line value plus the row itself");

        // The storage layer sheds a participant write that ages past ~1 s in its pre-dispatch
        // queue and answers MustRetry; a finalize budget that cannot absorb at least two shed
        // rounds reports a recoverable in-doubt commit as an error. Non-positive disables retrying
        // and is exempt (an explicit single-attempt choice).
        const int StorageTransientSheddingThresholdMs = 1_000;
        if (TransactionFinalizeRetryBudgetMs > 0 && TransactionFinalizeRetryBudgetMs < StorageTransientSheddingThresholdMs * 2)
            throw Invalid(
                $"'transaction_finalize_retry_budget_ms' ({TransactionFinalizeRetryBudgetMs}) must be >= " +
                $"{StorageTransientSheddingThresholdMs * 2} ms (2x the storage layer's ~{StorageTransientSheddingThresholdMs} ms " +
                "transient-shedding threshold), or a single shed round consumes the whole budget; " +
                "set it <= 0 to disable retrying entirely");

        // The enum-valued strings validate by parsing, so file and statement reject the same
        // spellings for the same reason.
        ParseBorrowedDecode();
        ParseDefaultReadValidation();
        ParseDefaultDecisionDurability();
        ParseMemoryProfile();

        Kahuna.Validate();
        Diagnostics.Validate();

        // Compose the Kahuna session-timeout cap with the engine's serializable lifetime. The engine
        // starts every session with Timeout = MaxSerializableTransactionLifetimeMs and Kahuna clamps it
        // to the node's MaxTransactionTimeout. An explicit 'max_transaction_timeout_ms' below the
        // lifetime makes that lifetime unreachable (sessions are silently reaped early), so reject it
        // rather than let the two knobs disagree. When the cap is left unset the option builder derives
        // it from the lifetime, so there is nothing to check here.
        if (Kahuna.MaxTransactionTimeoutMs is int kahunaMaxTimeout
            && MaxSerializableTransactionLifetimeMs > 0
            && kahunaMaxTimeout < MaxSerializableTransactionLifetimeMs)
            throw Invalid(
                $"'kahuna.max_transaction_timeout_ms' ({kahunaMaxTimeout}) must be >= " +
                $"'max_serializable_transaction_lifetime_ms' ({MaxSerializableTransactionLifetimeMs}); " +
                "a smaller cap silently truncates the serializable transaction lifetime");

        // Cross-check the range-lock TTL against the coordinator's renewal cadence. The coordinator
        // renews a live session's range locks on its collection-interval tick (Kahuna's default is
        // 60 s), so the TTL must comfortably outlast one tick or a lock lapses before its first renewal
        // and a concurrent writer can slip into the scanned range. Require a 2x margin over the
        // effective interval. A non-positive TTL disables expiry (server-side renewal owns the lease),
        // so it is exempt.
        if (RangeLockExpiresMs > 0)
        {
            const int RangeLockRenewalMarginFactor = 2;
            int effectiveCollectionIntervalMs = Kahuna.CollectionIntervalMs ?? 60_000;
            long minSafeRangeLockTtl = (long)effectiveCollectionIntervalMs * RangeLockRenewalMarginFactor;

            if (RangeLockExpiresMs < minSafeRangeLockTtl)
                throw Invalid(
                    $"'range_lock_expires_ms' ({RangeLockExpiresMs}) must be >= {RangeLockRenewalMarginFactor}x the " +
                    $"effective Kahuna collection interval ({effectiveCollectionIntervalMs} ms => {minSafeRangeLockTtl} ms); " +
                    "the coordinator renews range locks on that tick, so a smaller TTL lapses before the first renewal " +
                    "(raise 'range_lock_expires_ms', lower 'kahuna.collection_interval_ms', or set the TTL <= 0 to disable expiry)");
        }

        // Forwarding endpoints: http_peers, when supplied, must be parallel to peers so
        // the raft-endpoint → HTTP base-URI map in Program.cs is unambiguous. An entry
        // count mismatch silently disables the explicit map and falls back to the
        // uniform-port heuristic, which is a misconfiguration we should surface here.
        if (HttpPeers.Count > 0 && HttpPeers.Count != Peers.Count)
            throw Invalid(
                $"'http_peers' has {HttpPeers.Count} entr{(HttpPeers.Count == 1 ? "y" : "ies")} " +
                $"but 'peers' has {Peers.Count}; they must be parallel (one http address per peer)");

        foreach (string peer in Peers)
            ValidateHostPort(peer, "peers");

        foreach (string httpPeer in HttpPeers)
            ValidateHostPort(httpPeer, "http_peers");

        // A joiner with no seeds has no cluster to join, and outside cluster mode there is no
        // external transport to join over — both describe a node that can never come up as asked,
        // so fail at config time where the key is named rather than at Raft startup.
        if (JoinExisting)
        {
            if (!IsClusterMode)
                throw Invalid("'join_existing' requires cluster mode ('mode: cluster')");

            if (Peers.Count == 0)
                throw Invalid("'join_existing' requires 'peers' to list at least one seed endpoint of the running cluster");
        }

        // Kahuna computes the closed timestamp of a partition from the commit admission lag, so without the
        // lag no follower read is possible and Kahuna refuses to start. Refused here to name the keys of this
        // file. Standalone nodes do not pass the setting on.
        if (FollowerReadsEnabled && IsClusterMode && (Kahuna.CommitAdmissionLagMs ?? 0) == 0)
            throw Invalid(
                "'follower_reads_enabled' requires 'kahuna.commit_admission_lag_ms' above 0, with the same value " +
                "on every node (5000 is the recommended value)");

        // A bootstrap seeds a node so that it can join, so it is meaningless without a join, and it
        // reads the backup chain from the catalog under backup_dir.
        if (PitrBootstrapFrom is not null)
        {
            if (!Guid.TryParse(PitrBootstrapFrom, out Guid leafBackupId) || leafBackupId == Guid.Empty)
                throw Invalid($"'pitr_bootstrap_from' must be a backup id (a non-empty GUID), got '{PitrBootstrapFrom}'");

            if (!JoinExisting)
                throw Invalid("'pitr_bootstrap_from' requires 'join_existing: true': the seeded node must join a running cluster");

            if (string.IsNullOrWhiteSpace(Kahuna.BackupDir))
                throw Invalid("'pitr_bootstrap_from' requires 'kahuna.backup_dir' to point at the backup catalog that holds the chain");
        }

        if (PitrBootstrapTargetTimeMs < 0)
            throw Invalid($"'pitr_bootstrap_target_time_ms' must be >= 0, got {PitrBootstrapTargetTimeMs}");

        if (PitrBootstrapTargetTimeMs != 0 && PitrBootstrapFrom is null)
            throw Invalid("'pitr_bootstrap_target_time_ms' is set but 'pitr_bootstrap_from' is not; it has no effect alone");

        // Mutual TLS needs a certificate to present and a CA to check peers against. Without either, the
        // node would start and then fail every peer handshake, which reads as a network fault.
        if (RaftMutualTlsEnabled && IsClusterMode)
        {
            if (string.IsNullOrWhiteSpace(RaftCertificate))
                throw Invalid(
                    "'raft_mutual_tls_enabled' requires 'raft_certificate': it is the certificate the Raft port " +
                    "serves and the client certificate this node presents to its peers");

            if (string.IsNullOrWhiteSpace(RaftPeerCa))
                throw Invalid(
                    "'raft_mutual_tls_enabled' requires 'raft_peer_ca': the PEM file with the CA that peer " +
                    "certificates must chain to");
        }
    }

    private static void ValidateHostPort(string value, string field)
    {
        if (string.IsNullOrWhiteSpace(value))
            throw Invalid($"'{field}' contains an empty entry");

        int colon = value.LastIndexOf(':');
        if (colon <= 0 || colon == value.Length - 1)
            throw Invalid($"'{field}' entry '{value}' must be in 'host:port' format");

        string portPart = value[(colon + 1)..];
        if (!int.TryParse(portPart, out int port) || port is <= 0 or > 65535)
            throw Invalid($"'{field}' entry '{value}' has an invalid port '{portPart}'");
    }

    private static CamusDBException Invalid(string message)
        => new(CamusDBErrorCodes.InvalidConfig, message);
}
