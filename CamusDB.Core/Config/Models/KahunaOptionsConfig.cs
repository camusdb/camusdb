
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Config.Models;

/// <summary>
/// Allow-listed Kahuna engine tunables surfaced through the <c>kahuna:</c> YAML section and
/// applied to <see cref="Kahuna.EmbeddedKahunaOptions"/> for both cluster and standalone nodes.
/// Unset fields keep the mode-specific CamusDB baseline. Both modes default to RocksDB for KV and WAL
/// (see <see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder"/>: standalone via
/// <see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder.StandaloneRocksDbBaseline"/>, cluster via
/// <see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder.ClusterBaseline"/> which adds election timeouts);
/// a <c>kahuna: { storage: sqlite, wal_storage: sqlite }</c> override restores the sqlite backend, and
/// <c>solarium</c> selects the Solarium engine (see <see cref="Storage"/>).
/// </summary>
public sealed class KahunaOptionsConfig
{
    internal static readonly HashSet<string> AllowedYamlKeys = new(StringComparer.OrdinalIgnoreCase)
    {
        "storage",
        "storage_revision",
        "wal_storage",
        "wal_revision",
        "wal_sync_writes",
        "wal_group_commit_linger_ms",
        "wal_single_fsync_commit",
        "wal_shard_write_buffer_size_mb",
        "wal_shard_min_write_buffer_number_to_merge",
        "wal_shard_max_write_buffer_number",
        "wal_shard_level0_file_num_compaction_trigger",
        "wal_shard_level0_slowdown_writes_trigger",
        "wal_shard_level0_stop_writes_trigger",
        "wal_shard_max_bytes_for_level_base_mb",
        "wal_shard_universal_compaction",
        "default_transaction_timeout_ms",
        "max_transaction_timeout_ms",
        "max_concurrent_sessions",
        "default_admission_wait_ms",
        "max_admission_wait_ms",
        "transaction_priority_reserved_slots",
        "transaction_priority_aging_threshold",
        "transaction_priority_max_queued",
        "locks_workers",
        "key_value_workers",
        "background_writer_workers",
        "read_io_threads",
        "write_io_threads",
        "start_election_timeout_ms",
        "end_election_timeout_ms",
        "start_election_timeout_increment_ms",
        "end_election_timeout_increment_ms",
        "heartbeat_interval_ms",
        "recent_heartbeat_ms",
        "voting_timeout_ms",
        "max_entries_per_actor",
        "max_bytes_per_actor",
        "cache_entry_ttl_ms",
        "cache_entries_to_remove",
        "collection_interval_ms",
        "compact_every_operations",
        "compact_number_entries",
        "max_entries_per_compaction",
        "rocksdb_shared_memory",
        "rocksdb_shared_memory_budget_mb",
        "rocksdb_shared_memtable_budget_mb",
        "rocksdb_direct_reads",
        "storage_compaction_rate_mbps",
        "storage_max_background_compactions",
        "solarium_environment",
        "raft_lost_acknowledged_entries_policy",
        "raft_snapshot_max_pending_bytes",
        "raft_snapshot_transfer_step_timeout_ms",
        "raft_max_clock_offset_ms",
        "key_value_write_max_in_flight_batches_per_partition",
        "key_value_write_linger_ms",
        "key_value_write_post_completion_hold_ms",
        "key_value_write_precise_wake",
        "key_value_write_fill_target_trigger",
        "key_value_write_max_batch_items",
        "backup_dir",
        "pitr_window_seconds",
        "base_snapshot_interval_seconds",
        "restore_root",
        "allow_unconfined_remote_restore",
        "backup_cluster_id",
        "backup_mac_key_file",
        "backup_retention_max_chains",
        "backup_retention_max_age_seconds",
        "backup_retention_max_bytes",
        "backup_gc_interval_seconds",
        "backup_restore_throttle_bytes_per_sec",
        "range_split_threshold",
        "range_split_min_range_size",
        "range_split_load_threshold",
        "range_split_load_min_queue_depth",
        "range_split_load_min_commit_wait_ms",
        "range_split_load_window_ms",
        "range_split_load_poll_interval_ms",
        "range_split_load_imbalance_max",
        "range_split_settle_window_ms",
        "range_split_indivisible_cooldown_ms",
        "range_move_settle_timeout_ms",
        "transaction_outcome_retention_ttl_ms",
        "transaction_outcome_retention_max",
        "one_phase_apply_time_validation",
        "durable_materialize_on_resolve",
        "durable_merge_adjacent_settles",
        "durable_one_phase_bundle_entry",
        "durable_staged_commit",
        "staged_base_fence_retention_ms",
        "commit_admission_lag_ms",
        "scan_page_retry_budget_ms",
        "persistent_revision_retention_count",
        "persistent_revision_retention_age_seconds",
        "range_merge_min_size",
        "enable_load_reports",
        "replication_factor",
        "zone",
        "enable_placement_rebalancer",
        "placement_pass_interval_ms",
        "max_replica_moves_per_pass",
        "max_concurrent_replica_transfers",
        "max_concurrent_replica_repairs",
        "replica_count_deadband",
        "decommission_drain_timeout_ms",
        "enable_leader_balancer",
        "leader_balancer_interval_ms",
        "leader_balancer_report_interval_ms",
        "leader_balancer_report_ttl_ms",
        "min_leader_stability_ms",
    };

    /// <summary>
    /// Persistence backend: <c>memory</c>, <c>sqlite</c>, <c>rocksdb</c>, or <c>solarium</c>.
    ///
    /// <para><c>solarium</c> is the SolariumDb.Kahuna engine, a managed port of the RocksDB backend
    /// that needs no native RocksDB library. It is not file-compatible with <c>rocksdb</c>: a data
    /// directory written by one engine cannot be opened by the other, so a change of engine on a node
    /// with data is a logical dump and reimport (<c>docs/logical-dump-and-reimport.md</c>). The
    /// <c>rocksdb_*</c> tuning keys do not apply to it, except the two shared-memory budgets, which
    /// size the cache and the memtable budget the Solarium store and a Solarium WAL share.</para>
    /// </summary>
    public string? Storage { get; set; }

    public string? StorageRevision { get; set; }

    /// <summary>
    /// Raft WAL backend: <c>memory</c>, <c>sqlite</c>, <c>rocksdb</c>, or <c>solarium</c>. The
    /// engine can differ from <see cref="Storage"/>. Every node of a cluster must run the same pair.
    /// </summary>
    public string? WalStorage { get; set; }

    /// <summary>
    /// What a Raft partition does when it restarts and finds that its log lost entries it had
    /// acknowledged: <c>quarantine</c> or <c>accept_and_log</c>. Null keeps Kommander's default,
    /// <c>quarantine</c>: the replica neither votes nor campaigns until its leader repairs it, so it
    /// cannot elect a candidate that lacks committed entries. <c>accept_and_log</c> disables that fence
    /// and accepts the loss. It exists for a single-replica partition, which has no peer to repair from
    /// and otherwise stays leaderless. Read once at start, so a change needs a restart.
    /// </summary>
    public string? RaftLostAcknowledgedEntriesPolicy { get; set; }

    /// <summary>
    /// Cap on the snapshot bytes this node stages across every snapshot it is receiving, on disk and in memory
    /// together. A snapshot larger than this can never be staged, so a replica that needs that partition's
    /// snapshot, such as a new one replacing a node, cannot be seeded. Set it on every node, to about twice the
    /// largest whole-partition snapshot. Null keeps Kahuna's default. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftSnapshotMaxPendingBytes"/>. Read once at start, so a change
    /// needs a restart.
    /// </summary>
    public long? RaftSnapshotMaxPendingBytes { get; set; }

    /// <summary>
    /// How long, in <b>milliseconds</b>, one step of an outbound snapshot transfer may make no progress. Building the
    /// whole export is one step, and it takes longer with the partition's size and with branches that hold
    /// many distinct revisions. Set it on every node, above the longest export it logs. Null keeps Kahuna's default.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.RaftSnapshotTransferStepTimeout"/>. Read once at start, so a
    /// change needs a restart.
    /// </summary>
    public int? RaftSnapshotTransferStepTimeoutMs { get; set; }

    /// <summary>
    /// The highest lead over the wall clock of a node that Kommander itself can give a healthy node, in
    /// milliseconds: a restart can restore a clock that far ahead. A limit at or below it would refuse
    /// the messages of that node, so Kommander does not start with one.
    /// </summary>
    internal const int RaftRestoredClockLeadMs = 10_000;

    /// <summary>
    /// How far, in <b>milliseconds</b>, a timestamp from another node may be ahead of the wall clock of this node.
    /// Raft refuses a message above the limit, and Kahuna refuses a request, a snapshot read or a commit
    /// above it, so one node with a fast wall clock cannot move the clock of the others. A transaction
    /// refused for it fails with a retryable error and commits nothing. Null keeps Kommander's default,
    /// 15 seconds. A limit must be above <see cref="RaftRestoredClockLeadMs"/>. 0 turns the limit off,
    /// which a node with empty storage needs while it joins a cluster whose clock already moved past the
    /// limit. Set the same value on every node: with different limits one node accepts a peer that another
    /// refuses. It applies to a standalone node too, for the timestamps in its requests. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftMaxClockOffset"/>. Read once at start, so a change needs a
    /// restart.
    /// </summary>
    public int? RaftMaxClockOffsetMs { get; set; }

    public string? WalRevision { get; set; }

    public bool? WalSyncWrites { get; set; }

    /// <summary>
    /// Group-commit linger window in milliseconds (0 = disabled, Kahuna's default). When positive, a WAL
    /// worker briefly waits — bounded by this window — to gather more ready commits into a single group
    /// fsync before flushing, so many concurrent commits amortize one disk barrier instead of each paying
    /// its own. This raises WAL batch density (and thus write throughput) at the cost of a small, bounded
    /// per-commit latency floor; it does <b>not</b> weaken durability, since data is still fsync'd before
    /// the commit is acknowledged. Most impactful on write-heavy concurrent load where fsync latency
    /// dominates (e.g. macOS/APFS). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalGroupCommitLingerMs"/>.
    /// </summary>
    public int? WalGroupCommitLingerMs { get; set; }

    /// <summary>
    /// Single-fsync commit fast path. When enabled, an auto-commit single-round proposal releases its
    /// client ticket as soon as the propose quorum is durable and demotes the per-entry commit marker to a
    /// lazy write that rides the next durable flush — removing one serial fsync from the commit critical
    /// path without weakening durability. The Kahuna embedded default is <c>false</c> (two-fsync commit);
    /// enabling it is the recommended standalone setting for write throughput. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalSingleFsyncCommit"/>.
    /// </summary>
    public bool? WalSingleFsyncCommit { get; set; }

    // ── Raft WAL shard column-family sizing ───────────────────────────────────────────────────
    // Eight knobs over the RocksDB column families that hold the Raft log. CamusDB sets none of
    // them: every key below is null by default, and null leaves Kommander's own default for that
    // field in force, byte for byte. They are overrides of a default that is tuned in Kommander and
    // measured there, not a CamusDB posture.
    //
    // What they control. A Raft log row dies when a compaction pass covers it with a range
    // tombstone. A row that meets its tombstone inside one flush unit is dropped at flush and never
    // reaches L0; a row flushed earlier must be rewritten down the levels before it can die, and
    // that rewrite is the write amplification these knobs cut. On the 2026-09-09 write probe the
    // Raft log's RocksDB accounted for most of the ~21.6 KB the host wrote per operation, with
    // compaction writing about twice what flush did.
    //
    // Three cautions apply to the whole group. They reach the WAL only when `wal_storage` is
    // `rocksdb`. The memtable knobs multiply out to a worst case of
    // `wal_shard_write_buffer_size_mb x wal_shard_max_write_buffer_number` per actively-written
    // shard, which competes with `rocksdb_shared_memory_budget_mb` on a small node — under the
    // shared WriteBufferManager an over-budget node flushes early, which quietly returns the flush
    // unit to its old size instead of growing memory. And a wider flush unit is a wider WAL-replay
    // unit, so a restart re-reads more before the node is ready.

    /// <summary>
    /// Size of one Raft WAL shard memtable in MiB (1..65536). Unset keeps Kommander's default of
    /// 64 MiB. Raising it widens the flush unit, and so the window in which a log row and its range
    /// tombstone die together; it also widens the replay unit a restart must re-read, and multiplies
    /// with <see cref="WalShardMaxWriteBufferNumber"/> into this WAL's memtable ceiling. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardWriteBufferSizeMb"/>.
    /// </summary>
    public int? WalShardWriteBufferSizeMb { get; set; }

    /// <summary>
    /// Immutable Raft WAL memtables merged into one flush (1..64). Unset keeps Kommander's default
    /// of 2. This is the cheaper way to widen the flush unit than
    /// <see cref="WalShardWriteBufferSizeMb"/>: the span doubles without doubling the allocation
    /// granularity the shared WriteBufferManager accounts in. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardMinWriteBufferNumberToMerge"/>.
    /// </summary>
    public int? WalShardMinWriteBufferNumberToMerge { get; set; }

    /// <summary>
    /// Maximum Raft WAL memtables, mutable plus immutable, per shard column family (1..64). Unset
    /// keeps Kommander's default of 4. Must exceed
    /// <see cref="WalShardMinWriteBufferNumberToMerge"/>: a flush claims the merge quorum, so the
    /// writer needs one mutable memtable above it or every rotation stalls until the flush finishes.
    /// <see cref="Validate"/> checks the effective pair, so a one-sided override cannot produce the
    /// stalling combination. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardMaxWriteBufferNumber"/>.
    /// </summary>
    public int? WalShardMaxWriteBufferNumber { get; set; }

    /// <summary>
    /// L0 file count that triggers Raft WAL compaction into the base level (1..64). Unset keeps
    /// Kommander's default of 8, raised from RocksDB's 4 so a short-lived row meets its range
    /// tombstone in L0 instead of being rewritten down the levels first. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardLevel0FileNumCompactionTrigger"/>.
    /// </summary>
    public int? WalShardLevel0FileNumCompactionTrigger { get; set; }

    /// <summary>
    /// L0 file count at which RocksDB begins slowing Raft WAL writers (1..64). Unset keeps
    /// Kommander's default of 28. Must sit above
    /// <see cref="WalShardLevel0FileNumCompactionTrigger"/> and below
    /// <see cref="WalShardLevel0StopWritesTrigger"/>; a slowdown at or below the compaction trigger
    /// throttles the Raft quorum path before compaction has been asked to run even once. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardLevel0SlowdownWritesTrigger"/>.
    /// </summary>
    public int? WalShardLevel0SlowdownWritesTrigger { get; set; }

    /// <summary>
    /// L0 file count at which RocksDB stops Raft WAL writers entirely (1..64). Unset keeps
    /// Kommander's default of 44. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardLevel0StopWritesTrigger"/>.
    /// </summary>
    public int? WalShardLevel0StopWritesTrigger { get; set; }

    /// <summary>
    /// <c>max_bytes_for_level_base</c> for the Raft WAL shard column families, in MiB (1..65536).
    /// Unset keeps Kommander's default, which leaves RocksDB's own 256 MiB.
    /// <para>
    /// Sized at or above the retained-log window, the whole live log stays in the base level, where
    /// a range tombstone meets its rows in one compaction instead of after an L5-to-L6 push — the
    /// residue the write probe attributed compaction's bytes to. <b>Inert</b> when
    /// <see cref="WalShardUniversalCompaction"/> is on: RocksDB does not consult level sizing under
    /// universal compaction. Setting both is allowed and not an error; the level size simply has no
    /// effect. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardMaxBytesForLevelBaseMb"/>.
    /// </para>
    /// </summary>
    public int? WalShardMaxBytesForLevelBaseMb { get; set; }

    /// <summary>
    /// Switches the Raft WAL shard column families from leveled to universal compaction. Unset keeps
    /// Kommander's default, leveled — the layout every other Kommander host runs. Universal holds
    /// the log in a few large sorted runs, so a range tombstone drops covered rows without the
    /// leveled L0-to-Lmax cascade; only the physical layout changes, because retention is bounded by
    /// the durability floor either way. Makes
    /// <see cref="WalShardMaxBytesForLevelBaseMb"/> inert. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RaftWalShardUniversalCompaction"/>.
    /// </summary>
    public bool? WalShardUniversalCompaction { get; set; }

    public int? DefaultTransactionTimeoutMs { get; set; }

    /// <summary>
    /// Hard upper bound (milliseconds) on any admitted transaction session timeout. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.MaxTransactionTimeout"/>. The engine passes
    /// <c>MaxSerializableTransactionLifetimeMs</c> as each session's timeout, and Kahuna clamps every
    /// requested timeout to this cap — so leaving it at Kahuna's 300 s default silently truncates a
    /// longer serializable lifetime. When unset, the option builder derives it from the configured
    /// lifetime so the two agree; when set, it must be &gt;= that lifetime (checked in
    /// <see cref="ConfigDefinition.Validate"/>) or the lifetime cap is unreachable. Raising it also
    /// lengthens how long an abandoned session's MVCC snapshot is retained before reaping.
    /// </summary>
    public int? MaxTransactionTimeoutMs { get; set; }

    // ── Transaction admission gate ────────────────────────────────────────────────────────────
    // These configure the Kahuna node's priority admission gate, which decides which of several
    // waiting transactions starts next once the node is at its concurrency ceiling. All default to
    // "off": with no ceiling every transaction is admitted immediately and priority is recorded but
    // never consulted.
    //
    // Kahuna also exposes a second ceiling, `max_concurrent_transactions`, for its script-transaction
    // path. It is deliberately NOT exposed here: CamusDB opens every transaction through
    // LocateAndStartTransaction (the interactive-session path) and never runs a script transaction,
    // so that knob would gate nothing while advertising that it does.

    /// <summary>
    /// Maximum Kahuna coordinator sessions open at once on this node; further transactions queue and
    /// are started in priority order. <c>0</c> (the default) disables the gate.
    ///
    /// <para><b>For CamusDB this is a ceiling on concurrent work, not on connections.</b> The engine
    /// opens a session per transaction — including its own catalog writes, schema checkpoints and
    /// index backfill — so a ceiling below normal concurrency converts a healthy node into a queueing
    /// one. Size it at or above observed healthy concurrency, and pair it with
    /// <see cref="TransactionPriorityReservedSlots"/> so latency-critical engine work can always get
    /// in. (Kahuna's own guide describes this knob for clients that hold one session per user session,
    /// where it bounds connections; that advice does not transfer.)</para>
    ///
    /// <para>A transaction that cannot be admitted queues for at most the admission wait budget
    /// (<see cref="DefaultAdmissionWaitMs"/>, or the engine's <c>transaction_admission_wait_ms</c>)
    /// and is then refused with a retryable error — seconds, not the session lifetime.</para>
    /// </summary>
    public int? MaxConcurrentSessions { get; set; }

    /// <summary>
    /// Milliseconds a transaction that did not request its own budget queues at the gate before being
    /// refused. This is the node-side default behind the engine's <c>transaction_admission_wait_ms</c>;
    /// the Kahuna default is 5 000.
    ///
    /// <para>Keep it well below the session lifetime. It bounds the <i>door-wait</i>, not the
    /// transaction, and a long door-wait makes a saturated node hold requests open instead of shedding
    /// them — which is the opposite of what the gate is for.</para>
    /// </summary>
    public int? DefaultAdmissionWaitMs { get; set; }

    /// <summary>
    /// Hard upper bound (milliseconds) on any admission wait; a caller-supplied budget is clamped to
    /// it, so no client can occupy a queue slot for longer than the operator allows. The Kahuna default
    /// is 30 000. Bounds queue <i>duration</i>, where <see cref="TransactionPriorityMaxQueued"/> bounds
    /// queue <i>depth</i> — a node needs both, since one patient caller can otherwise hold a slot while
    /// everyone else is refused.
    /// </summary>
    public int? MaxAdmissionWaitMs { get; set; }

    /// <summary>
    /// Session slots only <c>High</c>/<c>Critical</c> transactions may occupy, reserved out of
    /// <see cref="MaxConcurrentSessions"/>. Guarantees latency-critical work can start no matter how
    /// much bulk work is offered. <c>0</c> is the default; 1–2 is usually enough, and a large reserve
    /// throttles ordinary traffic because it is subtracted from what ordinary work may use.
    /// </summary>
    public int? TransactionPriorityReservedSlots { get; set; }

    /// <summary>
    /// Milliseconds a queued transaction waits to gain one effective priority level, compounding up to
    /// just below <c>Critical</c>. This is the anti-starvation bound. <c>0</c> disables aging and
    /// permits indefinite starvation of low-priority work.
    ///
    /// <para>At the 1 000 ms default a <c>Background</c> transaction reaches <c>High</c> after roughly
    /// three seconds of waiting, so background work yields for seconds rather than indefinitely. Raise
    /// it to make low-priority work genuinely patient — but it is a single global rate, so raising it
    /// also lengthens the worst-case wait for a genuinely starved ordinary transaction.</para>
    /// </summary>
    public int? TransactionPriorityAgingThreshold { get; set; }

    /// <summary>
    /// Maximum transactions that may wait at the gate before further ones are refused outright with a
    /// retryable backpressure error. Bounds the memory the queue itself consumes during the overload
    /// it exists to survive. <c>0</c> is unbounded; the Kahuna default is 4 096.
    /// </summary>
    public int? TransactionPriorityMaxQueued { get; set; }

    public int? LocksWorkers { get; set; }

    public int? KeyValueWorkers { get; set; }

    public int? BackgroundWriterWorkers { get; set; }

    public int? ReadIoThreads { get; set; }

    public int? WriteIoThreads { get; set; }

    public int? StartElectionTimeoutMs { get; set; }

    public int? EndElectionTimeoutMs { get; set; }

    public int? StartElectionTimeoutIncrementMs { get; set; }

    public int? EndElectionTimeoutIncrementMs { get; set; }

    public int? HeartbeatIntervalMs { get; set; }

    /// <summary>
    /// Milliseconds Kommander treats a peer as recently contacted, skipping the next heartbeat to it.
    /// Must stay strictly <b>below</b> <see cref="HeartbeatIntervalMs"/>: a window at or above the
    /// cadence skips every timer-driven heartbeat, and with it the only follower catch-up path when no
    /// other traffic flows. Kommander refuses that pair when the node is constructed, so CamusDB checks
    /// the effective pair at config load and names the offending keys instead.
    ///
    /// <para>Left unset, Kahuna derives it from the cadence at a quarter of it — 25 ms at the embedded
    /// 100 ms default — so lowering <see cref="HeartbeatIntervalMs"/> alone stays valid. Set this only
    /// to override that relation. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.RecentHeartbeat"/>.</para>
    /// </summary>
    public int? RecentHeartbeatMs { get; set; }

    public int? VotingTimeoutMs { get; set; }

    public int? MaxEntriesPerActor { get; set; }

    public long? MaxBytesPerActor { get; set; }

    /// <summary>
    /// Idle time-to-live for an in-memory cache entry before the background collection sweep is
    /// allowed to evict it. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.CacheEntryTtl"/>
    /// (expressed here in milliseconds).
    /// </summary>
    public int? CacheEntryTtlMs { get; set; }

    /// <summary>
    /// Maximum number of aged-out entries the collection sweep evicts per pass. Bounds the work
    /// (and lock hold time) of a single sweep. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.CacheEntriesToRemove"/>.
    /// </summary>
    public int? CacheEntriesToRemove { get; set; }

    /// <summary>
    /// Cadence of the background collection sweep that evicts entries past <see cref="CacheEntryTtlMs"/>.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.CollectionInterval"/> (in milliseconds).
    /// </summary>
    public int? CollectionIntervalMs { get; set; }

    public int? CompactEveryOperations { get; set; }

    /// <summary>
    /// Number of trailing Raft-log entries retained (not compacted away) at each compaction point.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.CompactNumberEntries"/>. Governs the same
    /// compaction pass as <see cref="CompactEveryOperations"/>; tune them together.
    /// </summary>
    public int? CompactNumberEntries { get; set; }

    /// <summary>
    /// Upper bound on how many log entries a single compaction pass may remove, capping its cost.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.MaxEntriesPerCompaction"/>.
    /// </summary>
    public int? MaxEntriesPerCompaction { get; set; }

    /// <summary>
    /// Enables the shared RocksDB block-cache and WriteBufferManager across the KV backend and the
    /// Raft WAL. This is a no-op unless both <c>storage</c> and <c>wal_storage</c> are set to
    /// <c>rocksdb</c> — Kahuna silently skips the shared bundle otherwise.
    /// When both databases are RocksDB, enabling this bounds total cache+memtable memory to one
    /// shared budget (<see cref="RocksdbSharedMemoryBudgetMb"/>) instead of two independent ones.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.RocksDbSharedMemoryEnabled"/>.
    /// </summary>
    public bool? RocksdbSharedMemory { get; set; }

    /// <summary>
    /// Total shared block-cache budget in MiB when <see cref="RocksdbSharedMemory"/> is enabled.
    /// The memtable sub-budget (<see cref="RocksdbSharedMemtableBudgetMb"/>) lives inside this budget
    /// and must be &lt;= this value. Must be &gt; 0 when set. With <c>solarium</c> it is the index and
    /// filter cache that a Solarium store and a Solarium WAL share, with no switch:
    /// <see cref="RocksdbSharedMemory"/> does not apply to Solarium.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.StorageSharedCacheMb"/>.
    /// </summary>
    public int? RocksdbSharedMemoryBudgetMb { get; set; }

    /// <summary>
    /// Memtable sub-budget in MiB, cost-charged into the shared block-cache budget. Must be &gt; 0
    /// when set, and must be &lt;= <see cref="RocksdbSharedMemoryBudgetMb"/> when both are provided.
    /// With <c>solarium</c> it is the memtable budget that a Solarium store and a Solarium WAL share.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.StorageSharedMemtableBudgetMb"/>.
    /// </summary>
    public int? RocksdbSharedMemtableBudgetMb { get; set; }

    /// <summary>
    /// Whether the RocksDB key/value backend reads SST files with direct I/O, bypassing the OS page
    /// cache so RocksDB's block cache is the only in-RAM read cache. Kahuna's own default is on, for a
    /// footprint bounded by the block cache alone. CamusDB defaults it <b>off</b>: with direct reads
    /// every block-cache miss is a physical device read that queues behind the Raft WAL's fsyncs on
    /// the same disk, and the key/value actor performs its as-of-timestamp history read synchronously,
    /// so under sustained write load a cache miss stalls every key on that actor for the device's
    /// queue depth (measured in the 45-minute <c>bank</c> soaks: leader reads went from 1 ms to 40-50 ms
    /// while CPU sat idle). Buffered reads serve those misses from the page cache instead. The page
    /// cache is charged to the container's memory cgroup but is reclaimable, so it shows in
    /// <c>docker stats</c> without threatening an OOM kill. Set <c>true</c> to restore the
    /// block-cache-only footprint. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.RocksDbDirectReads"/>.
    /// </summary>
    public bool? RocksdbDirectReads { get; set; }

    /// <summary>
    /// Throughput budget in MB/s (10^6 bytes) for the flush and compaction writes of the key/value
    /// store; 0 or unset = unlimited. Both <c>rocksdb</c> and <c>solarium</c> honor it. Pacing leaves
    /// the device to the store's synced writes: about a third to half of what the disk commits in
    /// synced writes is a good start, and too low a rate lets level 0 grow until writes slow down.
    ///
    /// <para>For <c>solarium</c> a rate also raises the number of compactions that run at once from 1
    /// to max(2, CPUs / 2), unless <see cref="StorageMaxBackgroundCompactions"/> sets it. Without a rate,
    /// Solarium runs one compaction at a time on purpose: several unpaced compactions take the drive
    /// from synced writes on a large store. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.StorageCompactionRateBytesPerSec"/>.</para>
    /// </summary>
    public int? StorageCompactionRateMbps { get; set; }

    /// <summary>
    /// The most key/value store compactions that run at once; 0 or unset = the engine's default
    /// (max(2, CPUs / 2) for <c>rocksdb</c>; 1 for <c>solarium</c> without
    /// <see cref="StorageCompactionRateMbps"/>). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.StorageMaxBackgroundCompactions"/>.
    /// </summary>
    public int? StorageMaxBackgroundCompactions { get; set; }

    /// <summary>
    /// The storage environment the Solarium store and WAL do their file I/O through: <c>default</c>
    /// (ordinary .NET file I/O, every platform) or <c>io_uring</c> (Linux with io_uring only; the node
    /// refuses to start where the kernel cannot create a ring). Unset = <c>default</c>. Ignored unless
    /// <see cref="Storage"/> or <see cref="WalStorage"/> is <c>solarium</c>. Reaches the engine as the
    /// extension option <c>solarium.environment</c>.
    /// </summary>
    public string? SolariumEnvironment { get; set; }

    /// <summary>
    /// How many write-aggregator batches a partition may have waiting on Raft at once (Kahuna 1.7.1,
    /// default 1: one batch in flight, the next dispatched when it completes). Measured on the
    /// <c>bank</c> candidate arm with the device held constant, the one-batch pipeline runs ~90% occupied
    /// on a 2.4 ms round and caps the partition near 400 batches/s; throughput then scales only with
    /// items per batch. Values above 1 let the next batch start while the previous waits, in FIFO order;
    /// Kommander already resolves pipelined proposals whose acks arrive out of log order. Kept at 1 by
    /// default until the A/B on the soak harness qualifies a higher value. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWriteMaxInFlightBatchesPerPartition"/>.
    /// </summary>
    public int? KeyValueWriteMaxInFlightBatchesPerPartition { get; set; }

    /// <summary>
    /// How long the write aggregator lets a partition's oldest queued item wait, in milliseconds, before
    /// dispatching a batch while no batch is in flight (Kahuna default 1; 0 on a standalone node). With one batch in flight an
    /// item already waits about one Raft round (~2.6 ms measured on tmpfs), so 1 ms never fires; raising
    /// it trades write latency for denser batches. The measured round cost is ~1.4 ms fixed plus ~18 µs
    /// per item, so density is the lever at one partition — not depth (see
    /// <see cref="KeyValueWriteMaxInFlightBatchesPerPartition"/>). Not the same knob as
    /// <see cref="WalGroupCommitLingerMs"/>, which is Kommander's cross-partition WAL group commit.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWriteLingerMs"/>.
    /// </summary>
    public int? KeyValueWriteLingerMs { get; set; }

    /// <summary>
    /// How long the write aggregator holds after a batch completes before dispatching the next one, in
    /// milliseconds (default 0 = dispatch at once, in cluster mode and on a standalone node). The linger never
    /// fires at full occupancy because completion re-dispatches whatever is queued; a hold adds batch
    /// density there, at the cost of that much write latency. See
    /// <see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder.DefaultKeyValueWritePostCompletionHoldMs"/> and
    /// <see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder.DefaultStandaloneKeyValueWritePostCompletionHoldMs"/>.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWritePostCompletionHoldMs"/>.
    /// </summary>
    public int? KeyValueWritePostCompletionHoldMs { get; set; }

    /// <summary>
    /// Fire the write aggregator's wakes (hold, linger, queue age) from one dedicated timer thread per
    /// node instead of the timer queue (default true). On Linux the timer queue measures a delay with a
    /// clock that advances once per kernel tick, 4 ms on a 250 Hz kernel, so a millisecond hold ends at
    /// the next tick; the dedicated thread sleeps whole milliseconds in a kernel wait and spins the
    /// sub-millisecond remainder, so the hold ends at its deadline. False returns the wakes to the timer
    /// queue. With the exact hold keep the GC's dynamic adaptation mode off, as the server build does:
    /// see <see cref="GcStartupChecks"/>. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWritePreciseWake"/>.
    /// </summary>
    public bool? KeyValueWritePreciseWake { get; set; }

    /// <summary>
    /// Fill-or-time dispatch (default true; Kahuna's own default is false): a held or lingering
    /// partition buffer is dispatched as soon as it reaches the learned fill target, the upper median of
    /// its recent timer-dispatched batch sizes, instead of waiting out the hold. Probe cycles keep the
    /// target following the load. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWriteFillTargetTrigger"/>.
    /// </summary>
    public bool? KeyValueWriteFillTargetTrigger { get; set; }

    /// <summary>Upper bound on items per write-aggregator batch (Kahuna default 512). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.KeyValueWriteMaxBatchItems"/>.</summary>
    public int? KeyValueWriteMaxBatchItems { get; set; }

    /// <summary>
    /// Filesystem directory where node-wide backups (base images, WAL segments, manifests) are written
    /// and read. Enabling backups is opt-in: when null/empty, backups are <b>disabled</b> and the
    /// backup/PITR admin API reports <see cref="CamusDBErrorCodes.BackupNotConfigured"/>. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupDir"/>. Must not be blank when the key is present.
    /// </summary>
    public string? BackupDir { get; set; }

    /// <summary>
    /// Point-in-time-recovery retention window, in <b>seconds</b>: how far back a restore may target.
    /// Also bounds how much WAL Kahuna keeps for recovery. Must be &gt; 0 and &lt;= 21600 (6 hours), the
    /// Kahuna maximum. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.PitrWindow"/> (a
    /// <see cref="System.TimeSpan"/>). Also used by the CamusDB-side restore window guard.
    /// </summary>
    public int? PitrWindowSeconds { get; set; }

    /// <summary>
    /// How often, in <b>seconds</b>, a fresh base image is taken per shard. Smaller = faster restores
    /// (less WAL to replay) at the cost of more frequent snapshots. Must be &gt; 0 and &lt;=
    /// <see cref="PitrWindowSeconds"/> when both are set. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BaseSnapshotInterval"/>.
    /// </summary>
    public int? BaseSnapshotIntervalSeconds { get; set; }

    // ── Range auto-split ──────────────────────────────────────────────────────────────────────
    // Only meaningful together with key_range_sharding; under hash routing a key space is never
    // registered for key-range routing, so no descriptor exists for the split checker to act on.

    /// <summary>
    /// Sampled key count at which a key-range-routed space is automatically split into two child
    /// ranges on separate Raft partitions. <c>0</c> disables count-based auto-splitting — and, when
    /// the load branch is also off (it is: CamusDB never enables it), stops Kahuna from spawning the
    /// periodic split-checker actor at all. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitThreshold"/>.
    ///
    /// <para><b>CamusDB pins this to 0 rather than inheriting Kahuna's default of 1000.</b> The
    /// inherited default would make any table that grows past ~1000 keys split itself the moment
    /// <c>key_range_sharding</c> is switched on, which is a large behavioral change to arrive as a
    /// side effect of a routing flag — and the write path's behavior across a split boundary is not
    /// yet proven under concurrent traffic. An operator who wants automatic rebalancing sets this
    /// explicitly and thereby opts in; splitting a specific range on demand does not depend on this
    /// knob, because a manual split bypasses the threshold entirely.</para>
    /// </summary>
    public int? RangeSplitThreshold { get; set; }

    /// <summary>
    /// Minimum number of keys each child range must retain for an auto-split to be allowed, which
    /// keeps the splitter from carving off a range that is empty or nearly so. Inert while
    /// <see cref="RangeSplitThreshold"/> is 0. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitMinRangeSize"/>; unset keeps Kahuna's
    /// default of 10.
    /// </summary>
    public int? RangeSplitMinRangeSize { get; set; }

    // ── Range auto-split: the load branch ─────────────────────────────────────────────────────
    // The count branch above splits a range because it holds many keys. This branch splits it
    // because its Raft partition is saturated, which is the case the count branch cannot see: a
    // small range that carries the whole write rate. The two branches are independent, and CamusDB
    // pins both off in the baseline.

    /// <summary>
    /// Sustained log operations per second a Raft partition must reach before the load branch
    /// considers splitting a key-range-routed space that it hosts. <c>0</c> disables load-based
    /// auto-splitting, and Kahuna then never spawns the load-check actor. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadThreshold"/>.
    ///
    /// <para><b>CamusDB pins this to 0 in every baseline</b>, for the reason
    /// <see cref="RangeSplitThreshold"/> is pinned there: a deployment asks for a rebalancing
    /// policy explicitly, or it does not get one.</para>
    ///
    /// <para>This rate gate is AND-combined with <see cref="RangeSplitLoadMinQueueDepth"/> and with
    /// the optional <see cref="RangeSplitLoadMinCommitWaitMs"/> gate. The combined predicate must
    /// hold continuously for <see cref="RangeSplitLoadWindowMs"/> before a split is proposed.</para>
    ///
    /// <para><b>Trap:</b> the load signals of a partition whose leader lives on another node reach
    /// this node only while load-report gossip runs. Switch on <see cref="EnableLeaderBalancer"/>,
    /// or <see cref="EnableLoadReports"/> for the gossip alone. With neither, every remote partition
    /// reports 0 operations per second and this branch is silently dead for it.</para>
    /// </summary>
    public double? RangeSplitLoadThreshold { get; set; }

    /// <summary>
    /// Minimum WAL queue depth (pending writes) a partition must also show before the load branch
    /// treats it as saturated. A high operation rate on its own describes a partition that keeps up;
    /// a backlog is what says it does not. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadMinQueueDepth"/>; unset keeps Kahuna's
    /// default of 8.
    /// </summary>
    public int? RangeSplitLoadMinQueueDepth { get; set; }

    /// <summary>
    /// Optional third saturation gate: the commit-wait latency, in milliseconds, that the partition
    /// must also reach. <c>0</c> (the Kahuna default) disables the gate. It can never fire on its
    /// own, because all three gates are AND-combined. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadMinCommitWaitMs"/>.
    /// </summary>
    public double? RangeSplitLoadMinCommitWaitMs { get; set; }

    /// <summary>
    /// How long, in milliseconds, the load predicate must hold continuously before a split fires —
    /// the debounce that keeps a burst from splitting a range. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadWindow"/>; unset keeps Kahuna's default
    /// of 15000. Must exceed <see cref="RangeSplitLoadPollIntervalMs"/>.
    /// </summary>
    public int? RangeSplitLoadWindowMs { get; set; }

    /// <summary>
    /// How often, in milliseconds, the load branch samples the partition signals. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadPollInterval"/>; unset keeps Kahuna's
    /// default of 5000. A poll interval at or above <see cref="RangeSplitLoadWindowMs"/> can never
    /// observe a sustained window, so <see cref="Validate"/> rejects that pair.
    /// </summary>
    public int? RangeSplitLoadPollIntervalMs { get; set; }

    /// <summary>
    /// Write-imbalance fraction at which the indivisibility guard refuses a split: a range whose
    /// best achievable split still puts this fraction of the writes on one child is refused, because
    /// the split would add a Raft partition and relieve nothing. A single hot key produces exactly
    /// that shape. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitLoadImbalanceMax"/>;
    /// unset keeps Kahuna's default of 0.8. Valid range is <c>(0.5, 1.0]</c> — at or below 0.5 no
    /// split is ever accepted, and above 1.0 no split is ever refused.
    /// </summary>
    public double? RangeSplitLoadImbalanceMax { get; set; }

    /// <summary>
    /// How long, in milliseconds, a freshly created child range is left alone before the split
    /// checker re-evaluates it. A child inherits a filtered write histogram, so it starts warm and
    /// would otherwise re-split before its new leader settles. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitSettleWindow"/>; unset keeps Kahuna's
    /// default of 10000.
    ///
    /// <para>Kahuna also requires this window to be at least <see cref="MinLeaderStabilityMs"/>,
    /// otherwise a child could be re-split before the leader balancer is allowed to move its leader.
    /// <see cref="Validate"/> checks the effective pair here, so the mismatch is a CamusDB config
    /// error rather than an exception from the Kahuna node constructor.</para>
    ///
    /// <para>Kahuna reads <c>0</c> as "no settle window". CamusDB does not accept 0, because a
    /// disabled settle window turns one hot range into a split storm.</para>
    /// </summary>
    public int? RangeSplitSettleWindowMs { get; set; }

    /// <summary>
    /// How long, in milliseconds, the count branch stops re-sampling a range after the
    /// indivisibility guard refused to split it. The sample scans up to 4096 keys, so re-running it
    /// every collection interval for a range that cannot be split is pure waste. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeSplitIndivisibleCooldown"/>; unset keeps Kahuna's
    /// default of 300000.
    /// </summary>
    public int? RangeSplitIndivisibleCooldownMs { get; set; }

    /// <summary>
    /// Upper bound, in milliseconds, on how long a range split or merge holds its quiesce while it
    /// drains the moving range's unsettled durable intents before the cutover. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeMoveSettleTimeout"/>; unset keeps Kahuna's
    /// default of 10000.
    ///
    /// <para>This is the knob that decides what one split attempt costs the workload. The quiesce
    /// blocks new prepares in the moving half, so writes there are refused — retryably — for as long
    /// as the drain runs. A longer wait lets more attempts succeed and blocks writes for longer each
    /// time; a shorter one makes each attempt cheap and more likely to be refused. Under sustained
    /// writes a range always carries just-prepared intents, so with the wait disabled every attempt
    /// is refused and the range never divides.</para>
    ///
    /// <para>Kahuna reads 0 or negative as "no wait" (one settle pass, then refuse) and clamps
    /// anything above 15000 to 15000, so the copy and cutover still fit inside the 30-second quiesce
    /// window. CamusDB passes the value through and only refuses a negative one.</para>
    /// </summary>
    public int? RangeMoveSettleTimeoutMs { get; set; }

    /// <summary>
    /// Age after which Kahuna reclaims a terminal transaction record. The record names the transaction's
    /// committed-or-aborted decision, so it is the only evidence that says whether a durable write which
    /// outlived its transaction was a genuine commit or a leg that leaked past an abort.
    ///
    /// <para>The default of five minutes is sized for the idempotency window it exists to serve, and it is
    /// shorter than a soak's measured window. A leak found after such a run is therefore undecidable: its
    /// record is already gone. Raising this for an investigation keeps the evidence, at the cost of a
    /// retained-record store that grows with the commit rate.</para>
    ///
    /// <para>Kahuna reads the same value as the horizon past which an <i>absent</i> record stops meaning
    /// "never initialized" and starts meaning "possibly a reclaimed commit", so raising it also widens the
    /// age range over which recovery presumes abort rather than holding the intent. That is the designed
    /// relationship — both read one property — but it does change recovery behaviour, so a run configured
    /// this way is not behaviourally identical to one left at the default.</para>
    ///
    /// <para>Raise <see cref="TransactionOutcomeRetentionMax"/> alongside it: the size cap evicts records
    /// independently of age, and the default holds far fewer than a busy run produces.</para>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.TransactionOutcomeRetentionTtl"/> (in milliseconds).
    /// </summary>
    public int? TransactionOutcomeRetentionTtlMs { get; set; }

    /// <summary>
    /// Maximum number of terminal transaction records retained per node, independent of their age. This is
    /// the bound that makes a long <see cref="TransactionOutcomeRetentionTtlMs"/> effective or useless: with
    /// the cap left at its default, a run committing more transactions than the cap evicts the oldest
    /// records regardless of how long the age window says to keep them.
    ///
    /// <para>Sizing it for an investigation means covering the whole run's committed transactions with
    /// margin. The cost is memory proportional to the count.</para>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.TransactionOutcomeRetentionMax"/>.
    /// </summary>
    public int? TransactionOutcomeRetentionMax { get; set; }

    /// <summary>
    /// Lets a read-modify-write or read-carrying durable transaction commit in <b>one</b> durable round in a
    /// multi-process Raft group: the bundled commit carries its on-partition read dependencies and every
    /// replica judges them at apply time, in log order, against the partition's replicated committed-head
    /// ledger. Off, those transactions run the two-phase flow — one more Raft proposal and the replica-fence
    /// exchange per commit. <b>CamusDB's baselines turn it on</b> (Kahuna's own default is off); set this
    /// key to <c>false</c> to run the two-phase flow, which the upgrade rule below requires. Only a transaction with a single participant
    /// partition, its anchor on that partition, and a read set the gate can decide on that partition is
    /// eligible; a cross-partition transaction stays on 2PC whatever this says.
    ///
    /// <para><b>The setting is per group, not per node.</b> Three rules, all of them from Kahuna's own
    /// guard rails:</para>
    /// <list type="bullet">
    /// <item><description>Give every node of the cluster the same value — and the same
    /// <see cref="StagedBaseFenceRetentionMs"/>, which bounds the ledger the gate judges against.</description></item>
    /// <item><description>Never enable it across mixed Kahuna versions: a node too old to know the check
    /// skips it and commits where a current node refuses, which forks the state machine. A rolling upgrade
    /// must set this key to <c>false</c> until the last old node is gone.</description></item>
    /// <item><description>A node that starts with it on over a prepared-intent snapshot written before the
    /// ledger existed <b>fails to start</b>. A data directory from a build that predates the ledger must
    /// start once with this key <c>false</c>, so the next checkpoint rewrites every partition's snapshot
    /// with its ledger; then remove the override.</description></item>
    /// </list>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.OnePhaseApplyTimeValidation"/>.
    /// </summary>
    public bool? OnePhaseApplyTimeValidation { get; set; }

    /// <summary>
    /// Materialize on resolve: when on, a committed durable transaction's settle installs each committed
    /// value from the prepared intent on every replica, so Kahuna writes no materialization record per key.
    /// On the anchor partition a two-row transaction then costs about four Raft entries instead of six
    /// (the one-phase bundle's three plus one settle), and about two scheduler submissions instead of
    /// four; followers apply fewer entries and a device writes fewer bytes per commit.
    ///
    /// <para><b>On by default in CamusDB</b> (and in Kahuna since 1.19.0): the shape passed two consecutive
    /// clean two-hour fault soaks on two released Kahuna versions, and it is a per-group property, so the
    /// baseline turns it on for every node. Two rules:</para>
    /// <list type="bullet">
    /// <item><description><b>Every node first, then the flag.</b> Every node must run a Kahuna build that
    /// installs on a materializing settle (1.10.1 or later) before any node has this on; an older node
    /// resolves the intent without installing the value and loses that write locally. A rolling upgrade
    /// from an older build therefore pins <c>false</c> on every node until the last one is upgraded, then
    /// removes the key. Turning it off is safe at any time.</description></item>
    /// <item><description><b>Same value on every node of the group</b>, as for
    /// <see cref="OnePhaseApplyTimeValidation"/>.</description></item>
    /// </list>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.DurableMaterializeOnResolve"/>; unset takes CamusDB's
    /// baseline (on); an explicit value, including <c>false</c>, always wins.
    /// </summary>
    public bool? DurableMaterializeOnResolve { get; set; }

    /// <summary>
    /// Merged settles: when on, the write scheduler of a partition writes one log entry for each run of
    /// adjacent commit settles in a batch, where each settle otherwise has an entry of its own. The order
    /// of the commands in the log is the same, and every Kahuna build that installs on a settle reads the
    /// entry, so the key needs no upgrade order and can differ between nodes. Turning it off is safe at
    /// any time. A merged entry carries the settles of several transactions, so the durability floor of
    /// the partition moves in larger steps.
    ///
    /// Needs Kahuna.Core 1.19.0 or later. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.DurableMergeAdjacentSettles"/>; unset keeps Kahuna's
    /// default (off).
    /// </summary>
    public bool? DurableMergeAdjacentSettles { get; set; }

    /// <summary>
    /// One-phase bundle entry: when on, a leader writes the record init, the prepares and the decision of
    /// a one-phase commit as one log entry, where they otherwise take three. With merged settles a
    /// two-row transaction then costs between one and two Raft entries on its partition.
    ///
    /// <para>Two rules:</para>
    /// <list type="bullet">
    /// <item><description><b>Every node first, then the key.</b> Every node of the group must run
    /// Kahuna.Core 1.19.0 or later before any node has this on. An older node skips the entry with no
    /// error, so it holds no record and no intent of the transaction. A leader asks its replicas whether
    /// they apply the entry and writes three entries until all of them confirm, which catches a key set
    /// too early; it does not cover an older node that joins later or reads the log after a downgrade.
    /// </description></item>
    /// <item><description><b>Off is safe at any time.</b> A node of a current build applies the entry
    /// whatever its own value, so the key can differ between nodes during a change.</description></item>
    /// </list>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.DurableOnePhaseBundleEntry"/>; unset keeps Kahuna's
    /// default (off).
    /// </summary>
    public bool? DurableOnePhaseBundleEntry { get; set; }

    /// <summary>
    /// When true, a transaction that writes on several partitions commits in one durable round. The
    /// record goes to the log as staged, beside the prepares, and the client gets its answer when the
    /// record and every prepare are durable and accepted. The decision is written after the answer. When
    /// off, the client waits for two rounds: the prepares, then the decision.
    ///
    /// <para>The option needs <see cref="OnePhaseApplyTimeValidation"/>, which every CamusDB baseline
    /// turns on. A commit with a read or a lock on a partition that it does not write keeps the two rounds.
    /// The range lock of a scan counts as a lock on every partition that holds keys of the range. A commit
    /// on one partition does not change.</para>
    ///
    /// <para>Three rules:</para>
    /// <list type="bullet">
    /// <item><description><b>False during a rolling upgrade from a build before Kahuna.Core 1.23.0.</b>
    /// Such a build reads a staged record as undecided and does not judge a staged prepare. Set false on
    /// every node until the last one is upgraded, then remove the key. A coordinator takes one round only
    /// while every replica of the written partitions confirmed the staged state, which catches most
    /// mistakes; it does not cover an older node that becomes a replica later.</description></item>
    /// <item><description><b>False before a return to such a build.</b> An older build is safe only when no
    /// log and no backup segment that it can read holds a staged record.</description></item>
    /// <item><description><b>Off is safe at any time.</b> A node of a current build concludes the staged
    /// transactions of earlier commits whatever its own value, so the key can differ between nodes during
    /// a change.</description></item>
    /// </list>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.DurableStagedCommit"/>. Unset is on in cluster mode
    /// (<see cref="Storage.Kv.EmbeddedKahunaOptionsBuilder.DefaultClusterDurableStagedCommit"/>) and off in
    /// standalone mode.
    /// </summary>
    public bool? DurableStagedCommit { get; set; }

    /// <summary>
    /// Milliseconds the prepare-apply staged-base fence remembers a key's last transactionally committed
    /// head — the lost-update guard for a validated-base prepare. Because pruned memory is
    /// indistinguishable from "no commit happened", the fence also refuses any validated-base prepare from
    /// a transaction that began before this horizon, so the value must comfortably exceed the longest
    /// transaction lifetime the deployment allows or long transactions abort spuriously. Memory cost is one
    /// small entry per transactionally written key inside the horizon.
    ///
    /// <para>The same horizon bounds the committed-head ledger that the one-phase gate judges against, so
    /// it must be <b>identical on every node</b> while <see cref="OnePhaseApplyTimeValidation"/> is on:
    /// nodes with different horizons would judge the same bundled commit differently.</para>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.StagedBaseFenceRetentionMs"/>; unset keeps Kahuna's
    /// default of 600,000 ms.
    /// </summary>
    public int? StagedBaseFenceRetentionMs { get; set; }

    /// <summary>
    /// The commit admission window: how many milliseconds the timestamp of a commit may trail the time of
    /// the Raft entry that carries it. Every replica refuses an older commit when it applies the entry, and
    /// the client gets the retryable <c>CADB0502</c>; nothing was committed. After an entry at time T, no
    /// later entry of the partition can commit at or below T minus this value. Zero turns the check off.
    ///
    /// <para>While it is on, the leader of an idle data partition writes one small entry per period (half of
    /// the value, between 100 ms and 1 s), so an idle cluster keeps writing to its log.</para>
    ///
    /// <para>Two rules:</para>
    /// <list type="bullet">
    /// <item><description><b>Every node first, then the key.</b> Every node must run a Kahuna build that
    /// reads the bound before any node has this on. An older node applies a commit that the others refuse,
    /// which forks the state machine.</description></item>
    /// <item><description><b>Same value on every node.</b> The verdict follows the bound written in the
    /// entry, so different values do not fork the data, but a node with a smaller value promises that no
    /// older commit can arrive before that is true.</description></item>
    /// </list>
    ///
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.CommitAdmissionLagMs"/>; unset keeps Kahuna's default
    /// of 0 (off).
    /// </summary>
    public int? CommitAdmissionLagMs { get; set; }

    /// <summary>
    /// Milliseconds one Kahuna range-scan page may keep answering transient before the scan fails
    /// loudly with the range and cursor named, instead of retrying in silence. Must stay
    /// <b>below</b> the smallest client command deadline in front of the scan (the shipped client
    /// default is 10 s) — a budget above that deadline raises the named error into a call the
    /// client has already cancelled, so the diagnosis is never observable. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.ScanPageRetryBudgetMs"/>; unset keeps Kahuna's
    /// default of 5,000 ms.
    /// </summary>
    public int? ScanPageRetryBudgetMs { get; set; }

    /// <summary>
    /// Maximum persisted MVCC revisions Kahuna keeps per key; older revision rows are pruned by the
    /// background writer. <c>0</c> disables count-based pruning. A count bound can cut deeper into
    /// history than the PITR window and make an exact as-of backup fail closed, so prefer the age
    /// bound unless a hard per-key cap is the goal. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.PersistentRevisionRetentionCount"/>; unset keeps the
    /// CamusDB default of 0 (age-based pruning only).
    /// </summary>
    public int? PersistentRevisionRetentionCount { get; set; }

    /// <summary>
    /// Maximum age, in <b>seconds</b>, of a persisted MVCC revision before the background writer
    /// prunes its row. <c>0</c> disables age-based pruning. Every version of every row is a
    /// physical row in the KV store, so with pruning fully disabled a hot table's history — and the
    /// disk behind it — grows without bound for the life of the store. Snapshot reads older than
    /// this age are not guaranteed (a transaction or branch fork that must read further back pins
    /// its own snapshot floor, which pruning honors). When unset, CamusDB aligns the effective
    /// value with the effective PITR window so an as-of restore inside the window always finds the
    /// revisions it needs; setting it explicitly below the PITR window is rejected. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.PersistentRevisionRetentionAge"/>.
    /// </summary>
    public int? PersistentRevisionRetentionAgeSeconds { get; set; }

    /// <summary>
    /// Key count below which two adjacent ranges become eligible to merge back into one. <c>0</c>
    /// disables auto-merge and stops the periodic merge checker. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RangeMergeMinSize"/>; unset keeps Kahuna's default
    /// of 10.
    ///
    /// <para>Tune this together with the split thresholds. CamusDB inherited the default silently
    /// while both split branches were off, which was harmless only because nothing split. A merge
    /// size that is large relative to the split thresholds makes a range split and merge
    /// repeatedly.</para>
    /// </summary>
    public int? RangeMergeMinSize { get; set; }

    /// <summary>
    /// Gossips per-partition load reports (operations per second, WAL queue depth, commit wait) even
    /// when no other component consumes them. Reports already flow when
    /// <see cref="EnableLeaderBalancer"/>, <see cref="EnablePlacementRebalancer"/>, or a non-zero
    /// <see cref="ReplicationFactor"/> is set. This key exists so load splitting can read remote
    /// partition signals without switching the leader balancer on as a side effect. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.EnableLoadReports"/>.
    ///
    /// <para>Gossip alone makes the split decision correct, not effective: nothing then moves the
    /// child leader to another node, so the split costs consensus overhead and relieves nothing.
    /// <see cref="EnableLeaderBalancer"/> is what delivers the relief.</para>
    /// </summary>
    public bool? EnableLoadReports { get; set; }

    /// <summary>
    /// Server-owned root that restore destinations must be contained within. Setting it enables remote
    /// (REST) restore with destinations confined to this tree; leaving it empty keeps remote restore
    /// disabled unless <see cref="AllowUnconfinedRemoteRestore"/> is set. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.RestoreRoot"/>. Must not be blank when the key is present.
    /// </summary>
    public string? RestoreRoot { get; set; }

    /// <summary>
    /// Allows remote restore without a configured <see cref="RestoreRoot"/> (insecure — a restore may
    /// then target any absolute path). Off by default. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.AllowUnconfinedRemoteRestore"/>.
    /// </summary>
    public bool? AllowUnconfinedRemoteRestore { get; set; }

    /// <summary>
    /// Retention cap on the number of backup chains kept in the backup directory (0 = unlimited). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupRetentionMaxChains"/>. Garbage collection deletes
    /// only whole chains, keeping a valid full root for every retained leaf.
    /// </summary>
    public int? BackupRetentionMaxChains { get; set; }

    /// <summary>Retention cap on backup age, in <b>seconds</b> (0 = unlimited). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupRetentionMaxAge"/>.</summary>
    public int? BackupRetentionMaxAgeSeconds { get; set; }

    /// <summary>Retention cap on total backup bytes (0 = unlimited). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupRetentionMaxBytes"/>.</summary>
    public long? BackupRetentionMaxBytes { get; set; }

    /// <summary>How often, in <b>seconds</b>, the background backup GC reaper runs (0 = disabled; GC also
    /// runs after each backup). Maps to <see cref="Kahuna.EmbeddedKahunaOptions.BackupGcInterval"/>.</summary>
    public int? BackupGcIntervalSeconds { get; set; }

    /// <summary>Throughput budget in bytes/sec for a restore's checkpoint copy (0 = unlimited). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupRestoreThrottleBytesPerSec"/>.</summary>
    public long? BackupRestoreThrottleBytesPerSec { get; set; }

    /// <summary>
    /// Cluster identity stamped into backup manifests. Set the <b>same</b> value on every node so a
    /// restore refuses to chain artifacts produced by a different cluster (or a stale topology). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.BackupClusterId"/>. Empty on a standalone node is fine.
    /// </summary>
    public string? BackupClusterId { get; set; }

    /// <summary>
    /// Path to the HMAC-SHA-256 key file used to sign and verify backup manifests (authenticity — detects
    /// malicious replacement, not just accidental corruption). Use the <b>same</b> key file on every node,
    /// kept outside the backup directory. When unset, manifests are unsigned and a node with a key
    /// configured will refuse to restore them. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.BackupMacKeyFile"/>.
    /// Must not be blank when the key is present.
    /// </summary>
    public string? BackupMacKeyFile { get; set; }

    // ── Partition placement (replication factor) ──────────────────────────────────────────────
    // Per-partition replica placement instead of full replication. Applies at cluster bootstrap
    // only: Kahuna has no in-place migration from full replication, so restarting an existing
    // cluster with a factor set changes the configured target while already-committed ranges keep
    // their empty (full-replication) replica sets. Standalone nodes accept the keys but a factor
    // above the node count degrades gracefully to one replica per available node.

    /// <summary>
    /// Replica-set size for each data partition. <c>0</c> (Kahuna's default) keeps full
    /// replication: every voter node hosts every partition. Odd values are strongly preferred (an
    /// even factor tolerates no more failures than the next odd factor down); Kahuna logs a startup
    /// warning for even factors. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.ReplicationFactor"/>.
    /// </summary>
    public int? ReplicationFactor { get; set; }

    /// <summary>
    /// Failure-domain label for this node (rack, availability zone). When zones are configured the
    /// placement planner spreads each range's replicas across distinct zones, so a zone outage
    /// cannot take out a whole quorum. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.Zone"/>.
    /// </summary>
    public string? Zone { get; set; }

    /// <summary>
    /// Master switch for <b>ongoing</b> placement moves: repairing under-replicated ranges when a
    /// node dies, trimming over-replication, and smoothing skew as nodes join and leave. Initial
    /// placement at the configured factor is applied at bootstrap regardless of this switch. Maps
    /// to <see cref="Kahuna.EmbeddedKahunaOptions.EnablePlacementRebalancer"/>.
    /// </summary>
    public bool? EnablePlacementRebalancer { get; set; }

    /// <summary>
    /// Cadence of the placement controller pass, in milliseconds (Kahuna default 5000). Every
    /// relocation costs several passes, so this sets the floor on placement convergence speed.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.PlacementPassInterval"/>.
    /// </summary>
    public int? PlacementPassIntervalMs { get; set; }

    /// <summary>
    /// New replica moves initiated per controller pass across all priorities — the blast radius of
    /// a bad plan (Kahuna default 4). Keep it at or above repairs + transfers, or it binds first
    /// and starves repairs. Maps to <see cref="Kahuna.EmbeddedKahunaOptions.MaxReplicaMovesPerPass"/>.
    /// </summary>
    public int? MaxReplicaMovesPerPass { get; set; }

    /// <summary>
    /// In-flight replica backfills initiated by <b>balance</b> moves (Kahuna default 1) — caps
    /// concurrent skew-smoothing so it never starves client traffic. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.MaxConcurrentReplicaTransfers"/>.
    /// </summary>
    public int? MaxConcurrentReplicaTransfers { get; set; }

    /// <summary>
    /// In-flight <b>repair</b> moves: re-replicating under-replicated ranges and shedding replicas
    /// stranded on departed nodes (Kahuna default 3). Budgeted separately from balance transfers so
    /// restoring durability is never serialized behind cosmetic rebalancing. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.MaxConcurrentReplicaRepairs"/>.
    /// </summary>
    public int? MaxConcurrentReplicaRepairs { get; set; }

    /// <summary>
    /// Per-node replica-count imbalance tolerated above the even spread before balancing moves are
    /// planned (Kahuna default 1). Under-replicated ranges bypass the deadband. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.ReplicaCountDeadband"/>.
    /// </summary>
    public int? ReplicaCountDeadband { get; set; }

    /// <summary>
    /// Upper bound, in milliseconds, on how long a graceful decommission waits for the leaving
    /// node's replicas to be evacuated onto survivors before the removal commits anyway (Kahuna
    /// default 120000). Only one node may drain at a time. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.DecommissionDrainTimeout"/>.
    /// </summary>
    public int? DecommissionDrainTimeoutMs { get; set; }

    // ── Raft leader balancing ─────────────────────────────────────────────────────────────────
    // Spreads partition leadership (which replica leads, as opposed to which nodes hold a range)
    // across the cluster by load reports. Off by default in Kahuna; the placement rebalancer does
    // not require it — placement runs its own controller pass on its own interval.

    /// <summary>
    /// Enables the Raft leader balancer. Set the same value on every node. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.EnableLeaderBalancer"/>.
    /// </summary>
    public bool? EnableLeaderBalancer { get; set; }

    /// <summary>
    /// How often the balancing pass runs, in milliseconds (Kahuna default 30000). Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.LeaderBalancerInterval"/>.
    /// </summary>
    public int? LeaderBalancerIntervalMs { get; set; }

    /// <summary>
    /// How often each node publishes its load report, in milliseconds (Kahuna default 5000). Maps
    /// to <see cref="Kahuna.EmbeddedKahunaOptions.LeaderBalancerReportInterval"/>.
    /// </summary>
    public int? LeaderBalancerReportIntervalMs { get; set; }

    /// <summary>
    /// Age, in milliseconds, past which a node's load report is ignored by the balancer (Kahuna
    /// default 20000). Must exceed the report interval or every report expires before it is read.
    /// Maps to <see cref="Kahuna.EmbeddedKahunaOptions.LeaderBalancerReportTtl"/>.
    /// </summary>
    public int? LeaderBalancerReportTtlMs { get; set; }

    /// <summary>
    /// Minimum time, in milliseconds, a partition keeps its leader before the balancer may move
    /// leadership again (Kahuna default 5000) — damping against leadership thrash. Maps to
    /// <see cref="Kahuna.EmbeddedKahunaOptions.MinLeaderStability"/>.
    /// </summary>
    public int? MinLeaderStabilityMs { get; set; }

    /// <summary>
    /// Returns an independent copy. <see cref="CamusDBOptions"/> is immutable, but this class is a
    /// YAML-bound settings object with ordinary setters, so holding the deserialized instance directly
    /// would leave one mutable object reachable from every options value derived by <c>with</c> —
    /// a single mutation would then be visible to engines meant to be configured independently.
    /// A memberwise copy suffices: every property is a scalar or a string.
    /// </summary>
    internal KahunaOptionsConfig Copy() => (KahunaOptionsConfig)MemberwiseClone();

    /// <summary>
    /// Validates allow-listed Kahuna fields. Called from <see cref="ConfigDefinition.Validate"/>.
    /// </summary>
    public void Validate()
    {
        ValidateStorage(Storage, "kahuna.storage");
        ValidateStorage(WalStorage, "kahuna.wal_storage");

        if (RaftLostAcknowledgedEntriesPolicy is not (null or "quarantine" or "accept_and_log"))
            throw InvalidConfig($"'kahuna.raft_lost_acknowledged_entries_policy' must be 'quarantine' or 'accept_and_log', got '{RaftLostAcknowledgedEntriesPolicy}'");

        if (RaftSnapshotTransferStepTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.raft_snapshot_transfer_step_timeout_ms' must be > 0, got {RaftSnapshotTransferStepTimeoutMs}");

        if (RaftMaxClockOffsetMs is < 0 or (> 0 and <= RaftRestoredClockLeadMs))
            throw InvalidConfig(
                $"'kahuna.raft_max_clock_offset_ms' must be above {RaftRestoredClockLeadMs}, or 0 for no limit, got {RaftMaxClockOffsetMs}. " +
                "The clock of a healthy node can be that far ahead after a restart");

        if (RaftSnapshotMaxPendingBytes is <= 0)
            throw InvalidConfig($"'kahuna.raft_snapshot_max_pending_bytes' must be > 0, got {RaftSnapshotMaxPendingBytes}");

        if (StorageCompactionRateMbps is < 0)
            throw InvalidConfig($"'kahuna.storage_compaction_rate_mbps' must be >= 0, got {StorageCompactionRateMbps}");

        if (StorageMaxBackgroundCompactions is < 0)
            throw InvalidConfig($"'kahuna.storage_max_background_compactions' must be >= 0, got {StorageMaxBackgroundCompactions}");

        if (SolariumEnvironment is not (null or "default" or "io_uring"))
            throw InvalidConfig($"'kahuna.solarium_environment' must be 'default' or 'io_uring', got '{SolariumEnvironment}'");

        if (WalGroupCommitLingerMs is < 0)
            throw InvalidConfig($"'kahuna.wal_group_commit_linger_ms' must be >= 0, got {WalGroupCommitLingerMs}");

        ValidateWalShardTuning();

        if (DefaultTransactionTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.default_transaction_timeout_ms' must be > 0, got {DefaultTransactionTimeoutMs}");

        if (MaxTransactionTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.max_transaction_timeout_ms' must be > 0, got {MaxTransactionTimeoutMs}");

        if (MaxConcurrentSessions is < 0)
            throw InvalidConfig($"'kahuna.max_concurrent_sessions' must be >= 0, got {MaxConcurrentSessions}");

        // Kahuna rejects a non-positive budget at startup — it would resolve every unconstrained
        // request to zero and refuse admission before a caller could ever be queued. Fail here, where
        // the offending key is named, rather than letting the node throw on boot.
        if (DefaultAdmissionWaitMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.default_admission_wait_ms' must be > 0, got {DefaultAdmissionWaitMs}; " +
                "a non-positive budget refuses admission before a caller can be queued");

        if (MaxAdmissionWaitMs is <= 0)
            throw InvalidConfig($"'kahuna.max_admission_wait_ms' must be > 0, got {MaxAdmissionWaitMs}");

        // The maximum clamps every caller, including one that asked for nothing and got the default,
        // so a maximum below the default silently truncates the default it is paired with.
        if (DefaultAdmissionWaitMs is int defaultWait && MaxAdmissionWaitMs is int maxWait && defaultWait > maxWait)
            throw InvalidConfig(
                $"'kahuna.default_admission_wait_ms' ({defaultWait}) must be <= " +
                $"'kahuna.max_admission_wait_ms' ({maxWait})");

        if (TransactionPriorityReservedSlots is < 0)
            throw InvalidConfig(
                $"'kahuna.transaction_priority_reserved_slots' must be >= 0, got {TransactionPriorityReservedSlots}");

        if (TransactionPriorityAgingThreshold is < 0)
            throw InvalidConfig(
                $"'kahuna.transaction_priority_aging_threshold' must be >= 0, got {TransactionPriorityAgingThreshold}");

        if (TransactionPriorityMaxQueued is < 0)
            throw InvalidConfig(
                $"'kahuna.transaction_priority_max_queued' must be >= 0, got {TransactionPriorityMaxQueued}");

        // A reserve at or above the ceiling leaves ordinary work no capacity at all: the gate would
        // admit High/Critical only and queue every Normal transaction until aging promoted it. That is
        // a misconfiguration rather than a valid tuning, so reject it instead of deadlocking the node.
        if (MaxConcurrentSessions is int ceiling and > 0 &&
            TransactionPriorityReservedSlots is int reserved && reserved >= ceiling)
            throw InvalidConfig(
                $"'kahuna.transaction_priority_reserved_slots' ({reserved}) must be less than " +
                $"'kahuna.max_concurrent_sessions' ({ceiling}), or ordinary transactions can never start");

        if (DefaultTransactionTimeoutMs is int defaultTimeout && MaxTransactionTimeoutMs is int maxTimeout && defaultTimeout > maxTimeout)
            throw InvalidConfig(
                $"'kahuna.default_transaction_timeout_ms' ({defaultTimeout}) must be <= 'kahuna.max_transaction_timeout_ms' ({maxTimeout})");

        if (LocksWorkers is <= 0)
            throw InvalidConfig($"'kahuna.locks_workers' must be > 0, got {LocksWorkers}");

        if (KeyValueWorkers is <= 0)
            throw InvalidConfig($"'kahuna.key_value_workers' must be > 0, got {KeyValueWorkers}");

        if (BackgroundWriterWorkers is <= 0)
            throw InvalidConfig($"'kahuna.background_writer_workers' must be > 0, got {BackgroundWriterWorkers}");

        if (ReadIoThreads is <= 0)
            throw InvalidConfig($"'kahuna.read_io_threads' must be > 0, got {ReadIoThreads}");

        if (WriteIoThreads is <= 0)
            throw InvalidConfig($"'kahuna.write_io_threads' must be > 0, got {WriteIoThreads}");

        if (StartElectionTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.start_election_timeout_ms' must be > 0, got {StartElectionTimeoutMs}");

        if (EndElectionTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.end_election_timeout_ms' must be > 0, got {EndElectionTimeoutMs}");

        if (StartElectionTimeoutMs is int start && EndElectionTimeoutMs is int end && start >= end)
            throw InvalidConfig(
                $"'kahuna.start_election_timeout_ms' ({start}) must be < 'kahuna.end_election_timeout_ms' ({end})");

        if (StartElectionTimeoutIncrementMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.start_election_timeout_increment_ms' must be > 0, got {StartElectionTimeoutIncrementMs}");

        if (EndElectionTimeoutIncrementMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.end_election_timeout_increment_ms' must be > 0, got {EndElectionTimeoutIncrementMs}");

        if (HeartbeatIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.heartbeat_interval_ms' must be > 0, got {HeartbeatIntervalMs}");

        if (RecentHeartbeatMs is <= 0)
            throw InvalidConfig($"'kahuna.recent_heartbeat_ms' must be > 0, got {RecentHeartbeatMs}");

        // Check the EFFECTIVE pair, not just the provided keys. An explicit window against an unset
        // cadence (or the reverse) is the case that gets this wrong, and Kommander refuses the pair when
        // the node is constructed — a startup RaftException instead of a named configuration error.
        int effectiveHeartbeat = HeartbeatIntervalMs ?? DefaultHeartbeatIntervalMs;
        int effectiveRecentHeartbeat = RecentHeartbeatMs ?? effectiveHeartbeat / DefaultRecentHeartbeatDivisor;
        if (effectiveRecentHeartbeat >= effectiveHeartbeat)
            throw InvalidConfig(
                $"effective 'kahuna.recent_heartbeat_ms' ({effectiveRecentHeartbeat}) must be < " +
                $"'kahuna.heartbeat_interval_ms' ({effectiveHeartbeat}); a de-dup window at or above the " +
                "heartbeat cadence suppresses every timer-driven heartbeat");

        if (VotingTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.voting_timeout_ms' must be > 0, got {VotingTimeoutMs}");

        if (MaxEntriesPerActor is <= 0)
            throw InvalidConfig($"'kahuna.max_entries_per_actor' must be > 0, got {MaxEntriesPerActor}");

        if (MaxBytesPerActor is <= 0)
            throw InvalidConfig($"'kahuna.max_bytes_per_actor' must be > 0, got {MaxBytesPerActor}");

        if (CacheEntryTtlMs is <= 0)
            throw InvalidConfig($"'kahuna.cache_entry_ttl_ms' must be > 0, got {CacheEntryTtlMs}");

        if (CacheEntriesToRemove is <= 0)
            throw InvalidConfig($"'kahuna.cache_entries_to_remove' must be > 0, got {CacheEntriesToRemove}");

        if (CollectionIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.collection_interval_ms' must be > 0, got {CollectionIntervalMs}");

        if (CompactEveryOperations is <= 0)
            throw InvalidConfig($"'kahuna.compact_every_operations' must be > 0, got {CompactEveryOperations}");

        if (CompactNumberEntries is <= 0)
            throw InvalidConfig($"'kahuna.compact_number_entries' must be > 0, got {CompactNumberEntries}");

        if (MaxEntriesPerCompaction is <= 0)
            throw InvalidConfig($"'kahuna.max_entries_per_compaction' must be > 0, got {MaxEntriesPerCompaction}");

        if (RocksdbSharedMemoryBudgetMb is <= 0)
            throw InvalidConfig($"'kahuna.rocksdb_shared_memory_budget_mb' must be > 0, got {RocksdbSharedMemoryBudgetMb}");

        if (KeyValueWriteMaxInFlightBatchesPerPartition is < 1 or > 64)
            throw InvalidConfig($"'kahuna.key_value_write_max_in_flight_batches_per_partition' must be in 1..64, got {KeyValueWriteMaxInFlightBatchesPerPartition}");

        if (KeyValueWritePostCompletionHoldMs is < 0 or > 1000)
            throw InvalidConfig($"'kahuna.key_value_write_post_completion_hold_ms' must be in 0..1000, got {KeyValueWritePostCompletionHoldMs}");

        if (KeyValueWriteLingerMs is < 0 or > 1000)
            throw InvalidConfig($"'kahuna.key_value_write_linger_ms' must be in 0..1000, got {KeyValueWriteLingerMs}");

        if (KeyValueWriteMaxBatchItems is < 1 or > 65536)
            throw InvalidConfig($"'kahuna.key_value_write_max_batch_items' must be in 1..65536, got {KeyValueWriteMaxBatchItems}");

        if (RocksdbSharedMemtableBudgetMb is <= 0)
            throw InvalidConfig($"'kahuna.rocksdb_shared_memtable_budget_mb' must be > 0, got {RocksdbSharedMemtableBudgetMb}");

        if (RocksdbSharedMemtableBudgetMb is int memtable && RocksdbSharedMemoryBudgetMb is int total && memtable > total)
            throw InvalidConfig(
                $"'kahuna.rocksdb_shared_memtable_budget_mb' ({memtable}) must be <= 'kahuna.rocksdb_shared_memory_budget_mb' ({total})");

        if (BackupDir is not null && string.IsNullOrWhiteSpace(BackupDir))
            throw InvalidConfig("'kahuna.backup_dir' must not be blank when set (omit the key to disable backups)");

        if (PitrWindowSeconds is <= 0)
            throw InvalidConfig($"'kahuna.pitr_window_seconds' must be > 0, got {PitrWindowSeconds}");

        if (PitrWindowSeconds is int window && window > 21600)
            throw InvalidConfig($"'kahuna.pitr_window_seconds' must be <= 21600 (6 hours), got {window}");

        if (BaseSnapshotIntervalSeconds is <= 0)
            throw InvalidConfig($"'kahuna.base_snapshot_interval_seconds' must be > 0, got {BaseSnapshotIntervalSeconds}");

        // Cross-check the EFFECTIVE pair, not just the provided keys. Kahuna requires
        // BaseSnapshotInterval <= PitrWindow; if we only compared when both YAML keys are present, a
        // one-sided override (e.g. pitr_window_seconds=600 while base-snapshot keeps its 1800s default)
        // would slip past CamusDB and only blow up at Kahuna startup. Fill the unset side with the same
        // defaults EmbeddedKahunaOptions uses (PitrWindow 1h, BaseSnapshotInterval 30m).
        int effectiveWindow = PitrWindowSeconds ?? DefaultPitrWindowSeconds;
        int effectiveSnapshot = BaseSnapshotIntervalSeconds ?? DefaultBaseSnapshotIntervalSeconds;
        if (effectiveSnapshot > effectiveWindow)
            throw InvalidConfig(
                $"effective 'kahuna.base_snapshot_interval_seconds' ({effectiveSnapshot}) must be <= " +
                $"'kahuna.pitr_window_seconds' ({effectiveWindow}); set both when lowering the window below " +
                $"the {DefaultBaseSnapshotIntervalSeconds}s default snapshot interval");

        if (RangeSplitThreshold is < 0)
            throw InvalidConfig($"'kahuna.range_split_threshold' must be >= 0 (0 disables auto-split), got {RangeSplitThreshold}");

        if (RangeSplitMinRangeSize is < 1)
            throw InvalidConfig($"'kahuna.range_split_min_range_size' must be >= 1, got {RangeSplitMinRangeSize}");

        // A range cannot be split into two halves that each hold minRangeSize keys unless it holds at
        // least twice that many, so a threshold below 2*minRangeSize describes a split that can never
        // be granted — the checker would sample, refuse, and back off forever. Rejecting it here turns
        // a silently inert configuration into a startup error.
        if (RangeSplitThreshold is int splitThreshold and > 0
            && splitThreshold < 2 * (RangeSplitMinRangeSize ?? DefaultRangeSplitMinRangeSize))
            throw InvalidConfig(
                $"'kahuna.range_split_threshold' ({splitThreshold}) must be >= twice " +
                $"'kahuna.range_split_min_range_size' ({RangeSplitMinRangeSize ?? DefaultRangeSplitMinRangeSize}), " +
                "or no range can ever satisfy the split policy");

        // ── The load branch ───────────────────────────────────────────────────────────────────
        // Each rule below rejects a configuration that cannot fire, rather than let the node start
        // and do nothing. Every one of these reads as "the feature is broken" to an operator.

        if (RangeSplitLoadThreshold is < 0)
            throw InvalidConfig(
                $"'kahuna.range_split_load_threshold' must be >= 0 (0 disables load-based auto-split), got {RangeSplitLoadThreshold}");

        if (RangeSplitLoadMinQueueDepth is < 0)
            throw InvalidConfig($"'kahuna.range_split_load_min_queue_depth' must be >= 0, got {RangeSplitLoadMinQueueDepth}");

        if (RangeSplitLoadMinCommitWaitMs is < 0)
            throw InvalidConfig(
                $"'kahuna.range_split_load_min_commit_wait_ms' must be >= 0 (0 disables the commit-wait gate), got {RangeSplitLoadMinCommitWaitMs}");

        if (RangeSplitLoadWindowMs is <= 0)
            throw InvalidConfig($"'kahuna.range_split_load_window_ms' must be > 0, got {RangeSplitLoadWindowMs}");

        if (RangeSplitLoadPollIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.range_split_load_poll_interval_ms' must be > 0, got {RangeSplitLoadPollIntervalMs}");

        if (RangeSplitIndivisibleCooldownMs is < 0)
            throw InvalidConfig($"'kahuna.range_split_indivisible_cooldown_ms' must be >= 0, got {RangeSplitIndivisibleCooldownMs}");

        if (RangeMergeMinSize is < 0)
            throw InvalidConfig($"'kahuna.range_merge_min_size' must be >= 0 (0 disables auto-merge), got {RangeMergeMinSize}");

        // An imbalance ceiling at or below 0.5 refuses every split, because no split can put less
        // than half the writes on its heavier child. Above 1.0 it refuses none, which turns the
        // indivisibility guard off and lets a single hot key split its range forever.
        if (RangeSplitLoadImbalanceMax is double imbalanceMax && (imbalanceMax <= 0.5 || imbalanceMax > 1.0))
            throw InvalidConfig(
                $"'kahuna.range_split_load_imbalance_max' must be > 0.5 and <= 1.0, got {imbalanceMax}");

        // The predicate is sampled at the poll interval and must hold for the whole window. A poll
        // that is slower than the window never produces two consecutive positive samples, so the
        // window is never observed as sustained and no split ever fires. Compare the EFFECTIVE pair,
        // so a window lowered below the 5000 ms default poll interval is caught with the interval
        // key untouched.
        int effectiveLoadWindow = RangeSplitLoadWindowMs ?? DefaultRangeSplitLoadWindowMs;
        int effectiveLoadPoll = RangeSplitLoadPollIntervalMs ?? DefaultRangeSplitLoadPollIntervalMs;
        if (effectiveLoadPoll >= effectiveLoadWindow)
            throw InvalidConfig(
                $"effective 'kahuna.range_split_load_poll_interval_ms' ({effectiveLoadPoll}) must be < " +
                $"'kahuna.range_split_load_window_ms' ({effectiveLoadWindow}), or the load predicate can never " +
                "be observed as sustained and no split can ever fire");

        if (RangeMoveSettleTimeoutMs is < 0)
            throw InvalidConfig(
                $"'kahuna.range_move_settle_timeout_ms' must be >= 0 (0 disables the drain wait), got {RangeMoveSettleTimeoutMs}");

        if (TransactionOutcomeRetentionTtlMs is < 0)
            throw InvalidConfig(
                "'kahuna.transaction_outcome_retention_ttl_ms' must be >= 0 (0 disables age pruning, leaving " +
                $"the size cap as the only bound), got {TransactionOutcomeRetentionTtlMs}");

        if (TransactionOutcomeRetentionMax is < 0)
            throw InvalidConfig(
                $"'kahuna.transaction_outcome_retention_max' must be >= 0, got {TransactionOutcomeRetentionMax}");

        // The fence horizon is also the ledger horizon the one-phase apply-time gate judges against, and
        // both read this one value. Zero or negative is not "no fence" — it is a horizon every live
        // transaction already began before, which turns every validated-base prepare into a conflict abort.
        if (StagedBaseFenceRetentionMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.staged_base_fence_retention_ms' must be > 0, got {StagedBaseFenceRetentionMs}");

        if (CommitAdmissionLagMs is < 0 or > MaxCommitAdmissionLagMs)
            throw InvalidConfig(
                $"'kahuna.commit_admission_lag_ms' must be between 0 (off) and {MaxCommitAdmissionLagMs}, got {CommitAdmissionLagMs}");

        // Must be positive: a non-positive budget would restore the unbounded silent scan retry loop this
        // setting exists to rule out.
        if (ScanPageRetryBudgetMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.scan_page_retry_budget_ms' must be > 0, got {ScanPageRetryBudgetMs}");

        if (PersistentRevisionRetentionCount is < 0)
            throw InvalidConfig(
                $"'kahuna.persistent_revision_retention_count' must be >= 0 (0 disables count-based pruning), got {PersistentRevisionRetentionCount}");

        if (PersistentRevisionRetentionAgeSeconds is < 0)
            throw InvalidConfig(
                $"'kahuna.persistent_revision_retention_age_seconds' must be >= 0 (0 disables age-based pruning), got {PersistentRevisionRetentionAgeSeconds}");

        // An explicit age below the effective PITR window prunes revision history that an exact
        // as-of restore inside the window may still need; the backup machinery then fails closed.
        // Compare the EFFECTIVE window (same reasoning as the base-snapshot cross-check above).
        if (PersistentRevisionRetentionAgeSeconds is int retentionAge && retentionAge > 0
            && retentionAge < (PitrWindowSeconds ?? DefaultPitrWindowSeconds))
            throw InvalidConfig(
                $"'kahuna.persistent_revision_retention_age_seconds' ({retentionAge}) must be >= the effective " +
                $"'kahuna.pitr_window_seconds' ({PitrWindowSeconds ?? DefaultPitrWindowSeconds}): pruning below the " +
                "PITR window deletes revision history an as-of restore inside the window may need");

        if (RangeSplitSettleWindowMs is <= 0)
            throw InvalidConfig(
                $"'kahuna.range_split_settle_window_ms' must be > 0, got {RangeSplitSettleWindowMs}");

        // Kahuna refuses a settle window shorter than the leader-stability window: a child could
        // otherwise be re-split before the balancer is permitted to move its leader. That check runs
        // in the Kahuna node constructor and raises an ArgumentException, so catching the pair here
        // turns a startup crash into a named configuration error.
        int effectiveSettleWindow = RangeSplitSettleWindowMs ?? DefaultRangeSplitSettleWindowMs;
        int effectiveLeaderStability = MinLeaderStabilityMs ?? DefaultMinLeaderStabilityMs;
        if (effectiveLeaderStability > 0 && effectiveSettleWindow < effectiveLeaderStability)
            throw InvalidConfig(
                $"effective 'kahuna.range_split_settle_window_ms' ({effectiveSettleWindow}) must be >= " +
                $"'kahuna.min_leader_stability_ms' ({effectiveLeaderStability}), or a fresh child range can be " +
                "re-split before the leader balancer may move its leader");

        if (RestoreRoot is not null && string.IsNullOrWhiteSpace(RestoreRoot))
            throw InvalidConfig("'kahuna.restore_root' must not be blank when set (omit the key to disable confined remote restore)");

        if (BackupMacKeyFile is not null && string.IsNullOrWhiteSpace(BackupMacKeyFile))
            throw InvalidConfig("'kahuna.backup_mac_key_file' must not be blank when set (omit the key to disable manifest signing)");

        if (BackupRetentionMaxChains is < 0)
            throw InvalidConfig($"'kahuna.backup_retention_max_chains' must be >= 0, got {BackupRetentionMaxChains}");

        if (BackupRetentionMaxAgeSeconds is < 0)
            throw InvalidConfig($"'kahuna.backup_retention_max_age_seconds' must be >= 0, got {BackupRetentionMaxAgeSeconds}");

        if (BackupRetentionMaxBytes is < 0)
            throw InvalidConfig($"'kahuna.backup_retention_max_bytes' must be >= 0, got {BackupRetentionMaxBytes}");

        if (BackupGcIntervalSeconds is < 0)
            throw InvalidConfig($"'kahuna.backup_gc_interval_seconds' must be >= 0, got {BackupGcIntervalSeconds}");

        if (BackupRestoreThrottleBytesPerSec is < 0)
            throw InvalidConfig($"'kahuna.backup_restore_throttle_bytes_per_sec' must be >= 0, got {BackupRestoreThrottleBytesPerSec}");

        if (ReplicationFactor is < 0)
            throw InvalidConfig($"'kahuna.replication_factor' must be >= 0 (0 keeps full replication), got {ReplicationFactor}");

        if (Zone is not null && string.IsNullOrWhiteSpace(Zone))
            throw InvalidConfig("'kahuna.zone' must not be blank when set (omit the key for zone-unaware placement)");

        if (PlacementPassIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.placement_pass_interval_ms' must be > 0, got {PlacementPassIntervalMs}");

        if (MaxReplicaMovesPerPass is <= 0)
            throw InvalidConfig($"'kahuna.max_replica_moves_per_pass' must be > 0, got {MaxReplicaMovesPerPass}");

        if (MaxConcurrentReplicaTransfers is <= 0)
            throw InvalidConfig($"'kahuna.max_concurrent_replica_transfers' must be > 0, got {MaxConcurrentReplicaTransfers}");

        if (MaxConcurrentReplicaRepairs is <= 0)
            throw InvalidConfig($"'kahuna.max_concurrent_replica_repairs' must be > 0, got {MaxConcurrentReplicaRepairs}");

        if (ReplicaCountDeadband is < 0)
            throw InvalidConfig($"'kahuna.replica_count_deadband' must be >= 0, got {ReplicaCountDeadband}");

        if (DecommissionDrainTimeoutMs is <= 0)
            throw InvalidConfig($"'kahuna.decommission_drain_timeout_ms' must be > 0, got {DecommissionDrainTimeoutMs}");

        if (LeaderBalancerIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.leader_balancer_interval_ms' must be > 0, got {LeaderBalancerIntervalMs}");

        if (LeaderBalancerReportIntervalMs is <= 0)
            throw InvalidConfig($"'kahuna.leader_balancer_report_interval_ms' must be > 0, got {LeaderBalancerReportIntervalMs}");

        if (LeaderBalancerReportTtlMs is <= 0)
            throw InvalidConfig($"'kahuna.leader_balancer_report_ttl_ms' must be > 0, got {LeaderBalancerReportTtlMs}");

        if (MinLeaderStabilityMs is <= 0)
            throw InvalidConfig($"'kahuna.min_leader_stability_ms' must be > 0, got {MinLeaderStabilityMs}");

        // A TTL at or below the publishing cadence expires every report before the balancer can read
        // it, which silently disables balancing while looking configured. Cross-check the EFFECTIVE
        // pair so a one-sided override is caught (Kahuna defaults: report every 5 s, TTL 20 s).
        int effectiveReportInterval = LeaderBalancerReportIntervalMs ?? DefaultLeaderBalancerReportIntervalMs;
        int effectiveReportTtl = LeaderBalancerReportTtlMs ?? DefaultLeaderBalancerReportTtlMs;
        if (effectiveReportTtl <= effectiveReportInterval)
            throw InvalidConfig(
                $"effective 'kahuna.leader_balancer_report_ttl_ms' ({effectiveReportTtl}) must be > " +
                $"'kahuna.leader_balancer_report_interval_ms' ({effectiveReportInterval}), " +
                "or every load report expires before the balancer reads it");
    }

    // Kahuna's own upper bound for the commit admission lag; its validator refuses a larger value at start.
    private const int MaxCommitAdmissionLagMs = 3_600_000;

    // Match EmbeddedKahunaOptions defaults (PitrWindow 1h, BaseSnapshotInterval 30m) so the effective
    // cross-check above reflects what the node will actually run with when a key is left unset.
    private const int DefaultPitrWindowSeconds = 3600;
    private const int DefaultBaseSnapshotIntervalSeconds = 1800;

    // Kahuna's EmbeddedKahunaOptions heartbeat cadence, and the divisor it derives the de-dup window
    // with while that window is unset (a quarter of the cadence). Both are needed to cross-check a pair
    // where only one of the two keys was written down.
    private const int DefaultHeartbeatIntervalMs = 100;
    private const int DefaultRecentHeartbeatDivisor = 4;

    // Kahuna's own RangeSplitMinRangeSize default, used to cross-check a threshold supplied without it.
    private const int DefaultRangeSplitMinRangeSize = 10;

    // Kahuna's load-branch defaults, used to cross-check a one-sided poll/window override and a
    // settle window supplied without the leader-stability window it must cover.
    private const int DefaultRangeSplitLoadWindowMs = 15_000;
    private const int DefaultRangeSplitLoadPollIntervalMs = 5_000;
    private const int DefaultRangeSplitSettleWindowMs = 10_000;

    // Kahuna's leader-balancer report defaults, used to cross-check a one-sided TTL/interval override.
    private const int DefaultLeaderBalancerReportIntervalMs = 5_000;
    private const int DefaultLeaderBalancerReportTtlMs = 20_000;
    private const int DefaultMinLeaderStabilityMs = 5_000;

    /// <summary>
    /// Range-checks the eight <c>kahuna.wal_shard_*</c> keys and cross-checks the two groups that only
    /// make sense together.
    ///
    /// <para>Kommander's <c>RocksDbWAL</c> and Kahuna's own validator both guard these values, so
    /// nothing invalid could actually reach RocksDB. What they cannot do is name the key the operator
    /// wrote: those messages name a Kommander property or a Kahuna option. Checking here turns a
    /// startup crash naming <c>ShardMaxWriteBufferNumber</c> into a configuration error naming
    /// <c>kahuna.wal_shard_max_write_buffer_number</c>.</para>
    ///
    /// <para>The two cross-checks evaluate the <b>effective</b> values, substituting Kommander's
    /// defaults for whatever was left unset. A partial override is the realistic mistake — raising
    /// the merge count alone, or the slowdown trigger alone — and against the unset neighbours it can
    /// form an invalid combination while neither key looks wrong on its own.</para>
    /// </summary>
    private void ValidateWalShardTuning()
    {
        ValidateShardSizeMb(WalShardWriteBufferSizeMb, "kahuna.wal_shard_write_buffer_size_mb");
        ValidateShardSizeMb(WalShardMaxBytesForLevelBaseMb, "kahuna.wal_shard_max_bytes_for_level_base_mb");

        ValidateShardCount(WalShardMinWriteBufferNumberToMerge, "kahuna.wal_shard_min_write_buffer_number_to_merge");
        ValidateShardCount(WalShardMaxWriteBufferNumber, "kahuna.wal_shard_max_write_buffer_number");
        ValidateShardCount(WalShardLevel0FileNumCompactionTrigger, "kahuna.wal_shard_level0_file_num_compaction_trigger");
        ValidateShardCount(WalShardLevel0SlowdownWritesTrigger, "kahuna.wal_shard_level0_slowdown_writes_trigger");
        ValidateShardCount(WalShardLevel0StopWritesTrigger, "kahuna.wal_shard_level0_stop_writes_trigger");

        int merge = WalShardMinWriteBufferNumberToMerge ?? DefaultWalShardMinWriteBufferNumberToMerge;
        int maxBuffers = WalShardMaxWriteBufferNumber ?? DefaultWalShardMaxWriteBufferNumber;

        if (maxBuffers <= merge)
            throw InvalidConfig(
                $"effective 'kahuna.wal_shard_max_write_buffer_number' ({maxBuffers}) must be > effective " +
                $"'kahuna.wal_shard_min_write_buffer_number_to_merge' ({merge}), or a flush claims every " +
                "memtable and each rotation write-stalls the Raft log until that flush finishes");

        int trigger = WalShardLevel0FileNumCompactionTrigger ?? DefaultWalShardLevel0FileNumCompactionTrigger;
        int slowdown = WalShardLevel0SlowdownWritesTrigger ?? DefaultWalShardLevel0SlowdownWritesTrigger;
        int stop = WalShardLevel0StopWritesTrigger ?? DefaultWalShardLevel0StopWritesTrigger;

        if (trigger >= slowdown || slowdown >= stop)
            throw InvalidConfig(
                "the effective Raft WAL L0 triggers must be strictly increasing, but " +
                $"'kahuna.wal_shard_level0_file_num_compaction_trigger' ({trigger}) < " +
                $"'kahuna.wal_shard_level0_slowdown_writes_trigger' ({slowdown}) < " +
                $"'kahuna.wal_shard_level0_stop_writes_trigger' ({stop}) does not hold, so writers would be " +
                "slowed or stopped before compaction is ever asked to run");
    }

    private static void ValidateShardSizeMb(int? value, string field)
    {
        // The upper bound is 64 GiB: far above any sane flush unit, and low enough that the MiB-to-byte
        // conversion Kahuna performs cannot overflow a long.
        if (value is < 1 or > 65536)
            throw InvalidConfig($"'{field}' must be between 1 and 65536 MiB, got {value}");
    }

    private static void ValidateShardCount(int? value, string field)
    {
        if (value is < 1 or > 64)
            throw InvalidConfig($"'{field}' must be between 1 and 64, got {value}");
    }

    // Kommander's RocksDbWalTuning defaults, used to cross-check a one-sided override of either
    // group above. Mirrored rather than read from RocksDbWalTuning.Default because CamusDB.Core does
    // not reference Kommander directly, only Kahuna; if Kommander retunes one, Kahuna's own validator
    // and RocksDbWAL still hold the line, and this check only becomes less precise, never wrong about
    // a value the operator wrote.
    private const int DefaultWalShardMinWriteBufferNumberToMerge = 2;
    private const int DefaultWalShardMaxWriteBufferNumber = 4;
    private const int DefaultWalShardLevel0FileNumCompactionTrigger = 8;
    private const int DefaultWalShardLevel0SlowdownWritesTrigger = 28;
    private const int DefaultWalShardLevel0StopWritesTrigger = 44;

    private static void ValidateStorage(string? value, string field)
    {
        if (value is null)
            return;

        if (value is not ("memory" or "sqlite" or "rocksdb" or "solarium"))
            throw InvalidConfig($"'{field}' must be 'memory', 'sqlite', 'rocksdb', or 'solarium', got '{value}'");
    }

    private static CamusDBException InvalidConfig(string message)
        => new(CamusDBErrorCodes.InvalidConfig, message);
}
