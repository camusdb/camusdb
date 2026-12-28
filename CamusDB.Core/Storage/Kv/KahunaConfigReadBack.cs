/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Config.Models;
using Kahuna;

namespace CamusDB.Core.Storage.Kv;

/// <summary>
/// The engine field that one <c>kahuna.*</c> key sets, and a reader that gives the field's value back
/// in the key's own type and unit.
/// </summary>
/// <param name="EngineProperty">The <see cref="EmbeddedKahunaOptions"/> property that
/// <see cref="EmbeddedKahunaOptionsBuilder.ApplyOverrides"/> writes for the key. It is also the name
/// <c>GET /v1/engine-settings</c> reports the value under.</param>
/// <param name="Read">Reads the field from a built options instance and converts it to the key's unit
/// (for example a <see cref="TimeSpan"/> to whole milliseconds for a <c>*_ms</c> key). Null means the
/// field is unset and the node uses the default of the library that reads it.</param>
internal sealed record KahunaSettingField(string EngineProperty, Func<EmbeddedKahunaOptions, object?> Read);

/// <summary>
/// The inverse of <see cref="EmbeddedKahunaOptionsBuilder.ApplyOverrides"/>: for each property of
/// <see cref="KahunaOptionsConfig"/>, the <see cref="EmbeddedKahunaOptions"/> field it sets and how to
/// read that field back in the key's unit.
///
/// <para><c>SHOW VARIABLES</c> uses it to report the value a node runs with for every <c>kahuna.*</c>
/// key. A key the operator did not set is null in <see cref="KahunaOptionsConfig"/>, while the node runs
/// with the value of CamusDB's mode baseline or of Kahuna's own default. Only the built options hold
/// that value.</para>
///
/// <para>The map is written by hand because the names and units differ between the two types
/// (<c>heartbeat_interval_ms</c> sets the <see cref="TimeSpan"/> <c>HeartbeatInterval</c>,
/// <c>storage_compaction_rate_mbps</c> sets a byte rate). When you add a key to
/// <see cref="KahunaOptionsConfig"/> and to <c>ApplyOverrides</c>, add it here too.
/// <c>TestConfigVariableCatalog</c> fails for a key that has no entry, and for an entry that does not
/// read back the value <c>ApplyOverrides</c> wrote.</para>
/// </summary>
internal static class KahunaConfigReadBack
{
    /// <summary>
    /// Entries keyed by the CLR property name of <see cref="KahunaOptionsConfig"/>.
    /// </summary>
    internal static readonly IReadOnlyDictionary<string, KahunaSettingField> Fields =
        new Dictionary<string, KahunaSettingField>(StringComparer.Ordinal)
        {
            [nameof(KahunaOptionsConfig.Storage)] = Field(nameof(EmbeddedKahunaOptions.Storage), o => o.Storage),
            [nameof(KahunaOptionsConfig.StorageRevision)] = Field(nameof(EmbeddedKahunaOptions.StorageRevision), o => o.StorageRevision),
            [nameof(KahunaOptionsConfig.WalStorage)] = Field(nameof(EmbeddedKahunaOptions.WalStorage), o => o.WalStorage),
            [nameof(KahunaOptionsConfig.WalRevision)] = Field(nameof(EmbeddedKahunaOptions.WalRevision), o => o.WalRevision),
            [nameof(KahunaOptionsConfig.RaftLostAcknowledgedEntriesPolicy)] = Field(
                nameof(EmbeddedKahunaOptions.RaftLostAcknowledgedEntriesPolicy),
                o => o.RaftLostAcknowledgedEntriesPolicy switch
                {
                    null => null,
                    Kommander.LostAcknowledgedEntriesPolicy.AcceptAndLog => "accept_and_log",
                    _ => "quarantine",
                }),
            [nameof(KahunaOptionsConfig.RaftSnapshotMaxPendingBytes)] = Field(nameof(EmbeddedKahunaOptions.RaftSnapshotMaxPendingBytes), o => o.RaftSnapshotMaxPendingBytes),
            [nameof(KahunaOptionsConfig.RaftSnapshotTransferStepTimeoutMs)] = Field(
                nameof(EmbeddedKahunaOptions.RaftSnapshotTransferStepTimeout),
                o => o.RaftSnapshotTransferStepTimeout is TimeSpan step ? Milliseconds(step) : null),
            [nameof(KahunaOptionsConfig.RaftMaxClockOffsetMs)] = Field(
                nameof(EmbeddedKahunaOptions.RaftMaxClockOffset),
                o => o.RaftMaxClockOffset is TimeSpan limit ? Milliseconds(limit) : null),
            [nameof(KahunaOptionsConfig.WalSyncWrites)] = Field(nameof(EmbeddedKahunaOptions.WalSyncWrites), o => o.WalSyncWrites),
            [nameof(KahunaOptionsConfig.WalGroupCommitLingerMs)] = Field(nameof(EmbeddedKahunaOptions.RaftWalGroupCommitLingerMs), o => o.RaftWalGroupCommitLingerMs),
            [nameof(KahunaOptionsConfig.WalSingleFsyncCommit)] = Field(nameof(EmbeddedKahunaOptions.RaftWalSingleFsyncCommit), o => o.RaftWalSingleFsyncCommit),
            [nameof(KahunaOptionsConfig.WalShardWriteBufferSizeMb)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardWriteBufferSizeMb), o => o.RaftWalShardWriteBufferSizeMb),
            [nameof(KahunaOptionsConfig.WalShardMinWriteBufferNumberToMerge)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardMinWriteBufferNumberToMerge), o => o.RaftWalShardMinWriteBufferNumberToMerge),
            [nameof(KahunaOptionsConfig.WalShardMaxWriteBufferNumber)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardMaxWriteBufferNumber), o => o.RaftWalShardMaxWriteBufferNumber),
            [nameof(KahunaOptionsConfig.WalShardLevel0FileNumCompactionTrigger)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardLevel0FileNumCompactionTrigger), o => o.RaftWalShardLevel0FileNumCompactionTrigger),
            [nameof(KahunaOptionsConfig.WalShardLevel0SlowdownWritesTrigger)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardLevel0SlowdownWritesTrigger), o => o.RaftWalShardLevel0SlowdownWritesTrigger),
            [nameof(KahunaOptionsConfig.WalShardLevel0StopWritesTrigger)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardLevel0StopWritesTrigger), o => o.RaftWalShardLevel0StopWritesTrigger),
            [nameof(KahunaOptionsConfig.WalShardMaxBytesForLevelBaseMb)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardMaxBytesForLevelBaseMb), o => o.RaftWalShardMaxBytesForLevelBaseMb),
            [nameof(KahunaOptionsConfig.WalShardUniversalCompaction)] = Field(nameof(EmbeddedKahunaOptions.RaftWalShardUniversalCompaction), o => o.RaftWalShardUniversalCompaction),
            [nameof(KahunaOptionsConfig.DefaultTransactionTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.DefaultTransactionTimeout), o => o.DefaultTransactionTimeout),
            [nameof(KahunaOptionsConfig.MaxTransactionTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.MaxTransactionTimeout), o => o.MaxTransactionTimeout),
            [nameof(KahunaOptionsConfig.MaxConcurrentSessions)] = Field(nameof(EmbeddedKahunaOptions.MaxConcurrentSessions), o => o.MaxConcurrentSessions),
            [nameof(KahunaOptionsConfig.DefaultAdmissionWaitMs)] = Field(nameof(EmbeddedKahunaOptions.DefaultAdmissionWaitMs), o => o.DefaultAdmissionWaitMs),
            [nameof(KahunaOptionsConfig.MaxAdmissionWaitMs)] = Field(nameof(EmbeddedKahunaOptions.MaxAdmissionWaitMs), o => o.MaxAdmissionWaitMs),
            [nameof(KahunaOptionsConfig.TransactionPriorityReservedSlots)] = Field(nameof(EmbeddedKahunaOptions.TransactionPriorityReservedSlots), o => o.TransactionPriorityReservedSlots),
            [nameof(KahunaOptionsConfig.TransactionPriorityAgingThreshold)] = Field(nameof(EmbeddedKahunaOptions.TransactionPriorityAgingThreshold), o => o.TransactionPriorityAgingThreshold),
            [nameof(KahunaOptionsConfig.TransactionPriorityMaxQueued)] = Field(nameof(EmbeddedKahunaOptions.TransactionPriorityMaxQueued), o => o.TransactionPriorityMaxQueued),
            [nameof(KahunaOptionsConfig.LocksWorkers)] = Field(nameof(EmbeddedKahunaOptions.LocksWorkers), o => o.LocksWorkers),
            [nameof(KahunaOptionsConfig.KeyValueWorkers)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWorkers), o => o.KeyValueWorkers),
            [nameof(KahunaOptionsConfig.BackgroundWriterWorkers)] = Field(nameof(EmbeddedKahunaOptions.BackgroundWriterWorkers), o => o.BackgroundWriterWorkers),
            [nameof(KahunaOptionsConfig.ReadIoThreads)] = Field(nameof(EmbeddedKahunaOptions.ReadIOThreads), o => o.ReadIOThreads),
            [nameof(KahunaOptionsConfig.WriteIoThreads)] = Field(nameof(EmbeddedKahunaOptions.WriteIOThreads), o => o.WriteIOThreads),
            [nameof(KahunaOptionsConfig.StartElectionTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.StartElectionTimeout), o => o.StartElectionTimeout),
            [nameof(KahunaOptionsConfig.EndElectionTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.EndElectionTimeout), o => o.EndElectionTimeout),
            [nameof(KahunaOptionsConfig.StartElectionTimeoutIncrementMs)] = Field(nameof(EmbeddedKahunaOptions.StartElectionTimeoutIncrement), o => o.StartElectionTimeoutIncrement),
            [nameof(KahunaOptionsConfig.EndElectionTimeoutIncrementMs)] = Field(nameof(EmbeddedKahunaOptions.EndElectionTimeoutIncrement), o => o.EndElectionTimeoutIncrement),
            [nameof(KahunaOptionsConfig.HeartbeatIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.HeartbeatInterval), o => Milliseconds(o.HeartbeatInterval)),
            [nameof(KahunaOptionsConfig.RecentHeartbeatMs)] = Field(nameof(EmbeddedKahunaOptions.RecentHeartbeat), o => Milliseconds(o.RecentHeartbeat)),
            [nameof(KahunaOptionsConfig.VotingTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.VotingTimeout), o => Milliseconds(o.VotingTimeout)),
            [nameof(KahunaOptionsConfig.MaxEntriesPerActor)] = Field(nameof(EmbeddedKahunaOptions.MaxEntriesPerActor), o => o.MaxEntriesPerActor),
            [nameof(KahunaOptionsConfig.MaxBytesPerActor)] = Field(nameof(EmbeddedKahunaOptions.MaxBytesPerActor), o => o.MaxBytesPerActor),
            [nameof(KahunaOptionsConfig.CacheEntryTtlMs)] = Field(nameof(EmbeddedKahunaOptions.CacheEntryTtl), o => Milliseconds(o.CacheEntryTtl)),
            [nameof(KahunaOptionsConfig.CacheEntriesToRemove)] = Field(nameof(EmbeddedKahunaOptions.CacheEntriesToRemove), o => o.CacheEntriesToRemove),
            [nameof(KahunaOptionsConfig.CollectionIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.CollectionInterval), o => Milliseconds(o.CollectionInterval)),
            [nameof(KahunaOptionsConfig.CompactEveryOperations)] = Field(nameof(EmbeddedKahunaOptions.CompactEveryOperations), o => o.CompactEveryOperations),
            [nameof(KahunaOptionsConfig.CompactNumberEntries)] = Field(nameof(EmbeddedKahunaOptions.CompactNumberEntries), o => o.CompactNumberEntries),
            [nameof(KahunaOptionsConfig.MaxEntriesPerCompaction)] = Field(nameof(EmbeddedKahunaOptions.MaxEntriesPerCompaction), o => o.MaxEntriesPerCompaction),
            [nameof(KahunaOptionsConfig.RocksdbSharedMemory)] = Field(nameof(EmbeddedKahunaOptions.RocksDbSharedMemoryEnabled), o => o.RocksDbSharedMemoryEnabled),
            [nameof(KahunaOptionsConfig.RocksdbSharedMemoryBudgetMb)] = Field(nameof(EmbeddedKahunaOptions.StorageSharedCacheMb), o => o.StorageSharedCacheMb),
            [nameof(KahunaOptionsConfig.RocksdbSharedMemtableBudgetMb)] = Field(nameof(EmbeddedKahunaOptions.StorageSharedMemtableBudgetMb), o => o.StorageSharedMemtableBudgetMb),
            [nameof(KahunaOptionsConfig.RocksdbDirectReads)] = Field(nameof(EmbeddedKahunaOptions.RocksDbDirectReads), o => o.RocksDbDirectReads),
            // ApplyOverrides multiplies the configured MB/s by 1,000,000 (decimal megabytes).
            [nameof(KahunaOptionsConfig.StorageCompactionRateMbps)] = Field(
                nameof(EmbeddedKahunaOptions.StorageCompactionRateBytesPerSec),
                o => o.StorageCompactionRateBytesPerSec / 1_000_000),
            [nameof(KahunaOptionsConfig.StorageMaxBackgroundCompactions)] = Field(nameof(EmbeddedKahunaOptions.StorageMaxBackgroundCompactions), o => o.StorageMaxBackgroundCompactions),
            // The environment reaches Solarium as an extension option, set only on a node that runs Solarium.
            [nameof(KahunaOptionsConfig.SolariumEnvironment)] = Field(
                nameof(EmbeddedKahunaOptions.ExtensionOptions),
                o => o.ExtensionOptions.TryGetValue(EmbeddedKahunaOptionsBuilder.SolariumEnvironmentOption, out string? environment) ? environment : null),
            [nameof(KahunaOptionsConfig.KeyValueWriteMaxInFlightBatchesPerPartition)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWriteMaxInFlightBatchesPerPartition), o => o.KeyValueWriteMaxInFlightBatchesPerPartition),
            [nameof(KahunaOptionsConfig.KeyValueWriteLingerMs)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWriteLingerMs), o => o.KeyValueWriteLingerMs),
            [nameof(KahunaOptionsConfig.KeyValueWritePostCompletionHoldMs)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWritePostCompletionHoldMs), o => o.KeyValueWritePostCompletionHoldMs),
            [nameof(KahunaOptionsConfig.KeyValueWritePreciseWake)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWritePreciseWake), o => o.KeyValueWritePreciseWake),
            [nameof(KahunaOptionsConfig.KeyValueWriteFillTargetTrigger)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWriteFillTargetTrigger), o => o.KeyValueWriteFillTargetTrigger),
            [nameof(KahunaOptionsConfig.KeyValueWriteMaxBatchItems)] = Field(nameof(EmbeddedKahunaOptions.KeyValueWriteMaxBatchItems), o => o.KeyValueWriteMaxBatchItems),
            [nameof(KahunaOptionsConfig.BackupDir)] = Field(nameof(EmbeddedKahunaOptions.BackupDir), o => o.BackupDir),
            [nameof(KahunaOptionsConfig.PitrWindowSeconds)] = Field(nameof(EmbeddedKahunaOptions.PitrWindow), o => Seconds(o.PitrWindow)),
            [nameof(KahunaOptionsConfig.BaseSnapshotIntervalSeconds)] = Field(nameof(EmbeddedKahunaOptions.BaseSnapshotInterval), o => Seconds(o.BaseSnapshotInterval)),
            [nameof(KahunaOptionsConfig.RangeSplitThreshold)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitThreshold), o => o.RangeSplitThreshold),
            [nameof(KahunaOptionsConfig.RangeSplitMinRangeSize)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitMinRangeSize), o => o.RangeSplitMinRangeSize),
            [nameof(KahunaOptionsConfig.RangeSplitLoadThreshold)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadThreshold), o => o.RangeSplitLoadThreshold),
            [nameof(KahunaOptionsConfig.RangeSplitLoadMinQueueDepth)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadMinQueueDepth), o => o.RangeSplitLoadMinQueueDepth),
            [nameof(KahunaOptionsConfig.RangeSplitLoadMinCommitWaitMs)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadMinCommitWaitMs), o => o.RangeSplitLoadMinCommitWaitMs),
            [nameof(KahunaOptionsConfig.RangeSplitLoadWindowMs)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadWindow), o => Milliseconds(o.RangeSplitLoadWindow)),
            [nameof(KahunaOptionsConfig.RangeSplitLoadPollIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadPollInterval), o => Milliseconds(o.RangeSplitLoadPollInterval)),
            [nameof(KahunaOptionsConfig.RangeSplitLoadImbalanceMax)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitLoadImbalanceMax), o => o.RangeSplitLoadImbalanceMax),
            [nameof(KahunaOptionsConfig.RangeSplitSettleWindowMs)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitSettleWindow), o => Milliseconds(o.RangeSplitSettleWindow)),
            [nameof(KahunaOptionsConfig.RangeSplitIndivisibleCooldownMs)] = Field(nameof(EmbeddedKahunaOptions.RangeSplitIndivisibleCooldown), o => Milliseconds(o.RangeSplitIndivisibleCooldown)),
            [nameof(KahunaOptionsConfig.RangeMoveSettleTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.RangeMoveSettleTimeout), o => Milliseconds(o.RangeMoveSettleTimeout)),
            [nameof(KahunaOptionsConfig.TransactionOutcomeRetentionTtlMs)] = Field(nameof(EmbeddedKahunaOptions.TransactionOutcomeRetentionTtl), o => Milliseconds(o.TransactionOutcomeRetentionTtl)),
            [nameof(KahunaOptionsConfig.TransactionOutcomeRetentionMax)] = Field(nameof(EmbeddedKahunaOptions.TransactionOutcomeRetentionMax), o => o.TransactionOutcomeRetentionMax),
            [nameof(KahunaOptionsConfig.OnePhaseApplyTimeValidation)] = Field(nameof(EmbeddedKahunaOptions.OnePhaseApplyTimeValidation), o => o.OnePhaseApplyTimeValidation),
            [nameof(KahunaOptionsConfig.DurableMaterializeOnResolve)] = Field(nameof(EmbeddedKahunaOptions.DurableMaterializeOnResolve), o => o.DurableMaterializeOnResolve),
            [nameof(KahunaOptionsConfig.DurableMergeAdjacentSettles)] = Field(nameof(EmbeddedKahunaOptions.DurableMergeAdjacentSettles), o => o.DurableMergeAdjacentSettles),
            [nameof(KahunaOptionsConfig.DurableOnePhaseBundleEntry)] = Field(nameof(EmbeddedKahunaOptions.DurableOnePhaseBundleEntry), o => o.DurableOnePhaseBundleEntry),
            [nameof(KahunaOptionsConfig.DurableStagedCommit)] = Field(nameof(EmbeddedKahunaOptions.DurableStagedCommit), o => o.DurableStagedCommit),
            [nameof(KahunaOptionsConfig.StagedBaseFenceRetentionMs)] = Field(nameof(EmbeddedKahunaOptions.StagedBaseFenceRetentionMs), o => o.StagedBaseFenceRetentionMs),
            [nameof(KahunaOptionsConfig.CommitAdmissionLagMs)] = Field(nameof(EmbeddedKahunaOptions.CommitAdmissionLagMs), o => o.CommitAdmissionLagMs),
            [nameof(KahunaOptionsConfig.ScanPageRetryBudgetMs)] = Field(nameof(EmbeddedKahunaOptions.ScanPageRetryBudgetMs), o => o.ScanPageRetryBudgetMs),
            [nameof(KahunaOptionsConfig.PersistentRevisionRetentionCount)] = Field(nameof(EmbeddedKahunaOptions.PersistentRevisionRetentionCount), o => o.PersistentRevisionRetentionCount),
            [nameof(KahunaOptionsConfig.PersistentRevisionRetentionAgeSeconds)] = Field(nameof(EmbeddedKahunaOptions.PersistentRevisionRetentionAge), o => Seconds(o.PersistentRevisionRetentionAge)),
            [nameof(KahunaOptionsConfig.RangeMergeMinSize)] = Field(nameof(EmbeddedKahunaOptions.RangeMergeMinSize), o => o.RangeMergeMinSize),
            [nameof(KahunaOptionsConfig.EnableLoadReports)] = Field(nameof(EmbeddedKahunaOptions.EnableLoadReports), o => o.EnableLoadReports),
            [nameof(KahunaOptionsConfig.RestoreRoot)] = Field(nameof(EmbeddedKahunaOptions.RestoreRoot), o => o.RestoreRoot),
            [nameof(KahunaOptionsConfig.AllowUnconfinedRemoteRestore)] = Field(nameof(EmbeddedKahunaOptions.AllowUnconfinedRemoteRestore), o => o.AllowUnconfinedRemoteRestore),
            [nameof(KahunaOptionsConfig.BackupRetentionMaxChains)] = Field(nameof(EmbeddedKahunaOptions.BackupRetentionMaxChains), o => o.BackupRetentionMaxChains),
            [nameof(KahunaOptionsConfig.BackupRetentionMaxAgeSeconds)] = Field(nameof(EmbeddedKahunaOptions.BackupRetentionMaxAge), o => Seconds(o.BackupRetentionMaxAge)),
            [nameof(KahunaOptionsConfig.BackupRetentionMaxBytes)] = Field(nameof(EmbeddedKahunaOptions.BackupRetentionMaxBytes), o => o.BackupRetentionMaxBytes),
            [nameof(KahunaOptionsConfig.BackupGcIntervalSeconds)] = Field(nameof(EmbeddedKahunaOptions.BackupGcInterval), o => Seconds(o.BackupGcInterval)),
            [nameof(KahunaOptionsConfig.BackupRestoreThrottleBytesPerSec)] = Field(nameof(EmbeddedKahunaOptions.BackupRestoreThrottleBytesPerSec), o => o.BackupRestoreThrottleBytesPerSec),
            [nameof(KahunaOptionsConfig.BackupClusterId)] = Field(nameof(EmbeddedKahunaOptions.BackupClusterId), o => o.BackupClusterId),
            [nameof(KahunaOptionsConfig.BackupMacKeyFile)] = Field(nameof(EmbeddedKahunaOptions.BackupMacKeyFile), o => o.BackupMacKeyFile),
            [nameof(KahunaOptionsConfig.ReplicationFactor)] = Field(nameof(EmbeddedKahunaOptions.ReplicationFactor), o => o.ReplicationFactor),
            [nameof(KahunaOptionsConfig.Zone)] = Field(nameof(EmbeddedKahunaOptions.Zone), o => o.Zone),
            [nameof(KahunaOptionsConfig.EnablePlacementRebalancer)] = Field(nameof(EmbeddedKahunaOptions.EnablePlacementRebalancer), o => o.EnablePlacementRebalancer),
            [nameof(KahunaOptionsConfig.PlacementPassIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.PlacementPassInterval), o => Milliseconds(o.PlacementPassInterval)),
            [nameof(KahunaOptionsConfig.MaxReplicaMovesPerPass)] = Field(nameof(EmbeddedKahunaOptions.MaxReplicaMovesPerPass), o => o.MaxReplicaMovesPerPass),
            [nameof(KahunaOptionsConfig.MaxConcurrentReplicaTransfers)] = Field(nameof(EmbeddedKahunaOptions.MaxConcurrentReplicaTransfers), o => o.MaxConcurrentReplicaTransfers),
            [nameof(KahunaOptionsConfig.MaxConcurrentReplicaRepairs)] = Field(nameof(EmbeddedKahunaOptions.MaxConcurrentReplicaRepairs), o => o.MaxConcurrentReplicaRepairs),
            [nameof(KahunaOptionsConfig.ReplicaCountDeadband)] = Field(nameof(EmbeddedKahunaOptions.ReplicaCountDeadband), o => o.ReplicaCountDeadband),
            [nameof(KahunaOptionsConfig.DecommissionDrainTimeoutMs)] = Field(nameof(EmbeddedKahunaOptions.DecommissionDrainTimeout), o => Milliseconds(o.DecommissionDrainTimeout)),
            [nameof(KahunaOptionsConfig.EnableLeaderBalancer)] = Field(nameof(EmbeddedKahunaOptions.EnableLeaderBalancer), o => o.EnableLeaderBalancer),
            [nameof(KahunaOptionsConfig.LeaderBalancerIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.LeaderBalancerInterval), o => Milliseconds(o.LeaderBalancerInterval)),
            [nameof(KahunaOptionsConfig.LeaderBalancerReportIntervalMs)] = Field(nameof(EmbeddedKahunaOptions.LeaderBalancerReportInterval), o => Milliseconds(o.LeaderBalancerReportInterval)),
            [nameof(KahunaOptionsConfig.LeaderBalancerReportTtlMs)] = Field(nameof(EmbeddedKahunaOptions.LeaderBalancerReportTtl), o => Milliseconds(o.LeaderBalancerReportTtl)),
            [nameof(KahunaOptionsConfig.MinLeaderStabilityMs)] = Field(nameof(EmbeddedKahunaOptions.MinLeaderStability), o => Milliseconds(o.MinLeaderStability)),
        };

    /// <summary>
    /// The value of the field that the <see cref="KahunaOptionsConfig"/> property
    /// <paramref name="configProperty"/> sets, in the key's unit. Throws for a property that has no
    /// entry, so that a missing entry fails at once and does not show as an unset key.
    /// </summary>
    internal static object? Read(EmbeddedKahunaOptions options, string configProperty)
        => Fields.TryGetValue(configProperty, out KahunaSettingField? field)
            ? field.Read(options)
            : throw new InvalidOperationException(
                $"Kahuna setting '{configProperty}' has no entry in {nameof(KahunaConfigReadBack)}.{nameof(Fields)}");

    private static KahunaSettingField Field(string engineProperty, Func<EmbeddedKahunaOptions, object?> read)
        => new(engineProperty, read);

    /// <summary>A duration as the whole milliseconds a <c>*_ms</c> key holds.</summary>
    private static long Milliseconds(TimeSpan span) => (long)span.TotalMilliseconds;

    /// <summary>A duration as the whole seconds a <c>*_seconds</c> key holds.</summary>
    private static long Seconds(TimeSpan span) => (long)span.TotalSeconds;
}
