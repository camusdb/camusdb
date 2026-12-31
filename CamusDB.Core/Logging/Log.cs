
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Util.ObjectIds;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core;

internal static partial class Log
{
    // Catalog / schema

    [LoggerMessage(Level = LogLevel.Information, Message = "Added table {TableName} to schema")]
    public static partial void LogTableAddedToSchema(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Modifed table {TableName} schema")]
    public static partial void LogTableSchemaModified(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Critical, Message = "Schema checkpoint persist exhausted all {MaxAttempts} attempts for database {DbName} version {Version}; marking node degraded and scheduling schema partition step-down")]
    public static partial void LogSchemaCheckpointExhausted(ILogger logger, Exception ex, int maxAttempts, string dbName, long version);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Wrote the full schema checkpoint of database {DbName} at version {Version}, which holds the lost checkpoint of version {LostVersion}; the node accepts schema changes again")]
    public static partial void LogLostSchemaCheckpointRepaired(ILogger logger, string dbName, long lostVersion, long version);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Repair of the lost schema checkpoint of database {DbName} (version {LostVersion}) failed; the node refuses schema changes until a later attempt succeeds")]
    public static partial void LogLostSchemaCheckpointRepairFailed(ILogger logger, Exception exception, string dbName, long lostVersion);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The schema checkpoint of database {DbName} was at version {StoredVersion}, below the version {Version} that this schema leader applied; wrote the full schema at that version. The proposer of a committed schema change most likely stopped before it wrote the change's checkpoint")]
    public static partial void LogSchemaCheckpointCaughtUp(ILogger logger, string dbName, long storedVersion, long version);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Catching up the schema checkpoint of database {DbName} failed; the next sweep tries again")]
    public static partial void LogSchemaCheckpointCatchUpFailed(ILogger logger, Exception exception, string dbName);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The schema log replay of database {DbName} ended at version {Version}, below the stored checkpoint; the checkpoint was not written and the node installs the stored one")]
    public static partial void LogSchemaReplayBehindCheckpoint(ILogger logger, string dbName, long version);

    [LoggerMessage(Level = LogLevel.Information, Message = "Schema loaded: {Tables} table(s), {Indexes} index object(s)")]
    public static partial void LogSchemaLoaded(ILogger logger, int tables, int indexes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Foreign key {Detail} in database {DbName} does not resolve against the schema; it is not enforced")]
    public static partial void LogForeignKeyUnresolved(ILogger logger, string dbName, string detail);

    [LoggerMessage(Level = LogLevel.Information, Message = "Resuming coordinator job for {TableName}.{ElementName} → {TargetState} on database {DbName} (attempt {Attempt})")]
    public static partial void LogResumingCoordinatorJob(ILogger logger, string? tableName, string? elementName, SchemaElementState targetState, string dbName, int attempt);

    [LoggerMessage(Level = LogLevel.Information, Message = "Applied schema change {SchemaOp} for database {DbName}: {FromVersion}->{ToVersion}")]
    public static partial void LogSchemaChangeApplied(ILogger logger, SchemaOp schemaOp, string dbName, long fromVersion, long toVersion);

    [LoggerMessage(Level = LogLevel.Information, Message = "Schema checkpoint re-persisted at version {Version} for database {DbName} after log restore")]
    public static partial void LogSchemaCheckpointRepersisted(ILogger logger, long version, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Restored schema change {SchemaOp} for database {DbName}: {FromVersion}->{ToVersion}")]
    public static partial void LogSchemaChangeRestored(ILogger logger, SchemaOp schemaOp, string dbName, long fromVersion, long toVersion);

    // CommandExecutor

    [LoggerMessage(Level = LogLevel.Information, Message = "Backfilled {Rows} rows into index {IndexName}")]
    public static partial void LogIndexBackfillComplete(ILogger logger, int rows, string indexName);

    // Database lifecycle

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {Name} closed")]
    public static partial void LogDatabaseClosed(ILogger logger, string name);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {Name} successfully created at {DbPath}")]
    public static partial void LogDatabaseCreated(ILogger logger, string name, string dbPath);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {Name} dropped")]
    public static partial void LogDatabaseDropped(ILogger logger, string name);

    [LoggerMessage(Level = LogLevel.Information, Message = "Took {Kind} backup {BackupId}")]
    public static partial void LogBackupTaken(ILogger logger, BackupKind kind, Guid backupId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Restored backup chain {LeafBackupId} into {TargetDir}")]
    public static partial void LogBackupRestored(ILogger logger, Guid leafBackupId, string targetDir);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {DbName} opened")]
    public static partial void LogDatabaseOpened(ILogger logger, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {DbName}: this node does not host schema-log partition {PartitionId} (replicas: {Replicas}); DDL is forwarded to a replica and schema changes arrive through the durable checkpoint")]
    public static partial void LogSchemaLogNotHosted(ILogger logger, string dbName, int partitionId, string replicas);

    // Table lifecycle

    [LoggerMessage(Level = LogLevel.Information, Message = "Registered table {TableName} in system space")]
    public static partial void LogTableRegisteredInSystemSpace(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Removed table {TableName} from database schema")]
    public static partial void LogTableRemovedFromDatabaseSchema(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Removed table {TableName} from system schema")]
    public static partial void LogTableRemovedFromSystemSchema(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Dropped table {TableName}")]
    public static partial void LogTableDropped(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Table {TableName} opened")]
    public static partial void LogTableOpened(ILogger logger, string tableName);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Table {TableName} stored index {RemovedIndex} ({Columns}) next to index {KeptIndex}, whose name differs only in letter case. An earlier version accepted both and maintained only {KeptIndex}, so {RemovedIndex} is removed from the schema. Create it again under another name")]
    public static partial void LogIndexNameCollisionRemoved(ILogger logger, string tableName, string removedIndex, string columns, string keptIndex);

    // Query execution

    [LoggerMessage(Level = LogLevel.Information, Message = "Executing step {Type}")]
    public static partial void LogExecutingQueryStep(ILogger logger, QueryPlanStepType type);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Remote query fragment on {Endpoint} failed; resuming span locally: {Reason}")]
    public static partial void LogRemoteFragmentFellBackToLocal(ILogger logger, string endpoint, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Index {IndexName} of table {TableName} holds an entry for row {RowId} whose key the row no longer matches; the row was skipped (further occurrences on this index are counted, not logged, for a minute)")]
    public static partial void LogStaleIndexEntrySkipped(ILogger logger, string indexName, string tableName, ObjectIdValue rowId);

    // DML

    [LoggerMessage(Level = LogLevel.Debug, Message = "Row with rowid {RowId} deleted")]
    public static partial void LogRowDeleted(ILogger logger, ObjectIdValue rowId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Deleted {Rows} rows, Time taken: {Time}")]
    public static partial void LogRowsDeleted(ILogger logger, int rows, TimeSpan time);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Inserted {Rows} rows, Time taken: {Time}")]
    public static partial void LogRowsInserted(ILogger logger, int rows, TimeSpan time);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Row with rowid {RowId} updated")]
    public static partial void LogRowUpdated(ILogger logger, ObjectIdValue rowId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Updated {Rows} rows, Time taken: {Time}")]
    public static partial void LogRowsUpdated(ILogger logger, int rows, TimeSpan time);

    // DDL

    [LoggerMessage(Level = LogLevel.Information, Message = "Backfilled {ModifiedRows} rows for column '{ColumnName}'")]
    public static partial void LogColumnBackfillComplete(ILogger logger, int modifiedRows, string columnName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Column added, modified {ModifiedRows} rows, Time taken: {Time}")]
    public static partial void LogColumnAdded(ILogger logger, int modifiedRows, TimeSpan time);

    [LoggerMessage(Level = LogLevel.Information, Message = "Column dropped, modified {Rows} rows, Time taken: {Time}")]
    public static partial void LogColumnDropped(ILogger logger, int rows, TimeSpan time);

    [LoggerMessage(Level = LogLevel.Information, Message = "Added {Rows} rows to index {IndexName}")]
    public static partial void LogIndexRowsAdded(ILogger logger, int rows, string indexName);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Backfill of {Element} lost a batch of {Rows} rows to a concurrent writer ({Losses} in a row); retrying in {DelayMs} ms: {Reason}")]
    public static partial void LogBackfillBatchLost(ILogger logger, string element, int rows, int losses, int delayMs, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Backfill of {Element} lost {Losses} consecutive attempts over {Rows} rows to concurrent writers and keeps retrying; a lock on one of the rows is held longer than a statement: {Reason}")]
    public static partial void LogBackfillBatchWaiting(ILogger logger, string element, int losses, int rows, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Backfill of {Element} could not list its next rows ({Losses} in a row); scanning again in {DelayMs} ms: {Reason}")]
    public static partial void LogBackfillScanLost(ILogger logger, string element, int losses, int delayMs, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Backfill of {Element} failed {Losses} consecutive attempts to list its next rows and keeps retrying: {Reason}")]
    public static partial void LogBackfillScanWaiting(ILogger logger, string element, int losses, string reason);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Storage rewrite of table {TableName}: the scan of the next batch was refused ({Retries} in a row); scanning again in {DelayMs} ms: {Reason}")]
    public static partial void LogStorageRewriteScanRefused(ILogger logger, string tableName, int retries, int delayMs, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "DDL on table {TableName} of database {DbName} waits for the staged change to {Element} in progress on that table")]
    public static partial void LogDdlWaitsForStagedChange(ILogger logger, string tableName, string element, string dbName);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Staged change to {Element} of table {TableName} runs its {Phase} outside the DDL gate of database {DbName}; DDL on other tables proceeds")]
    public static partial void LogStagedChangeReleasesDdlGate(ILogger logger, string element, string tableName, string phase, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "Skipping coordinator job {TableName}.{ElementName} on database {DbName}: a staged change already holds the table on this node")]
    public static partial void LogResumeSkipsHeldTable(ILogger logger, string tableName, string elementName, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "No coordinator jobs to resume on database {DbName} ({Trigger})")]
    public static partial void LogNoCoordinatorJobsToResume(ILogger logger, string dbName, CoordinatorResumeTrigger trigger);

    [LoggerMessage(Level = LogLevel.Information, Message = "Coordinator job {TableName}.{ElementName} → {TargetState} on database {DbName} failed attempt {Attempt}; it is driven again after {Backoff}")]
    public static partial void LogResumeRetryScheduled(ILogger logger, string tableName, string elementName, SchemaElementState targetState, string dbName, int attempt, TimeSpan backoff);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Coordinator job {TableName}.{ElementName} on database {DbName} is not driven before {NotBefore:O}: its last attempt on this node failed")]
    public static partial void LogResumeDeferredByBackoff(ILogger logger, string tableName, string elementName, string dbName, DateTime notBefore);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Coordinator job sweep failed for database {DbName}; retrying next tick")]
    public static partial void LogCoordinatorJobSweepFailed(ILogger logger, Exception exception, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "The change to {Element} of table {TableName} on database {DbName} was handed over to the next schema leader (this node drove it under term {Term}: {Reason}); waiting for that leader's outcome")]
    public static partial void LogSchemaChangeHandedOver(ILogger logger, string element, string tableName, string dbName, long term, string reason);

    [LoggerMessage(Level = LogLevel.Information, Message = "The change to {Element} of table {TableName} on database {DbName} was completed by the schema leader that followed this node")]
    public static partial void LogSchemaChangeCompletedBySuccessor(ILogger logger, string element, string tableName, string dbName);

    [LoggerMessage(Level = LogLevel.Information, Message = "The fill of {Element} of table {TableName} on database {DbName} stopped: this node lost the schema leadership it held in term {Term}; the job stays for the current leader")]
    public static partial void LogFillStoppedByLeadershipLoss(ILogger logger, string element, string tableName, string dbName, long term);

    [LoggerMessage(Level = LogLevel.Information, Message = "Added index {IndexName} to {TableName}, Time taken: {Time}")]
    public static partial void LogIndexAdded(ILogger logger, string indexName, string tableName, TimeSpan time);

    // Schema DDL forwarding

    [LoggerMessage(Level = LogLevel.Debug, Message = "Schema ack to {Endpoint} failed (transport error); will retry on next apply")]
    public static partial void LogSchemaAckFailed(ILogger logger, Exception ex, Uri endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Schema ack to {Endpoint} timed out; will retry on next apply")]
    public static partial void LogSchemaAckTimedOut(ILogger logger, Exception ex, Uri endpoint);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Schema ack to {Endpoint} answered HTTP {StatusCode} with status '{Status}'; will resolve the leader again and retry")]
    public static partial void LogSchemaAckRejected(ILogger logger, Uri endpoint, int statusCode, string? status);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Schema applied-version probe to {Endpoint} failed; the gate keeps what it knows about the peer")]
    public static partial void LogSchemaAppliedProbeFailed(ILogger logger, Exception ex, Uri endpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Loaded-extensions probe to {Endpoint} failed; the peer counts as unreachable for this statement")]
    public static partial void LogLoadedExtensionsProbeFailed(ILogger logger, Exception ex, Uri endpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Schema-ops probe to {Endpoint} failed; the peer counts as unreachable for this statement")]
    public static partial void LogSchemaOpsProbeFailed(ILogger logger, Exception ex, Uri endpoint);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Schema-ops probe to {Endpoint} answered HTTP {StatusCode}; the peer counts as unreachable for this statement")]
    public static partial void LogSchemaOpsProbeRejected(ILogger logger, Uri endpoint, int statusCode);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Schema applied-version probe to {Endpoint} answered HTTP {StatusCode} with status '{Status}'; the gate keeps what it knows about the peer")]
    public static partial void LogSchemaAppliedProbeRejected(ILogger logger, Uri endpoint, int statusCode, string? status);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Forwarding DDL {Operation} to {Endpoint}")]
    public static partial void LogForwardingDdl(ILogger logger, string operation, Uri endpoint);

    // Locking (transaction lock acquisition — Debug level; enable to trace which locks a query takes)

    [LoggerMessage(Level = LogLevel.Debug, Message = "Lock acquired: {Mode} range on '{Bucket}' [{Start} (incl={StartInclusive}) .. {End} (incl={EndInclusive})] tx={TxId}")]
    public static partial void LogRangeLockAcquired(ILogger logger, string mode, string bucket, string start, bool startInclusive, string end, bool endInclusive, string txId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Lock acquired: Exclusive point on '{Key}' tx={TxId}")]
    public static partial void LogPointLockAcquired(ILogger logger, string key, string txId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Lock released: {Mode} range on '{Bucket}' [{Start} .. {End}] tx={TxId}")]
    public static partial void LogRangeLockReleased(ILogger logger, string mode, string bucket, string start, string end, string txId);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Transaction {Outcome}: tx={TxId} in {ElapsedMs} ms")]
    public static partial void LogTransactionFinalized(ILogger logger, string outcome, string txId, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Debug, Message = "Transaction committed: tx={TxId} in {ElapsedMs} ms (session close: {CloseMs} ms)")]
    public static partial void LogTransactionCommitted(ILogger logger, string txId, long elapsedMs, long closeMs);

    // Follow-up of a transaction that its client left without an outcome

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction tx={TxId} was left without an outcome by its client; the node ended it as {Outcome} after {Attempts} attempt(s), {ElapsedMs} ms after the client's last one")]
    public static partial void LogFinalizeFollowUpEnded(ILogger logger, string txId, string outcome, int attempts, long elapsedMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Transaction tx={TxId} was left without an outcome by its client and still has none after {Attempts} attempt(s) of the node over {ElapsedMs} ms: {Reason}")]
    public static partial void LogFinalizeFollowUpStillOpen(ILogger logger, string txId, int attempts, long elapsedMs, string reason);

    // Coordinator-unknown finalize (the rollback found no session, no retained outcome and no durable
    // record, so it released nothing at the participants)

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rollback of tx={TxId} (age {AgeMs} ms) found no coordinator session; nothing was released and the transaction is now terminal")]
    public static partial void LogCoordinatorUnknownTransaction(ILogger logger, string txId, long ageMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rollback of tx={TxId} (age {AgeMs} ms) found no coordinator session; released {Released} of {Mirrored} mirrored key(s), {Unreleased} left to expire at the storage node")]
    public static partial void LogCoordinatorUnknownTransactionReleased(ILogger logger, string txId, long ageMs, int released, int mirrored, int unreleased);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rollback of tx={TxId} (age {AgeMs} ms) found no coordinator session; holding its {Mirrored} mirrored key(s) for {WaitMs} ms, until no session can still own them")]
    public static partial void LogCoordinatorUnknownTransactionDeferred(ILogger logger, string txId, long ageMs, int mirrored, long waitMs);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rollback of tx={TxId} found no coordinator session, but the deferred-release budget is full; its {Mirrored} mirrored key(s) are left to expire at the storage node")]
    public static partial void LogCoordinatorUnknownTransactionDropped(ILogger logger, string txId, int mirrored);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Releasing {Count} mirrored key(s) of tx={TxId} failed; they are left to expire at the storage node")]
    public static partial void LogMirroredReleaseFailed(ILogger logger, Exception ex, string txId, int count);

    // SQL parser cache

    [LoggerMessage(Level = LogLevel.Debug, Message = "SQL parser cache sweep: {Count} entries, {Hits} hits, {Misses} misses, {Evictions} evictions (cumulative)")]
    public static partial void LogParserCacheSweep(ILogger logger, int count, long hits, long misses, long evictions);

    // Watches of the query result cache

    [LoggerMessage(Level = LogLevel.Warning, Message = "The result cache cannot watch {Keyspace} for the writes of other nodes: {Answer}. Until a watch opens, a cached result shows such a write only after its TTL")]
    public static partial void LogCacheWatchRefused(ILogger logger, string keyspace, Kahuna.Shared.KeyValue.KeyValueResponseType answer);

    [LoggerMessage(Level = LogLevel.Warning, Message = "The request to watch {Keyspace} for the result cache failed")]
    public static partial void LogCacheWatchOpenFailed(ILogger logger, string keyspace, Exception ex);

    [LoggerMessage(Level = LogLevel.Error, Message = "The reader of the result cache watch on {Keyspace} failed. The cached results of the keyspace are evicted, and the next cached query opens a new watch")]
    public static partial void LogCacheWatchReaderFailed(ILogger logger, string keyspace, Exception ex);

    // Disk-space write admission

    [LoggerMessage(Level = LogLevel.Warning, Message = "Free space {FreeBytes} bytes on the data volume is below the watermark {MinFreeBytes} bytes; new writes of rows and index entries will be refused (CADB0536) until space is freed")]
    public static partial void LogDiskSpaceLow(ILogger logger, long freeBytes, long minFreeBytes);

    [LoggerMessage(Level = LogLevel.Information, Message = "Free space {FreeBytes} bytes on the data volume is above the watermark {MinFreeBytes} bytes again; DML admission restored")]
    public static partial void LogDiskSpaceRecovered(ILogger logger, long freeBytes, long minFreeBytes);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Disk free-space probe failed; disk-space admission is inactive until it recovers: {Message}")]
    public static partial void LogDiskSpaceProbeFailed(ILogger logger, string message);

    // Clock offset limit

    [LoggerMessage(Level = LogLevel.Warning, Message = "The clock of this node did not take the timestamp {Timestamp} ({Source}): it is {LeadMs} ms ahead of the wall clock of this node, and the limit is {LimitMs} ms (kahuna.raft_max_clock_offset_ms). The wall clock of a node in the cluster is wrong. Such timestamps are logged at most once per second, and the counter camus.clock.refusals has all of them")]
    public static partial void LogClockMergeRefused(ILogger logger, string source, Kommander.Time.HLCTimestamp timestamp, long leadMs, long limitMs);

    // Schema editions

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {DbName}: edition {Edition} is now {State}")]
    public static partial void LogEditionStateChanged(ILogger logger, string dbName, string edition, string state);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {DbName}: the deadline of edition {Edition} is now {Deadline}")]
    public static partial void LogEditionDeadlineChanged(ILogger logger, string dbName, string edition, string deadline);

    [LoggerMessage(Level = LogLevel.Information, Message = "Database {DbName}: a statement with no edition used edition {Previous} during the migration to edition {Edition} (client {Client}). {Count} such statements on this node in this migration; this line repeats at most once a minute for each database")]
    public static partial void LogEditionUnnamedRequest(ILogger logger, string dbName, string previous, string edition, string client, long count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Database {DbName}: the edition history was not shortened ({Code}: {Reason}); the next completion or rollback tries again")]
    public static partial void LogEditionHistoryNotShortened(ILogger logger, string dbName, string code, string reason);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Database {DbName}: the deadline of edition {Edition} closed edition {Previous} to requests, and edition {Previous} was in use in the last {WindowMs} ms. During this migration, {Named} statement(s) named edition {Previous} and {Unnamed} statement(s) named no edition, on the nodes that answered ({Unanswered} did not)")]
    public static partial void LogEditionClosedInUse(ILogger logger, string dbName, string edition, string previous, long windowMs, long named, long unnamed, int unanswered);
}
