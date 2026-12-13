
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Grpc.Core;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs.Meta;

/// <summary>
/// Writes the durable KV checkpoint of the schema after a delta has been committed and applied.
///
/// <para><b>The checkpoint is an optimization, not the source of truth.</b> The committed schema log
/// is authoritative; the checkpoint exists so a node can open a database without replaying the whole
/// log. That is why a failed persist is retried and then left for a later checkpoint, the coordinator job
/// sweep (<see cref="RepairLostCheckpointAsync"/>) or a restart to repair, rather than rolling anything
/// back — the delta is already committed and cannot be un-committed.</para>
///
/// <para><b>A checkpoint never moves the persisted version past a lost entry.</b> A node that loads the
/// checkpoint skips the log up to its version, so the version must not pass an entry whose objects are not
/// on disk. Each entry checkpoint locks the version key and reads it first; when it is below the entry's
/// base version, the checkpoint writes the whole in-memory schema in the same transaction
/// (<see cref="StageFullSchemaAsync"/>). See architecture doc §10.</para>
///
/// <para><b>Nothing here may run from the apply callback.</b> These writes re-enter the schema
/// partition, and apply runs inside that partition's commit pipeline. The proposer calls this after
/// the replication round-trip returns, never before. Every entry point asserts
/// <c>!Schema.IsHeldByCurrentFlow</c> for the same reason.</para>
///
/// <para><b>A rename must persist the dependent views in the same transaction as the relation.</b>
/// Renaming a table rewrites the stored bodies of the views that read it. A checkpoint that saved
/// the table but not those bodies would leave views resolving a name that no longer exists.</para>
///
/// <para>This class is per-engine, not per-database, and holds no database state: every method takes
/// the <see cref="DatabaseDescriptor"/> it acts on.</para>
/// </summary>
internal sealed class SchemaCheckpointWriter
{
    private readonly ILogger<ICamusDB> logger;

    /// <summary>
    /// Test hook. When non-null, every checkpoint persist throws it instead of writing, so a test
    /// can drive the exhausted-retry path and the recovery that follows it without needing a real
    /// KV fault. Held per engine rather than statically: a single process runs several independent
    /// engines, and a process-wide hook would fire in all of them at once.
    /// </summary>
    internal Exception? TestPersistCheckpointException;

    /// <summary>
    /// Test hook. When it returns true for an entry, the checkpoint of that entry throws instead of writing,
    /// so a test can lose the checkpoint of one chosen step of a statement that proposes several entries.
    /// It does not apply to the full checkpoint after a restore. Null in production; a test clears it after
    /// use.
    /// </summary>
    internal Func<SchemaChangeLogEntry, bool>? TestFailCheckpointOf;

    /// <summary>
    /// Test hook. When true, <see cref="CatchUpCheckpointAsync"/> writes nothing, so a lost checkpoint stays lost
    /// until the checkpoint of a later entry finds the gap and writes the whole schema. Lets a test drive that
    /// path, which the catch-up of a new schema leader otherwise reaches first. False in production.
    /// </summary>
    internal volatile bool TestSkipCatchUp;

    private int checkpointsThatClosedAGap;

    /// <summary>
    /// Test-only. How many entry checkpoints of this engine found the persisted version behind their base
    /// version and wrote the full schema.
    /// </summary>
    internal int CheckpointsThatClosedAGapForTesting => Volatile.Read(ref checkpointsThatClosedAGap);

    private int lostCheckpointsRepaired;

    /// <summary>
    /// Test-only. How many times <see cref="RepairLostCheckpointAsync"/> wrote the full schema and ended the
    /// degraded state of a database on this engine.
    /// </summary>
    internal int LostCheckpointsRepairedForTesting => Volatile.Read(ref lostCheckpointsRepaired);

    public SchemaCheckpointWriter(ILogger<ICamusDB> logger)
    {
        this.logger = logger;
    }

    /// <summary>
    /// Bound on the checkpoint commit. The delta is already committed, so a checkpoint that cannot
    /// land promptly must fail and be retried rather than hold the proposer indefinitely.
    /// </summary>
    private static readonly TimeSpan CheckpointCommitTimeout = TimeSpan.FromSeconds(30);

    /// <summary>Attempts of a checkpoint whatever its failure is.</summary>
    private const int MinPersistAttempts = 3;

    /// <summary>
    /// How long a checkpoint starts further attempts after a transient failure. A checkpoint writes through
    /// the partition leaders, and one of them can be a node that died a moment ago: the write fails at once
    /// until the others elect a leader. Attempts that end before the election would mark a healthy node
    /// degraded, and it refuses schema changes until a later sweep repairs its checkpoint.
    /// </summary>
    private const int TransientPersistWindowMs = 10_000;

    private const int MaxPersistRetryDelayMs = 500;

    /// <summary>
    /// Writes the KV checkpoint of a committed entry, again after a failure. Never throws: a checkpoint that
    /// cannot be written marks this node degraded and asks it to give up the schema leadership.
    /// </summary>
    internal async Task PersistSchemaCheckpointWithRetryAsync(
        DatabaseDescriptor database,
        SchemaChangeLogEntry entry,
        string? droppedTableId,
        string? droppedViewId,
        string? droppedSequenceId,
        IReadOnlyList<ChangeSetCheckpointDelta>? changeSetDropped = null
    )
    {
        long started = Environment.TickCount64;

        for (int attempt = 1; ; attempt++)
        {
            try
            {
                await PersistSchemaCheckpointAsync(database, entry, droppedTableId, droppedViewId, droppedSequenceId, changeSetDropped).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (attempt < MinPersistAttempts
                || IsTransientPersistFailure(ex) && Environment.TickCount64 - started < TransientPersistWindowMs)
            {
                logger.LogWarning(
                    ex,
                    "Schema checkpoint persist attempt {Attempt} failed for database {DbName} version {Version}; retrying",
                    attempt,
                    database.Name,
                    entry.ToVersion
                );

                await Task.Delay(Math.Min(50 * attempt, MaxPersistRetryDelayMs)).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                // Persist exhausted — the Raft commit already succeeded and the change is
                // live cluster-wide, so do NOT surface this to the client. Mark this node's
                // schema subsystem degraded and request a deferred schema-partition step-down.
                // The step-down is deferred (fired after the in-flight DDL CommitAsync) because
                // in single-partition clusters the schema and KV partitions are the same: stepping
                // down before CommitAsync would invalidate the in-flight KV transaction.
                // The next checkpoint of a later entry, on this node or on the next leader, finds the
                // persisted version behind it and writes the whole schema; a restart replays the log.
                // The coordinator job sweep repairs this node's checkpoint and ends the degraded state
                // (RepairLostCheckpointAsync), so a stall that outlasts these attempts does not leave the
                // node refusing schema changes until it restarts.
                Log.LogSchemaCheckpointExhausted(logger, ex, attempt, database.Name, entry.ToVersion);

                database.MarkSchemaSubsystemDegraded(entry.ToVersion);
                database.RequestDeferredSchemaStepDown();

                return; // swallow: committed log is the source of truth; degraded flag gates future DDL
            }
        }
    }

    /// <summary>
    /// True for a failure that a leader election or a short wait ends: a partition leader that cannot be
    /// reached, or a commit that was refused and may be tried again.
    /// </summary>
    private static bool IsTransientPersistFailure(Exception ex) => ex switch
    {
        CamusDBException refused => refused.Code is CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.TransactionConflict,
        KahunaServerException failure => failure.ResponseType != KeyValueResponseType.StorageCorrupt,
        RpcException unreachable => KahunaRetryPolicy.IsTransientTransportFailure(unreachable, CancellationToken.None),
        _ => false,
    };

    internal async Task PersistSchemaCheckpointAsync(
        DatabaseDescriptor database,
        SchemaChangeLogEntry entry,
        string? droppedTableId,
        string? droppedViewId,
        string? droppedSequenceId,
        IReadOnlyList<ChangeSetCheckpointDelta>? changeSetDropped = null
    )
    {
        if (TestPersistCheckpointException is { } fault)
            throw fault;

        if (TestFailCheckpointOf is { } failsOf && failsOf(entry))
            throw new InvalidOperationException($"test: the checkpoint of {entry.Op} {entry.FromVersion}->{entry.ToVersion} fails");

        // Before the transaction opens, never inside it — see the method's remarks.
        await SchemaHistoryStore.PreloadContentsRetirementHistoriesAsync(database).ConfigureAwait(false);

        // High priority: this persists the KV checkpoint for a schema change that Raft has already
        // committed. Delaying it behind a queue of ordinary traffic stalls DDL for the whole cluster,
        // and the commit here is already bounded by CheckpointCommitTimeout — so waiting at the
        // admission gate would eat that budget and turn a busy node into a persist failure.
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
            priority: TransactionPriority.High
        ).ConfigureAwait(false);

        try
        {
            bool closesGap = await PersistedVersionIsBehindAsync(database, entry, tx).ConfigureAwait(false);

            if (Apply.ChangeSetDeltaApplier.IsChangeSetOp(entry.Op))
                await StageChangeSetCheckpointAsync(database, entry, changeSetDropped, tx).ConfigureAwait(false);
            else
                await StageEntryCheckpointAsync(database, entry, droppedTableId, droppedViewId, droppedSequenceId, tx).ConfigureAwait(false);

            IReadOnlyList<ContentsRetirementIntent> retirements;
            IReadOnlyList<DroppedTableIntent> drops;
            bool stagedPurge;

            if (closesGap)
            {
                // The checkpoint of an earlier entry is not on disk, and this one moves the persisted version
                // past it. The whole schema in memory holds that entry, so it is written in this transaction.
                logger.LogWarning(
                    "The schema checkpoint of database {DbName} is at a version below {FromVersion}; the checkpoint of version {ToVersion} writes the full schema",
                    database.Name, entry.FromVersion, entry.ToVersion);

                (retirements, drops, stagedPurge) = await StageFullSchemaAsync(database, tx, entry.ToVersion, entry).ConfigureAwait(false);
            }
            else
            {
                // In the same transaction as the live table meta above, so the relation can never be
                // durable on its new key-space without the old one being recoverable.
                retirements = await ContentsRetirementStore.PersistContentsRetirementsAsync(database, tx).ConfigureAwait(false);

                // The drops this node applied whose checkpoint is not on disk, before this checkpoint moves the
                // persisted version past them; see DroppedTableIntent.
                (drops, stagedPurge) = await DroppedTableStore.PersistAsync(database, tx, entry).ConfigureAwait(false);
            }

            using CancellationTokenSource cts = new(CheckpointCommitTimeout);
            await database.Transactions.CommitAsync(tx, cts.Token).ConfigureAwait(false);

            if (closesGap)
                Interlocked.Increment(ref checkpointsThatClosedAGap);

            database.CompleteContentsRetirements(retirements);
            database.CompleteDroppedTables(drops);

            // The purge record is durable now. The next sweep looks for it, whatever happens to the
            // statement that proposed the drop after this point.
            if (stagedPurge || WritesDroppedTablePurge(entry) || entry.Op == SchemaOp.DropSequence && droppedSequenceId is not null)
                database.MarkDeferredPurgesDue();
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    /// <summary>Attempt ceiling of the version key's lock, the same as the meta-key writer's.</summary>
    private const int VersionKeyLockAttempts = 32;

    /// <summary>
    /// True when the persisted schema version is below the base version of <paramref name="entry"/>. The
    /// checkpoint of an earlier entry is then not on disk: its proposer used up its attempts, or it is still
    /// trying. The checkpoint of <paramref name="entry"/> alone would move the version past that entry, and a
    /// node that loads the checkpoint skips the schema log up to the version, so it would never see the
    /// earlier change.
    ///
    /// <para>The version key is locked in <paramref name="tx"/> before it is read, so no other checkpoint moves
    /// it until this one ends. A checkpoint that writes the version key later in the same transaction takes
    /// the same lock again. The read is a plain read of the latest committed value, as the coordinator-job fence
    /// reads its record. An absent key reads as version 0, the version of a database that has persisted no
    /// schema.</para>
    /// </summary>
    private static async Task<bool> PersistedVersionIsBehindAsync(DatabaseDescriptor database, SchemaChangeLogEntry entry, KvTransaction tx) =>
        await LockAndReadPersistedVersionAsync(database, tx).ConfigureAwait(false) < entry.FromVersion;

    /// <summary>
    /// Locks the version key in <paramref name="tx"/> and reads the latest committed persisted version; see
    /// <see cref="PersistedVersionIsBehindAsync"/>. An absent key reads as 0.
    /// </summary>
    private static async Task<long> LockAndReadPersistedVersionAsync(DatabaseDescriptor database, KvTransaction tx)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;
        string versionKey = MetaKeys.VersionKey(database.Id);

        await CatalogKeyLock.AcquireExclusiveAsync(kahuna, tx, versionKey, VersionKeyLockAttempts, "meta").ConfigureAwait(false);

        (KeyValueResponseType type, ReadOnlyKeyValueEntry? stored) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, versionKey, -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(type);

        return type == KeyValueResponseType.Get && stored?.Value is { Length: > 0 } bytes
            ? MetaJsonSerializer.DeserializeCompat(bytes, MetaJsonContext.Default.Int64)
            : 0;
    }

    /// <summary>
    /// Writes the whole in-memory schema of a node whose checkpoint failed every attempt
    /// (<see cref="DatabaseDescriptor.SchemaSubsystemDegraded"/>), then ends the degraded state. The coordinator
    /// job sweep calls it on each tick while the node is degraded, so a node recovers once the cause is gone: a
    /// stalled node that held the version key's lock runs again, or a partition elects a leader. Returns true
    /// when the degraded state ended.
    ///
    /// <para>The write takes the version key's lock and reads the persisted version first, as an entry
    /// checkpoint does, so no other checkpoint moves the version until it commits. It writes at the version that
    /// memory holds, which is at or above the lost version because this node applied the entry before it tried
    /// its checkpoint. The full write runs even when the persisted version is already at or above the lost
    /// version: an entry checkpoint writes the version that memory holds when it runs, so a persisted version
    /// does not prove that the checkpoint of every version below it is on disk.</para>
    ///
    /// <para>A persisted version above the one in memory means this node has not applied the latest entries
    /// yet. The pass writes nothing, because the write would move the version back, and the next tick tries
    /// again.</para>
    ///
    /// <para>A failure (the lock is still held, a partition has no leader) leaves the node degraded and throws;
    /// the sweep logs it and tries again on its next tick. Runs without the schema lock, like every checkpoint
    /// (see the class summary).</para>
    /// </summary>
    internal async Task<bool> RepairLostCheckpointAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
    {
        long lostVersion = database.LostCheckpointVersion;

        if (lostVersion == 0)
            return false;

        if (TestPersistCheckpointException is { } fault)
            throw fault;

        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"RepairLostCheckpointAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        // Read before the transaction opens: the version the full write stores, and the bound of the clear.
        long schemaVersion = database.Schema.SchemaVersion;

        if (schemaVersion < lostVersion)
            return false;

        if (!await WriteFullSchemaForwardAsync(database, schemaVersion, writeAtStoredVersion: true, cancellationToken).ConfigureAwait(false))
            return false;

        if (!database.TryClearSchemaSubsystemDegraded(schemaVersion))
            return false;

        Interlocked.Increment(ref lostCheckpointsRepaired);
        Log.LogLostSchemaCheckpointRepaired(logger, database.Name, lostVersion, schemaVersion);
        return true;
    }

    private int checkpointsCaughtUp;

    /// <summary>
    /// Test-only. How many times <see cref="CatchUpCheckpointAsync"/> found the stored version below the version
    /// in memory and wrote the full schema on this engine.
    /// </summary>
    internal int CheckpointsCaughtUpForTesting => Volatile.Read(ref checkpointsCaughtUp);

    /// <summary>
    /// Run by the schema leader of a cluster. When the stored checkpoint version is below the version this node
    /// has applied, writes the whole in-memory schema at that version. Returns true when it wrote.
    ///
    /// <para><b>A checkpoint nobody else writes.</b> The proposer of an entry writes its checkpoint after the
    /// entry commits. A proposer that dies in between leaves the checkpoint below the committed log, and the
    /// new leader inherits the entry without writing anything. Until some node writes it, a node that missed
    /// the entry cannot repair: the freshness check compares memory with the checkpoint and finds them equal,
    /// and Kommander does not deliver the entry again (<see cref="SchemaFreshnessReconciler"/>). No later entry
    /// can close the gap either, because the leader proposes only after every live node acknowledged the
    /// previous version, and the lagging node never does. Schema changes of the whole database then wait until
    /// a node that holds the entry in its log restarts. The coordinator job sweep calls this on each tick, and a
    /// node that wins the schema leadership calls it at once.</para>
    ///
    /// <para><b>Forward only.</b> The write locks the version key and reads the stored version first, as every
    /// checkpoint does, and writes only when that version is still below the one in memory. It also repairs a
    /// version that a late writer moved back.</para>
    ///
    /// <para>Skipped while this node has a proposal between its send and the end of its entry checkpoint
    /// (<see cref="DatabaseDescriptor.SchemaProposalsInFlight"/>) and while a schema change holds the DDL gate:
    /// a gap seen then is that checkpoint in flight. Only the schema leader proposes, so a gap seen with neither
    /// is a checkpoint nobody writes. Skipped on a degraded node, whose lost checkpoint
    /// <see cref="RepairLostCheckpointAsync"/> writes, and in standalone mode, where a schema change writes its
    /// checkpoint in its own transaction. Runs without the schema lock, like every checkpoint (see the class
    /// summary).</para>
    /// </summary>
    internal async Task<bool> CatchUpCheckpointAsync(DatabaseDescriptor database, CancellationToken cancellationToken)
    {
        if (TestSkipCatchUp || !database.Kahuna.IsClusterMode || database.SchemaSubsystemDegraded || database.SchemaProposalsInFlight > 0)
            return false;

        // A plain read first: on almost every tick the checkpoint is current and nothing else runs.
        long? stored = await SchemaLoader.TryReadPersistedVersionAsync(database, cancellationToken).ConfigureAwait(false);

        if ((stored ?? 0) >= database.Schema.SchemaVersion)
            return false;

        if (!await database.SchemaDdlSemaphore.WaitAsync(0, cancellationToken).ConfigureAwait(false))
            return false;

        try
        {
            if (TestPersistCheckpointException is { } fault)
                throw fault;

            // A proposal that does not hold the gate can have started since the first check.
            if (database.SchemaProposalsInFlight > 0)
                return false;

            long schemaVersion = database.Schema.SchemaVersion;

            if (!await WriteFullSchemaForwardAsync(database, schemaVersion, writeAtStoredVersion: false, cancellationToken).ConfigureAwait(false))
                return false;

            Interlocked.Increment(ref checkpointsCaughtUp);
            Log.LogSchemaCheckpointCaughtUp(logger, database.Name, stored ?? 0, schemaVersion);
            return true;
        }
        finally
        {
            database.SchemaDdlSemaphore.Release();
        }
    }

    /// <summary>
    /// Writes the whole in-memory schema at <paramref name="schemaVersion"/> in one transaction
    /// (<see cref="StageFullSchemaAsync"/>), unless that would move the stored version back. Returns true when it
    /// wrote.
    ///
    /// <para>The version key is locked in the transaction and read before anything is written, so no other
    /// checkpoint moves it until this one ends. A stored version above <paramref name="schemaVersion"/> means
    /// another node wrote changes this node has not applied: the write would move the version back and replace
    /// the newer schema with the older one, so nothing is written. At the stored version itself the write runs
    /// only when <paramref name="writeAtStoredVersion"/> is true, for a caller that repairs objects a lost entry
    /// checkpoint left out.</para>
    /// </summary>
    private async Task<bool> WriteFullSchemaForwardAsync(
        DatabaseDescriptor database, long schemaVersion, bool writeAtStoredVersion, CancellationToken cancellationToken)
    {
        // Before the transaction opens, never inside it; see PersistSchemaCheckpointAsync.
        await SchemaHistoryStore.PreloadContentsRetirementHistoriesAsync(database).ConfigureAwait(false);

        // High priority for the reason PersistSchemaCheckpointAsync gives: schema changes wait for it.
        KvTransaction tx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
            priority: TransactionPriority.High,
            cancellationToken: cancellationToken
        ).ConfigureAwait(false);

        try
        {
            long persisted = await LockAndReadPersistedVersionAsync(database, tx).ConfigureAwait(false);

            if (persisted > schemaVersion || persisted == schemaVersion && !writeAtStoredVersion)
                return false;

            cancellationToken.ThrowIfCancellationRequested();

            (IReadOnlyList<ContentsRetirementIntent> retirements, IReadOnlyList<DroppedTableIntent> drops, bool stagedPurge) =
                await StageFullSchemaAsync(database, tx, schemaVersion, handledEntry: null).ConfigureAwait(false);

            using CancellationTokenSource cts = new(CheckpointCommitTimeout);
            await database.Transactions.CommitAsync(tx, cts.Token).ConfigureAwait(false);

            database.CompleteContentsRetirements(retirements);
            database.CompleteDroppedTables(drops);

            if (stagedPurge)
                database.MarkDeferredPurgesDue();

            return true;
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }
    }

    /// <summary>True for a <c>DropTable</c> entry whose checkpoint writes a purge record.</summary>
    private static bool WritesDroppedTablePurge(SchemaChangeLogEntry entry) =>
        entry.Op == SchemaOp.DropTable
        && SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry) is { Deferred: false, PurgeStorageId.Length: > 0 };

    /// <summary>
    /// Writes into <paramref name="tx"/> what one applied delta changed: the meta key of the object it
    /// created, altered or renamed, or the deletion of the object it dropped, plus the version key. Reads
    /// the object from the schema after the apply, by the name it has then. A drop of a table without
    /// retention or of a sequence outside a transaction also writes the purge record of what it left. The
    /// publish of a change set passes <paramref name="persistedTables"/>.
    /// </summary>
    private async Task StageEntryCheckpointAsync(
        DatabaseDescriptor database,
        SchemaChangeLogEntry entry,
        string? droppedTableId,
        string? droppedViewId,
        string? droppedSequenceId,
        KvTransaction tx,
        TableSchema? droppedTable = null,
        HashSet<string>? persistedTables = null)
    {
        {
            // View ops write the view meta key family, not a table blob. They are checked first
            // because GetEntryTableName below has no answer for them — a view is not a table, and
            // asking it for one would throw on every view DDL.
            // Sequence ops write the sequence meta key family, not a table blob, and are checked
            // first for the same reason the view arm is: GetEntryTableName has no answer for them.
            // Extension ops write the extension meta key family, not a table blob, and are checked
            // first for the same reason the sequence arm is.
            // Edition ops write the edition records: the edition the delta names and its parent, since a state
            // step can move both and the first migration also writes the baseline record.
            if (EditionDeltaApplier.IsEditionOp(entry.Op))
            {
                await SchemaMetaStore.PersistEditionsAsync(database, EditionDeltaApplier.RecordsWrittenBy(database.Schema, entry), tx).ConfigureAwait(false);
            }
            else if (ExtensionDeltaApplier.IsExtensionOp(entry.Op))
            {
                await SchemaMetaStore.PersistSchemaExtensionAsync(database, ExtensionDeltaApplier.GetExtensionName(entry), tx).ConfigureAwait(false);
            }
            // Function ops write the function meta key family, and are checked first for the same reason.
            else if (InlineFunctionDeltaApplier.IsFunctionOp(entry.Op))
            {
                await SchemaMetaStore.PersistSchemaFunctionAsync(database, InlineFunctionDeltaApplier.GetFunctionName(entry), tx).ConfigureAwait(false);
            }
            // Procedure ops write the procedure meta key family, and are checked first for the same reason.
            else if (InlineProcedureDeltaApplier.IsProcedureOp(entry.Op))
            {
                await SchemaMetaStore.PersistSchemaProcedureAsync(database, InlineProcedureDeltaApplier.GetProcedureName(entry), tx).ConfigureAwait(false);
            }
            else if (entry.Op is SchemaOp.CreateSequence or SchemaOp.RenameSequence or SchemaOp.AlterSequence)
            {
                SequenceSchema? sequenceSchema = ResolveEntrySequence(database, entry);

                // Null means the sequence was already gone when this entry applied — an idempotent
                // re-delivery, or an alter that lost to a drop. Only the version advances.
                if (sequenceSchema is not null)
                    await SchemaMetaStore.PersistSchemaSequenceAsync(database, sequenceSchema, tx).ConfigureAwait(false);
            }
            else if (entry.Op == SchemaOp.DropSequence)
            {
                // Null means the sequence was already gone when this entry was applied. There is no
                // key left to delete, so only the version advances.
                if (droppedSequenceId is not null)
                {
                    await SchemaMetaStore.DeleteSchemaSequenceAsync(database, droppedSequenceId, tx).ConfigureAwait(false);

                    // A drop outside a transaction writes the record that deletes the counter with the delete
                    // of the sequence key, so a crash after this checkpoint cannot leave a counter that nothing
                    // names. The commit of a change set already wrote a record for each sequence it drops, and
                    // only the publish of a change set passes persistedTables.
                    bool inChangeSet = persistedTables is not null;

                    if (!inChangeSet)
                        await WriteDroppedSequencePurgeAsync(database.Kahuna.Kahuna, tx, database.Id, droppedSequenceId, entry.ToVersion).ConfigureAwait(false);
                }
            }
            else if (entry.Op is SchemaOp.CreateView or SchemaOp.ReplaceView or SchemaOp.RenameView or SchemaOp.SetViewDefinition)
            {
                string viewName = GetEntryViewName(entry);
                if (database.Schema.Views.TryGetValue(viewName, out ViewSchema? viewSchema))
                    await SchemaMetaStore.PersistSchemaViewAsync(database, viewSchema, tx).ConfigureAwait(false);

                await PersistRenameDependentViewsAsync(database, entry, tx).ConfigureAwait(false);
            }
            else if (entry.Op == SchemaOp.DropView)
            {
                // Null means the view was already gone when this entry was applied — an idempotent
                // re-delivery. There is no key left to delete, so only the version advances.
                if (droppedViewId is not null)
                    await SchemaMetaStore.DeleteSchemaViewAsync(database, droppedViewId, tx).ConfigureAwait(false);
            }
            else if (entry.Op == SchemaOp.SetMaterializedViewState)
            {
                // Keyed by table id, so resolve the relation the same way apply did rather than by
                // name — a concurrent rename must not send this checkpoint to the wrong relation.
                SchemaSetMatViewStatePayload matViewPayload = SchemaDeltaApplier.DecodePayload<SchemaSetMatViewStatePayload>(entry);

                // Keyed by the materialized view's own id in both cases: a swap keeps that id and
                // changes only which key-space it reads, so the checkpoint always writes the same key.
                TableSchema? persisted = SchemaDeltaApplier.FindRelationById(database.Schema, matViewPayload.TableId);

                if (persisted is not null && !string.IsNullOrEmpty(matViewPayload.SwapToTableId))
                    await ContentsRetirementStore.RetireReplacedMaterializedViewStorageAsync(
                        database, persisted, matViewPayload.SwapToTableId, entry, tx).ConfigureAwait(false);

                if (persisted is not null)
                    await SchemaMetaStore.PersistSchemaTableAsync(database, persisted, entry.ToVersion, tx).ConfigureAwait(false);
            }
            else if (entry.Op == SchemaOp.TruncateTable)
            {
                // Keyed by id, like the materialized-view arm: a truncate keeps the relation's name,
                // but a concurrent rename must not be able to send this checkpoint elsewhere.
                SchemaTruncateTablePayload truncatePayload = SchemaDeltaApplier.DecodePayload<SchemaTruncateTablePayload>(entry);
                TableSchema? truncated = SchemaDeltaApplier.FindRelationById(database.Schema, truncatePayload.TableId);

                if (truncated is not null)
                    await SchemaMetaStore.PersistSchemaTableAsync(database, truncated, entry.ToVersion, tx).ConfigureAwait(false);
            }
            else if (entry.Op == SchemaOp.DropTable)
            {
                if (droppedTableId is not null)
                {
                    SchemaDropTablePayload dropPayload = SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry);

                    // A drop without retention outside a transaction co-commits its purge record with the
                    // meta-key delete in THIS checkpoint transaction, as a deferred drop does its orphan
                    // record, so the table can never leave the persisted schema with nothing that removes
                    // its data. Built from the replicated entry, so every node writes the same record.
                    DeferredPurgeRecord? purge = !dropPayload.Deferred && dropPayload.PurgeStorageId is { Length: > 0 } purgeStorageId
                        ? DeferredPurgeRecord.ForDroppedTable(
                            droppedTableId, purgeStorageId, dropPayload.PurgeIndexIds ?? [], dropPayload.PurgeSequenceIds ?? [], entry.ToVersion)
                        : null;

                    // A deferred drop co-commits the orphan record with the meta-key delete in THIS
                    // checkpoint transaction, so the detach can never be durable without the recovery
                    // record. FormerName + DroppedAt come from the replicated entry so they are identical
                    // regardless of which node persists.
                    await SchemaMetaStore.PersistDroppedTableAsync(
                        database, droppedTableId, entry.ToVersion, tx,
                        deferred: dropPayload.Deferred,
                        formerName: dropPayload.TableName,
                        droppedAt: entry.Ts,
                        capturedSchema: droppedTable,
                        purge: purge,
                        sequenceIds: dropPayload.PurgeSequenceIds).ConfigureAwait(false);
                }
            }
            else
            {
                string tableName = GetEntryTableName(entry);

                // The publish of a change set stages every delta, and several deltas can name one table;
                // its final state is written once.
                if (database.Schema.Tables.TryGetValue(tableName, out TableSchema? tableSchema)
                    && (persistedTables is null || tableSchema.Id is null || persistedTables.Add(tableSchema.Id)))
                    await SchemaMetaStore.PersistSchemaTableAsync(database, tableSchema, entry.ToVersion, tx).ConfigureAwait(false);

                // A materialized view created WITH DATA adopted its staging relation in this entry. The
                // staging relation is gone from the schema; its meta key goes in the same transaction, or a
                // reopen would load a relation nothing can reach that owns the view's key-space.
                if (entry.Op is SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView
                    && SchemaDeltaApplier.DecodePayload<SchemaCreateTablePayload>(entry).AdoptStagingTableId is { Length: > 0 } adopted)
                    await MetaKeyWriter.DeleteMetaKey(database.Kahuna.Kahuna, tx, MetaKeys.TableKey(database.Id, adopted)).ConfigureAwait(false);

                // A rename carries its dependents' rewritten bodies, so they are checkpointed in the
                // very transaction that persists the rename. Splitting them would put back on disk the
                // same half-applied state the single delta removes from memory.
                await PersistRenameDependentViewsAsync(database, entry, tx).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Writes into <paramref name="tx"/> what a change-set entry changed.
    /// <list type="bullet">
    /// <item>A pending entry writes its pending record, so a reopen restores the change set even when the
    /// schema log no longer holds the entry, and the version key.</item>
    /// <item>A publish stages every delta of its change set as <see cref="StageEntryCheckpointAsync"/> stages
    /// a single entry, with the dropped ids the publisher captured before the apply, then deletes the
    /// pending record and the decision key. All of it commits in this one transaction.</item>
    /// <item>An abort deletes the pending record, and the decision key when a resolver wrote one. The
    /// decision key of a transaction that aborts itself is absent, and its lock can still be held: the
    /// rollback of the transaction may not have reached it, and only the lease frees it then. A delete would
    /// wait for that lock, use up the attempts of the checkpoint, and mark this node degraded.</item>
    /// </list>
    /// A decision for a change set that was not pending stages only the version key: the publish or the
    /// abort that ended it already wrote its checkpoint.
    /// </summary>
    private async Task StageChangeSetCheckpointAsync(
        DatabaseDescriptor database,
        SchemaChangeLogEntry entry,
        IReadOnlyList<ChangeSetCheckpointDelta>? changeSetDropped,
        KvTransaction tx)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;

        if (entry.Op == SchemaOp.PendingChangeSet)
        {
            SchemaChangeSetPayload pending = SchemaDeltaApplier.DecodePayload<SchemaChangeSetPayload>(entry);

            // Only when the entry recorded the change set: a refused pending entry left nothing pending.
            if (database.Schema.PendingChangeSet is { } recorded
                && string.Equals(recorded.ChangeSetId, pending.ChangeSetId, StringComparison.Ordinal))
                await MetaKeyWriter.WriteMetaKey(
                    kahuna, tx, MetaKeys.ChangeSetKey(database.Id, pending.ChangeSetId),
                    Replication.SchemaChangeLogEntryCodec.Encode(recorded.PendingEntry)).ConfigureAwait(false);

            await WriteVersionKeyAsync(kahuna, tx, database.Id, entry.ToVersion).ConfigureAwait(false);
            return;
        }

        SchemaChangeSetDecisionPayload decision = SchemaDeltaApplier.DecodePayload<SchemaChangeSetDecisionPayload>(entry);

        if (entry.Op == SchemaOp.PublishChangeSet && changeSetDropped is not null)
        {
            HashSet<string> persistedTables = new(StringComparer.Ordinal);

            for (int i = 0; i < changeSetDropped.Count; i++)
            {
                ChangeSetCheckpointDelta dropped = changeSetDropped[i];
                await StageEntryCheckpointAsync(
                    database, dropped.Delta, dropped.TableId, dropped.ViewId, dropped.SequenceId, tx,
                    dropped.DroppedTable, persistedTables).ConfigureAwait(false);
            }
        }

        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.ChangeSetKey(database.Id, decision.ChangeSetId)).ConfigureAwait(false);

        string decisionKey = MetaKeys.ChangeSetDecisionKey(database.Id, decision.ChangeSetId);

        // Read outside the transaction: the latest committed value, which no lock holds back.
        if (entry.Op != SchemaOp.AbortChangeSet
            || await Transactional.ChangeSetCommitter.ReadDecisionAsync(kahuna, HLCTimestamp.Zero, decisionKey, CancellationToken.None).ConfigureAwait(false) is not null)
            await MetaKeyWriter.DeleteMetaKey(kahuna, tx, decisionKey).ConfigureAwait(false);

        await WriteVersionKeyAsync(kahuna, tx, database.Id, entry.ToVersion).ConfigureAwait(false);
    }

    private static async Task WriteVersionKeyAsync(IKahuna kahuna, KvTransaction tx, string databaseId, long version)
    {
        byte[] versionBytes = MetaJsonSerializer.Serialize(version, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(databaseId), versionBytes).ConfigureAwait(false);
    }

    /// <summary>
    /// Persists the view and materialized-view bodies a rename rewrote, in the caller's checkpoint
    /// transaction. A no-op for any other operation, and for a rename nothing depended on.
    /// </summary>
    internal async Task PersistRenameDependentViewsAsync(
        DatabaseDescriptor database, SchemaChangeLogEntry entry, KvTransaction tx)
    {
        if (entry.Op is not (SchemaOp.RenameTable or SchemaOp.RenameView))
            return;

        SchemaRenamePayload payload = SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry);

        if (payload.DependentViewDefinitions is not { Count: > 0 } rewrites)
            return;

        foreach (string viewName in rewrites.Keys)
        {
            if (database.Schema.Views.TryGetValue(viewName, out ViewSchema? dependent))
                await SchemaMetaStore.PersistSchemaViewAsync(database, dependent, tx).ConfigureAwait(false);
            else if (database.Schema.Tables.TryGetValue(viewName, out TableSchema? relation) && relation.IsMaterializedView)
                await SchemaMetaStore.PersistSchemaTableAsync(database, relation, tx).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// The sequence record this entry left in the schema, resolved the same way apply resolved it:
    /// by name for a create, by the post-rename name for a rename, and by immutable id for an
    /// alter — which is keyed by id precisely so a concurrent rename cannot redirect it.
    /// </summary>
    private static SequenceSchema? ResolveEntrySequence(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        switch (entry.Op)
        {
            case SchemaOp.CreateSequence:
                database.Schema.Sequences.TryGetValue(
                    SchemaDeltaApplier.DecodePayload<SchemaSequencePayload>(entry).SequenceName, out SequenceSchema? created);
                return created;

            case SchemaOp.RenameSequence:
                database.Schema.Sequences.TryGetValue(
                    SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry).NewName, out SequenceSchema? renamed);
                return renamed;

            case SchemaOp.AlterSequence:
                return database.Schema.FindSequenceById(
                    SchemaDeltaApplier.DecodePayload<SchemaAlterSequencePayload>(entry).SequenceId);

            default:
                return null;
        }
    }

    /// <summary>
    /// The name the view lives under <b>after</b> the entry has been applied — which for a rename is
    /// the new name, since the checkpoint has to find the view in the map to persist it.
    /// </summary>
    private static string GetEntryViewName(SchemaChangeLogEntry entry) => entry.Op switch
    {
        SchemaOp.CreateView or SchemaOp.ReplaceView => SchemaDeltaApplier.DecodePayload<SchemaViewPayload>(entry).ViewName,
        SchemaOp.RenameView => SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry).NewName,
        SchemaOp.SetViewDefinition => SchemaDeltaApplier.DecodePayload<SchemaSetViewDefinitionPayload>(entry).ViewName,
        _ => throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Cannot resolve view name for schema operation '{entry.Op}'"
        )
    };

    private static string GetEntryTableName(SchemaChangeLogEntry entry) => entry.Op switch
    {
        SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView
            => SchemaDeltaApplier.DecodePayload<SchemaCreateTablePayload>(entry).TableName,
        SchemaOp.RelinkTable => SchemaDeltaApplier.DecodePayload<SchemaRelinkTablePayload>(entry).TableName,
        SchemaOp.AddColumn or SchemaOp.DropColumn => SchemaDeltaApplier.DecodePayload<SchemaAlterColumnPayload>(entry).TableName,
        SchemaOp.SetElementState => SchemaDeltaApplier.DecodePayload<SchemaElementStatePayload>(entry).TableName,
        SchemaOp.DropTable => SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry).TableName,
        SchemaOp.AddIndex or SchemaOp.DropIndex => SchemaDeltaApplier.DecodePayload<SchemaIndexPayload>(entry).TableName,
        // For RenameColumn/RenameIndex the table name is unchanged; for RenameTable the table
        // lives under the new name after apply, so use NewName so the persist path finds it.
        SchemaOp.RenameTable => SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry).NewName,
        SchemaOp.RenameColumn or SchemaOp.RenameIndex => SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry).TableName,
        SchemaOp.AddCheckConstraint or SchemaOp.DropCheckConstraint => SchemaDeltaApplier.DecodePayload<SchemaCheckConstraintPayload>(entry).TableName,
        SchemaOp.SetTableSettings => SchemaDeltaApplier.DecodePayload<SchemaSetTableSettingsPayload>(entry).TableName,
        SchemaOp.SetComment => SchemaDeltaApplier.DecodePayload<SchemaSetCommentPayload>(entry).TableName,
        SchemaOp.SetColumnNotNull => SchemaDeltaApplier.DecodePayload<SchemaSetColumnNotNullPayload>(entry).TableName,
        SchemaOp.SetColumnStorage => SchemaDeltaApplier.DecodePayload<SchemaSetColumnStoragePayload>(entry).TableName,
        SchemaOp.SetColumnUsing => SchemaDeltaApplier.DecodePayload<SchemaColumnUsingPayload>(entry).TableName,
        SchemaOp.TruncateTable => SchemaDeltaApplier.DecodePayload<SchemaTruncateTablePayload>(entry).TableName,
        SchemaOp.AddForeignKey => SchemaDeltaApplier.DecodePayload<SchemaAddForeignKeyPayload>(entry).TableName,
        SchemaOp.CreateTrigger => SchemaDeltaApplier.DecodePayload<SchemaCreateTriggerPayload>(entry).TableName,
        SchemaOp.DropTrigger => SchemaDeltaApplier.DecodePayload<SchemaDropTriggerPayload>(entry).TableName,
        _ => throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Cannot resolve table name for schema operation '{entry.Op}'"
        )
    };

    /// <summary>
    /// Re-persists the complete in-memory schema in a single KV transaction (see <see cref="StageFullSchemaAsync"/>).
    /// Called after log replay completes (<c>OnRestoreFinished</c>) to bring the on-disk checkpoint up to the
    /// version the replay reached. Returns false when it wrote nothing because the stored version is above the
    /// one in memory. Respects <see cref="TestPersistCheckpointException"/> so checkpoint fault-injection tests
    /// are not accidentally fired here.
    ///
    /// <para><b>A replay can end below the stored checkpoint.</b> The checkpoint is shared by the whole cluster.
    /// A node that restarts replays its own log, which lacks the entries committed while it was down, and
    /// another node can write a newer checkpoint between this node's load and this write. Writing then would
    /// move the stored version back and replace the newer schema with this node's older one. The freshness
    /// check of this node would then compare memory with its own version and find nothing to repair, and every
    /// node that loads the checkpoint would read the older schema. So the write locks the version key and reads
    /// it first, and writes nothing when the stored version is ahead (<see cref="WriteFullSchemaForwardAsync"/>);
    /// the caller then installs the stored checkpoint.</para>
    /// </summary>
    internal async Task<bool> PersistFullSchemaCheckpointAsync(DatabaseDescriptor database)
    {
        if (TestPersistCheckpointException is { } fault)
            throw fault;

        // Must not be called while Schema lock is held (deadlock risk — see class doc).
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistFullSchemaCheckpointAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        return await WriteFullSchemaForwardAsync(
            database, database.Schema.SchemaVersion, writeAtStoredVersion: true, CancellationToken.None).ConfigureAwait(false);
    }

    /// <summary>
    /// Writes into <paramref name="tx"/> the whole in-memory schema, with <paramref name="schemaVersion"/> as the
    /// version key: every live table with the column layouts held in memory and its keyspace catalog, every
    /// view, sequence, installed extension and inline function, the pending change set, the contents
    /// retirements and the drops this node applied whose checkpoint is not on disk. It deletes the view,
    /// sequence, extension, function and change-set keys that memory no longer holds. Two callers: the full
    /// checkpoint after a log replay, and an entry checkpoint that finds the persisted version behind its base
    /// version (<see cref="PersistedVersionIsBehindAsync"/>). <paramref name="handledEntry"/> is the drop the
    /// caller staged itself.
    ///
    /// <para><b>A family left out here is lost.</b> A node that loads this checkpoint skips the schema log up to
    /// its version, so an object that the log created and this write does not hold never comes back, and a key
    /// that the log dropped and this write does not delete comes back. Each family that an entry checkpoint
    /// writes must be written here too.</para>
    ///
    /// <para><b>Every layout in memory is written, the current one and the older ones.</b> A row keeps the
    /// layout version it was written with. A layout whose entry checkpoint was lost is in memory only, and a row
    /// written under it cannot be decoded after a reopen without it. A history key is append-only, so writing a
    /// layout that is already on disk writes the same value again.</para>
    ///
    /// <para>The table, view and sequence sets are snapshots: a caller may run without the schema lock, which
    /// must not be held across these KV writes (see the class summary), and a concurrent apply can change the
    /// maps. The stale keys come from a plain read of the latest committed keys, outside
    /// <paramref name="tx"/>.</para>
    /// </summary>
    private static async Task<(IReadOnlyList<ContentsRetirementIntent> Retirements, IReadOnlyList<DroppedTableIntent> Drops, bool StagedPurge)> StageFullSchemaAsync(
        DatabaseDescriptor database, KvTransaction tx, long schemaVersion, SchemaChangeLogEntry? handledEntry)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(schemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        foreach (TableSchema table in database.Schema.Tables.Values.ToArray())
        {
            if (string.IsNullOrWhiteSpace(table.Id))
                continue;

            byte[] tableBytes = MetaJsonSerializer.Serialize(SchemaMetaStore.WithoutHistory(table), MetaJsonContext.Default.TableSchema);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.TableKey(database.Id, table.Id), tableBytes).ConfigureAwait(false);

            if (table.SchemaHistory is { } layouts)
            {
                // The first layout of each version, as the entry checkpoint picks the current one.
                HashSet<int> written = [];
                foreach (TableSchemaHistory layout in layouts)
                {
                    if (!written.Add(layout.Version))
                        continue;

                    byte[] historyBytes = MetaJsonSerializer.Serialize(layout, MetaJsonContext.Default.TableSchemaHistory);
                    await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.HistoryKey(database.Id, table.Id, layout.Version), historyBytes).ConfigureAwait(false);
                }
            }

            // The grow-only set of the table's index ids, as the entry checkpoint of an index change writes it.
            await SchemaMetaStore.WriteKeyspaceCatalogAsync(kahuna, tx, database.Id, table).ConfigureAwait(false);
        }

        SequenceSchema[] sequences = database.Schema.Sequences.Values.ToArray();
        HashSet<string> sequenceIds = new(StringComparer.Ordinal);
        List<string> droppedSequenceIds = [];

        foreach (SequenceSchema sequence in sequences)
        {
            if (string.IsNullOrWhiteSpace(sequence.Id))
                continue;

            sequenceIds.Add(sequence.Id);

            byte[] sequenceBytes = MetaJsonSerializer.Serialize(sequence, MetaJsonContext.Default.SequenceSchema);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.SequenceKey(database.Id, sequence.Id), sequenceBytes).ConfigureAwait(false);
        }

        // Every edition record. Records are never removed, so no stale edition key exists.
        if (database.Schema.Editions is { } editions)
        {
            foreach (CamusDB.Core.Catalogs.Editions.EditionRecord record in editions.Records)
            {
                byte[] recordBytes = MetaJsonSerializer.Serialize(record, MetaJsonContext.Default.EditionRecord);
                await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.EditionKey(database.Id, record.Number), recordBytes).ConfigureAwait(false);
            }
        }

        ViewSchema[] views = database.Schema.Views.Values.ToArray();
        HashSet<string> viewIds = new(StringComparer.Ordinal);

        foreach (ViewSchema view in views)
        {
            if (string.IsNullOrWhiteSpace(view.Id))
                continue;

            viewIds.Add(view.Id);

            byte[] viewBytes = MetaJsonSerializer.Serialize(view, MetaJsonContext.Default.ViewSchema);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ViewKey(database.Id, view.Id), viewBytes).ConfigureAwait(false);
        }

        // A record on disk that memory no longer holds is deleted: a dropped object whose checkpoint was lost
        // would otherwise come back on reopen, and the log, which resumes after this checkpoint's version, would
        // never remove it again. The pending change set of a committing transaction is replicated state too: a
        // reopen that loads this checkpoint must keep refusing other changes until it is published or aborted,
        // and a record of a change set that memory no longer holds pending is deleted.
        IReadOnlyDictionary<string, ExtensionDefinition> installed = database.Schema.Extensions;
        IReadOnlyDictionary<string, InlineFunctionDefinition> functions = database.Schema.Functions;
        IReadOnlyDictionary<string, InlineProcedureDefinition> procedures = database.Schema.Procedures;
        PendingSchemaChangeSet? pendingChangeSet = database.Schema.PendingChangeSet;

        string extensionKeyPrefix = MetaKeys.ExtensionKeyPrefix(database.Id);
        string functionKeyPrefix = MetaKeys.FunctionKeyPrefix(database.Id);
        string procedureKeyPrefix = MetaKeys.ProcedureKeyPrefix(database.Id);
        string changeSetKeyPrefix = MetaKeys.ChangeSetKeyPrefix(database.Id);
        string viewKeyPrefix = MetaKeys.ViewKeyPrefix(database.Id);
        string sequenceKeyPrefix = MetaKeys.SequenceKeyPrefix(database.Id);
        string purgeKeyPrefix = MetaKeys.PurgeKeyPrefix(database.Id);
        List<string> staleKeys = [];
        HashSet<string> namedCounters = new(StringComparer.Ordinal);

        // A plain read of the latest committed keys, outside the write transaction (no transaction id), so
        // the scan adds nothing to what that transaction reads or locks.
        await foreach ((string key, ReadOnlyKeyValueEntry stored) in kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, MetaKeys.MetaBucketPrefix(database.Id), null, true, null, true, 512,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false))
        {
            if (stored.Value is null)
                continue;

            if (key.StartsWith(purgeKeyPrefix, StringComparison.Ordinal))
            {
                AddNamedCounters(namedCounters, stored.Value);
                continue;
            }

            if (key.StartsWith(sequenceKeyPrefix, StringComparison.Ordinal))
            {
                string storedSequenceId = key[sequenceKeyPrefix.Length..];

                if (!sequenceIds.Contains(storedSequenceId))
                {
                    staleKeys.Add(key);
                    droppedSequenceIds.Add(storedSequenceId);
                }

                continue;
            }

            if (key.StartsWith(extensionKeyPrefix, StringComparison.Ordinal) && !installed.ContainsKey(key[extensionKeyPrefix.Length..])
                || key.StartsWith(functionKeyPrefix, StringComparison.Ordinal) && !functions.ContainsKey(key[functionKeyPrefix.Length..])
                || key.StartsWith(procedureKeyPrefix, StringComparison.Ordinal) && !procedures.ContainsKey(key[procedureKeyPrefix.Length..])
                || key.StartsWith(changeSetKeyPrefix, StringComparison.Ordinal) && !string.Equals(pendingChangeSet?.ChangeSetId, key[changeSetKeyPrefix.Length..], StringComparison.Ordinal)
                || key.StartsWith(viewKeyPrefix, StringComparison.Ordinal) && !viewIds.Contains(key[viewKeyPrefix.Length..]))
                staleKeys.Add(key);
        }

        if (pendingChangeSet is not null)
            await MetaKeyWriter.WriteMetaKey(
                kahuna, tx, MetaKeys.ChangeSetKey(database.Id, pendingChangeSet.ChangeSetId),
                Replication.SchemaChangeLogEntryCodec.Encode(pendingChangeSet.PendingEntry)).ConfigureAwait(false);

        foreach (string staleKey in staleKeys)
            await MetaKeyWriter.DeleteMetaKey(kahuna, tx, staleKey).ConfigureAwait(false);

        foreach (ExtensionDefinition extension in installed.Values)
        {
            byte[] extensionBytes = MetaJsonSerializer.Serialize(extension, MetaJsonContext.Default.ExtensionDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ExtensionKey(database.Id, extension.Name), extensionBytes).ConfigureAwait(false);
        }

        foreach (InlineFunctionDefinition function in functions.Values)
        {
            byte[] functionBytes = MetaJsonSerializer.Serialize(function, MetaJsonContext.Default.InlineFunctionDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.FunctionKey(database.Id, function.Name), functionBytes).ConfigureAwait(false);
        }

        foreach (InlineProcedureDefinition procedure in procedures.Values)
        {
            byte[] procedureBytes = MetaJsonSerializer.Serialize(procedure, MetaJsonContext.Default.InlineProcedureDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ProcedureKey(database.Id, procedure.Name), procedureBytes).ConfigureAwait(false);
        }

        // Reconciled here, in the transaction that also rewrites the table blobs, and after them: a replay
        // that recreated the live generation without recreating the retired one's record would leave that
        // key-space unreachable, because nothing in the schema names it any more. The retirement writes the
        // keyspace catalogs of both generations, and its write is the one that commits.
        IReadOnlyList<ContentsRetirementIntent> retirements =
            await ContentsRetirementStore.PersistContentsRetirementsAsync(database, tx).ConfigureAwait(false);

        // Drops whose checkpoint the proposer never wrote: their table keys are still on disk, and this
        // checkpoint, which moves the persisted version past them, deletes them and writes their orphan or
        // purge records in the same transaction.
        (IReadOnlyList<DroppedTableIntent> drops, bool stagedPurge) =
            await DroppedTableStore.PersistAsync(database, tx, handledEntry).ConfigureAwait(false);

        // A sequence key that memory no longer holds is a drop: one whose checkpoint was lost, or one that the
        // caller staged itself. Once the key goes, only a purge record can name the counter. A record on disk
        // or the record of a dropped table that this node holds may name it already: the commit of a change
        // set, the drop of the owner table, or an earlier checkpoint. Every other counter gets its record in
        // this transaction. A run that finds the sequence in the schema after all aligns the counter and
        // deletes nothing.
        foreach (DroppedTableIntent drop in drops)
        {
            if (drop.Purge?.SequenceIds is { } ownedSequenceIds)
                namedCounters.UnionWith(ownedSequenceIds);
        }

        bool stagedCounterPurge = false;

        foreach (string droppedSequenceId in droppedSequenceIds)
        {
            if (namedCounters.Contains(droppedSequenceId))
                continue;

            await WriteDroppedSequencePurgeAsync(kahuna, tx, database.Id, droppedSequenceId, schemaVersion).ConfigureAwait(false);
            stagedCounterPurge = true;
        }

        return (retirements, drops, stagedPurge || stagedCounterPurge);
    }

    /// <summary>
    /// Adds to <paramref name="counters"/> the ids of the sequences whose counters the stored purge record
    /// <paramref name="recordBytes"/> deletes: the sequence of a <see cref="DeferredPurgeKind.SequenceCounter"/>
    /// record, and the owned sequences that a <see cref="DeferredPurgeKind.TableData"/> record lists. A record
    /// with no list finds its sequences from their catalog keys, so it names none here. A record that does not
    /// parse names none, so the caller writes a record of its own: a second record costs one more run, and a
    /// counter that no record names stays on disk for good.
    /// </summary>
    private static void AddNamedCounters(HashSet<string> counters, byte[] recordBytes)
    {
        DeferredPurgeRecord record;
        try
        {
            record = MetaJsonSerializer.Deserialize(recordBytes, MetaJsonContext.Default.DeferredPurgeRecord);
        }
        catch (Exception)
        {
            return;
        }

        if (record.Kind == DeferredPurgeKind.SequenceCounter && record.SequenceId.Length > 0)
            counters.Add(record.SequenceId);
        else if (record.Kind == DeferredPurgeKind.TableData && record.SequenceIds is { } owned)
            counters.UnionWith(owned);
    }

    /// <summary>
    /// Writes into <paramref name="tx"/> the record that deletes the Kahuna counter of a sequence dropped
    /// outside a transaction (<see cref="DeferredPurgeRecord.ForDroppedSequence"/>). Kahuna keeps the counter
    /// under its own reserved prefix, which no purge of the database's key spaces reaches, and only the
    /// sequence key names it. So the record goes in the transaction that deletes that key.
    /// </summary>
    private static async Task WriteDroppedSequencePurgeAsync(IKahuna kahuna, KvTransaction tx, string databaseId, string sequenceId, long dueVersion)
    {
        DeferredPurgeRecord purge = DeferredPurgeRecord.ForDroppedSequence(sequenceId, dueVersion);

        await MetaKeyWriter.WriteMetaKey(
            kahuna, tx, MetaKeys.PurgeKey(databaseId, purge.PurgeId),
            MetaJsonSerializer.Serialize(purge, MetaJsonContext.Default.DeferredPurgeRecord)).ConfigureAwait(false);
    }
}

/// <summary>
/// One delta of a published change set, with the versions of the publish entry, and the ids of the
/// relation, view or sequence it drops. The publisher reads them from a copy of the schema advanced delta
/// by delta, before the publish applies, because the apply removes the objects and the checkpoint still
/// has to delete their meta keys by id. <see cref="DroppedTable"/> is the dropped relation as it was right
/// before its drop: the orphan record of a deferred drop is built from it, because the persisted table key
/// is absent for a relation the same change set created, and holds an older layout for one it altered.
/// </summary>
internal readonly record struct ChangeSetCheckpointDelta(
    SchemaChangeLogEntry Delta,
    string? TableId,
    string? ViewId,
    string? SequenceId,
    TableSchema? DroppedTable = null);
