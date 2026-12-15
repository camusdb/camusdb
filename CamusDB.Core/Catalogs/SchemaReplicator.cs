/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.Catalogs;

/// <summary>
/// Bridges Kahuna/Kommander's replication callbacks to the catalog. <see cref="Register"/>
/// subscribes a database to its schema-log partition; from then on every committed
/// <see cref="SchemaChangeLogEntry"/> arrives at <see cref="ApplyAsync"/> (live replication)
/// or <see cref="RestoreAsync"/> (log recovery on open).
///
/// Both entry points read the entry's byte frame before they deserialize anything. A partition
/// carries the traffic of every database that hashes to it, and the node that proposed a change is
/// delivered its own entry twice, so most deliveries have nothing to do; the frame names the owning
/// database and the version the delta produces, which is enough to drop those deliveries without
/// allocating. See <see cref="SchemaChangeLogEntryCodec"/> for the frame and for the digest that
/// separates a re-delivery from a different delta claiming the same version.
///
/// <see cref="ApplyAsync"/> enforces ordering/idempotency (skip already-applied versions,
/// throw on gaps) and mutates the in-memory schema on every node. It does <b>not</b> persist
/// the durable KV checkpoint: doing so from inside this commit-pipeline callback re-enters the
/// same Raft partition and deadlocks. The proposer persists the checkpoint after the
/// replication round-trip returns (<c>SchemaChangePublisher.ReplicateAndWaitLocalApplyAsync</c>);
/// the committed schema log is the source of truth and the checkpoint is a load-time
/// optimization. Acks (per node, per database) are recorded only after a delta is actually
/// applied — they drive the two-version invariant gate in <see cref="SchemaAckTracker"/>.
///
/// Restart-replay durability: <see cref="OnSchemaRestoreFinishedAsync"/> re-persists the
/// KV checkpoint after WAL replay so a node whose checkpoint was behind (e.g. after
/// checkpoint-persist exhaustion during a prior run) recovers without manual intervention. It never moves
/// the stored version back: a replay that ends below it installs the stored checkpoint instead. The callback reaches <see cref="OnSchemaRestoreFinishedAsync"/>
/// via <see cref="EmbeddedKahuna.RegisterSchemaApply"/>'s late-subscriber buffer: Raft WAL restore
/// fires <c>OnLogRestored</c>/<c>OnRestoreFinished</c> during <c>StartAsync</c> before any
/// <c>OpenDatabase</c> subscriber exists; <see cref="EmbeddedKahuna"/> buffers those entries and
/// replays them to the first <c>RegisterSchemaApply</c> caller for that partition, so
/// <see cref="OnSchemaRestoreFinishedAsync"/> always fires after the schema is at the WAL head.
/// See the architecture documentation
/// </summary>
public sealed class SchemaReplicator
{
    private readonly CatalogsManager catalogs;

    private readonly ILogger<ICamusDB> logger;

    /// <summary>Ends a pending change set whose committing transaction is gone; driven by the watcher below.</summary>
    private readonly Transactional.PendingChangeSetResolver changeSetResolver;

    public SchemaReplicator(CatalogsManager catalogs, ILogger<ICamusDB> logger)
    {
        this.catalogs = catalogs;
        this.logger = logger;
        changeSetResolver = new Transactional.PendingChangeSetResolver(new Transactional.ChangeSetCommitter(catalogs, logger), logger);
    }

    /// <summary>
    /// Starts the watcher of <paramref name="database"/>'s pending change set, unless none is pending or one
    /// already runs. Called when a pending entry applies or is replayed, and when a database opens with a
    /// pending record. The watcher runs on every node and resolves only while this node leads the schema
    /// log, so a leader change needs no event of its own; it ends when nothing is pending, and when the
    /// descriptor is disposed.
    /// </summary>
    internal void WatchPendingChangeSet(DatabaseDescriptor database)
    {
        if (database.SharedSchema.PendingChangeSet is null || database.Lifetime.IsCancellationRequested)
            return;

        if (!database.TryStartPendingChangeSetWatcher())
            return;

        _ = WatchPendingChangeSetAsync(database);
    }

    private async Task WatchPendingChangeSetAsync(DatabaseDescriptor database)
    {
        CancellationToken lifetime = database.Lifetime;

        try
        {
            while (!lifetime.IsCancellationRequested && database.SharedSchema.PendingChangeSet is not null)
            {
                await Task.Delay(Transactional.PendingChangeSetResolver.PollInterval(database), lifetime).ConfigureAwait(false);

                try
                {
                    if (!await database.Kahuna.AmISchemaLeaderAsync(database.Id, lifetime).ConfigureAwait(false))
                        continue;

                    await changeSetResolver.ResolveAsync(database).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not ObjectDisposedException)
                {
                    logger.LogWarning(ex, "Resolving the pending change set of database {Database} failed; retrying", database.Name);
                }
            }
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            database.EndPendingChangeSetWatcher();

            // A change set announced while this loop was ending found the watcher still claimed.
            WatchPendingChangeSet(database);
        }
    }

    public void Register(DatabaseDescriptor database, SchemaChangeCoordinator? coordinator = null)
    {
        ArgumentNullException.ThrowIfNull(database);

        database.PublishSchemaApplied(database.Schema.SchemaVersion);

        IDisposable applySubscription = database.Kahuna.RegisterSchemaApply(
            (partitionId, bytes) => ApplyAsync(database, partitionId, bytes),
            // Restore entries on another partition cannot belong to this database — skip them
            // without paying the entry deserialization (RestoreAsync re-checks entry.Database
            // for other databases sharing this partition).
            (partitionId, bytes) => partitionId == database.SchemaLogPartition
                ? RestoreAsync(database, bytes)
                : Task.FromResult(true),
            db: database.Id,
            onRestoreFinished: () => OnSchemaRestoreFinishedAsync(database)
        );

        IDisposable? leaderSubscription = coordinator is not null
            ? database.Kahuna.RegisterSchemaLeaderCallback(
                database.Id,
                async () =>
                {
                    // The previous leader can have written the purge record of a dropped index and
                    // stopped before the purge ended. Only the node that wrote it knew; the next purge
                    // run of this node looks for it.
                    database.MarkDeferredPurgesDue();

                    // The previous leader can have stopped between the commit of an entry and its checkpoint,
                    // and no other node writes that checkpoint. A node that missed the entry repairs only from
                    // the checkpoint, and until it does no later schema change can be proposed. When this node
                    // has not applied the inherited entries yet, the coordinator job sweep does it later.
                    try
                    {
                        await catalogs.CatchUpSchemaCheckpointAsync(database, CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception catchUpEx)
                    {
                        Log.LogSchemaCheckpointCatchUpFailed(logger, catchUpEx, database.Name);
                    }

                    try
                    {
                        await coordinator.ResumeJobsAsync(database, CoordinatorResumeTrigger.LeaderElected).ConfigureAwait(false);
                    }
                    finally
                    {
                        // If persist exhaustion occurred during resume, fire the deferred
                        // step-down so a healthy peer can take over via the next leader election.
                        try
                        {
                            await database.FireDeferredSchemaStepDownAsync().ConfigureAwait(false);
                        }
                        catch (Exception stepDownEx)
                        {
                            logger.LogError(
                                stepDownEx,
                                "Schema partition step-down after persist exhaustion during resume failed for database {DbName}",
                                database.Name
                            );
                        }
                    }
                })
            : null;

        IDisposable composite = leaderSubscription is not null
            ? new CompositeDisposable(applySubscription, leaderSubscription)
            : applySubscription;

        database.SetSchemaReplicationSubscription(composite);

        // A database that opened with a pending change set (restored from its checkpoint record).
        WatchPendingChangeSet(database);
    }

    public async Task<bool> ApplyAsync(DatabaseDescriptor database, int partitionId, byte[] bytes)
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentNullException.ThrowIfNull(bytes);

        // The apply changes the shared schema. When the schema log delivers an entry inline in the flow
        // of a transaction's statement, that flow's private schema must not be the one it changes.
        Transactional.TransactionSchemaScope.Suppress();

        // All of this database's schema traffic rides its single schema-log partition, so an
        // entry on any other partition cannot belong to it — skip before paying the entry
        // deserialization. The entry.Database check below still filters other databases that
        // hash to the same partition.
        if (partitionId != database.SchemaLogPartition)
            return true;

        // The entry's byte frame names its database and the version it produces, so both reasons to
        // drop an entry are decided here, before anything is deserialized. Every open database
        // subscribes to its own partition and several databases can share one, so most deliveries
        // are for somebody else; and a proposer is delivered its own entry twice, once through
        // replication and once through the local apply that lets it observe its change. Decoding
        // for either of those is pure waste.
        if (SchemaChangeLogEntryCodec.TryReadHeader(bytes, out SchemaEntryHeader header))
        {
            if (!header.DatabaseId.SequenceEqual(database.IdUtf8))
                return true;

            // Publish the committed head before the skip, exactly as the decoded path does below:
            // the fence gap must stay visible to concurrent DML whether or not this entry has
            // anything left to apply.
            database.ObserveSchemaEntryHead(header.ToVersion);

            // Only the entry this node last applied may be dropped here, and it is recognized by
            // its digest rather than by its version. A different delta can claim the same target
            // version — two nodes proposing against one base — and that case must reach the apply
            // path below and fail as out-of-order rather than be acked as already done.
            //
            // Safe outside the schema lock because the branch applies nothing: it re-acks a version
            // this node has already reached, and the ack is idempotent. A concurrent apply that
            // advances the version in between only means the ack names a version that is likewise
            // applied. The in-lock checks below remain the correctness gate.
            if (header.ToVersion <= database.Schema.SchemaVersion &&
                database.WasSchemaEntryApplied(header.ToVersion, SchemaChangeLogEntryCodec.Fingerprint(bytes)))
            {
                database.PublishSchemaApplied(header.ToVersion);
                return true;
            }
        }

        SchemaChangeLogEntry entry = DecodeEntry(database, bytes);

        if (!string.Equals(entry.Database, database.Id, StringComparison.Ordinal))
            return true;

        Diagnostics.SchemaDiag.Log(
            $"APPLY node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} part={partitionId} " +
            $"entry={entry.FromVersion}->{entry.ToVersion} op={entry.Op} localVer={database.Schema.SchemaVersion}");

        // Fence: record the committed head before acquiring the lock so the fence gap
        // (HeadSchemaVersion − SchemaVersion) is visible to concurrent DML during apply.
        database.ObserveSchemaEntryHead(entry.ToVersion);

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (entry.FromVersion != database.Schema.SchemaVersion)
            {
                if (entry.ToVersion <= database.Schema.SchemaVersion && WasSchemaDeltaApplied(database.Schema, entry))
                {
                    Diagnostics.SchemaDiag.Log(
                        $"APPLY-DUP node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} " +
                        $"entry={entry.FromVersion}->{entry.ToVersion} localVer={database.Schema.SchemaVersion} (already applied; re-ack)");
                    database.PublishSchemaApplied(entry.ToVersion);
                    return true;
                }

                Diagnostics.SchemaDiag.Log(
                    $"APPLY-OOO node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} " +
                    $"entry={entry.FromVersion}->{entry.ToVersion} localVer={database.Schema.SchemaVersion} (OUT OF ORDER; throwing)");
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Schema change for database '{database.Name}' is out of order: expected from-version {database.Schema.SchemaVersion}, got {entry.FromVersion}"
                );
            }

            if (entry.ToVersion <= database.Schema.SchemaVersion)
            {
                database.PublishSchemaApplied(entry.ToVersion);
                return true;
            }

            // Apply the committed delta to the in-memory schema on every node (leader and
            // follower alike). Durable checkpoint persistence is intentionally NOT performed
            // here: this callback runs inside the schema partition's commit pipeline, and
            // issuing the checkpoint's KV writes (which themselves replicate on the same
            // partition) from this context deadlocks the partition (ProposalTimeout). The
            // proposer persists the checkpoint after the replication round-trip returns —
            // see SchemaChangePublisher.ReplicateAndWaitLocalApplyAsync. The committed schema log
            // remains the source of truth; the KV checkpoint is a load-time optimization.
            // A publish runs every delta of its change set through the same steps a single entry takes
            // here, inside this one entry, under this one hold of the lock.
            // Read before the apply, which clears the change set that a publish or an abort ends.
            PendingSchemaChangeSet? endedChangeSet = entry.Op is SchemaOp.PublishChangeSet or SchemaOp.AbortChangeSet
                ? ChangeSetDeltaApplier.FindDecided(database.Schema, entry)
                : null;

            Editions.SchemaEditions? editionsBefore = database.Schema.Editions;

            PendingWriteFence? writeFence = entry.Op == SchemaOp.PublishChangeSet
                ? ApplyPublishedChangeSet(database, entry)
                : ApplyLiveDelta(database, entry);

            Log.LogSchemaChangeApplied(logger, entry.Op, database.Name, entry.FromVersion, entry.ToVersion);
            LogEditionChanges(database, editionsBefore, database.Schema.Editions);

            Diagnostics.SchemaDiag.Log(
                $"APPLIED node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} " +
                $"entry={entry.FromVersion}->{entry.ToVersion} newLocalVer={database.Schema.SchemaVersion}");

            // Remember what was applied so the proposer's second delivery of these same bytes is
            // recognized from the frame and never deserialized again.
            database.RecordAppliedSchemaEntry(entry.ToVersion, SchemaChangeLogEntryCodec.Fingerprint(bytes));

            if (entry.Op == SchemaOp.PendingChangeSet)
                WatchPendingChangeSet(database);

            // After the apply: a read statement that took its reading before this either met the change
            // in the schema or sees the counter move.
            if ((endedChangeSet ?? AnnouncedBy(database.Schema, entry)) is { } changeSet)
                database.NoteChangeSetActivity(changeSet.AffectedRelationNames);

            // The change set may have made data unreachable; the next purge run on this node looks for
            // its records, in case the committing node does not finish them.
            if (entry.Op == SchemaOp.PublishChangeSet)
                database.MarkDeferredPurgesDue();

            // The fence is not awaited here: this callback runs inside the schema partition's commit
            // pipeline, and a commit in flight can need that same partition. The descriptor reports
            // the version as applied now, with the fence as one that waits, and reports again when
            // the fence ended.
            database.PublishSchemaApplied(entry.ToVersion, writeFence);

            return true;
        }
        finally
        {
            database.Schema.ReleaseLock();
        }
    }

    /// <summary>
    /// The live apply of one delta, under the schema lock: record a contents retirement, apply, evict the
    /// descriptors the delta changed, and fence the writers that planned without a new write obligation.
    /// Returns the fence of those writers, or null.
    /// </summary>
    /// <summary>
    /// Logs each edition that the delta created or moved to a new state, each new deadline, and the closing of the
    /// previous edition by a deadline. Runs on every node for each committed delta, and not for a replay at load. The
    /// edition set is immutable, so an unchanged set is the same instance and costs nothing.
    /// </summary>
    private void LogEditionChanges(DatabaseDescriptor database, Editions.SchemaEditions? before, Editions.SchemaEditions? after)
    {
        if (after is null || ReferenceEquals(before, after))
            return;

        foreach (Editions.EditionRecord record in after.Records)
        {
            Editions.EditionRecord? old = before?.Find(record.Number);

            if (old is null || old.State != record.State)
            {
                string state = record.State.ToString();
                Log.LogEditionStateChanged(logger, database.Name, record.Name, state);
            }

            if (old is not null && old.Deadline != record.Deadline)
            {
                string deadline = record.Deadline.IsNull() ? "none" : IsoFromUnixMs(record.Deadline.L);
                Log.LogEditionDeadlineChanged(logger, database.Name, record.Name, deadline);
            }

            if (record.RefusesPrevious && old is not { RefusesPrevious: true })
            {
                string closed = $"closed to requests by the deadline of edition {record.Name}";
                Log.LogEditionStateChanged(logger, database.Name, (after.Previous ?? after.Current).Name, closed);
            }
        }
    }

    private static string IsoFromUnixMs(long unixMs) =>
        DateTimeOffset.FromUnixTimeMilliseconds(unixMs).UtcDateTime.ToString("yyyy-MM-ddTHH:mm:ss.fffZ", System.Globalization.CultureInfo.InvariantCulture);

    private static PendingWriteFence? ApplyLiveDelta(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        // Before the mutation, never after: the retired generation's column layout, index list and
        // schema version only exist in the pre-swap schema. Persisting is forbidden from here (this runs
        // inside the schema partition's commit pipeline), so the intent is recorded in memory and
        // written by the checkpoint that follows.
        CatalogsManager.CaptureContentsRetirementIntent(database, entry);

        // The same for a drop: read before the apply removes the table, recorded only if it did.
        IReadOnlyList<DroppedTableIntent>? droppedTables = DroppedTableStore.CaptureCandidates(database, entry);

        // Resolved before the apply: the answer depends on the state the delta replaces.
        WriteShapeTargets writeShapeTargets = WriteShapeDeltaRules.Resolve(database.Schema, entry);

        TableSchema? appliedTableSchema = SchemaDeltaApplier.ApplyOrRefuse(database.Schema, database, entry);
        DroppedTableStore.RecordIfDropped(database, droppedTables);
        InvalidateAppliedTableDescriptor(database, entry, appliedTableSchema);

        if (entry.Op == SchemaOp.PendingChangeSet)
            return FenceChangeSetTables(database, entry);

        // After the mutation, the published foreign-key graph and the descriptor eviction, never
        // before: a write statement that reads the new write-shape epoch must be certain to plan
        // with the new index or constraint. The returned fence is the commits in flight that
        // passed their gate before the stamp; the node reports it as waiting until they ended.
        return FenceEarlierWriters(database, writeShapeTargets, appliedTableSchema);
    }

    /// <summary>
    /// For a pending entry that recorded its change set: stamps the write shape of every live table the
    /// change set touches and returns the fence of the commits in flight that wrote one of them, or null.
    /// The node reports the fence as waiting until those commits ended, and the committing transaction
    /// commits in KV only after every live node reported the entry applied with its fence ended, so no
    /// commit planned against the old shape of those tables lands after the transaction's rows. The
    /// abort of the change set needs the entry applied only, so a commit with no outcome cannot keep the
    /// change set pending. A writer that has not reached its commit yet is refused there by the
    /// stamp. New statements on the tables wait in <c>TableOpener</c> until the change set ends.
    /// </summary>
    private static PendingWriteFence? FenceChangeSetTables(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        SchemaChangeSetPayload payload = entry.GetPayload<SchemaChangeSetPayload>();

        if (database.Schema.PendingChangeSet is not { } pending
            || !string.Equals(pending.ChangeSetId, payload.ChangeSetId, StringComparison.Ordinal)
            || pending.AffectedTableIds.Count == 0)
            return null;

        List<TableSchema> tables = [];
        foreach (TableSchema table in database.Schema.Tables.Values)
        {
            if (pending.Affects(table.Id))
                tables.Add(table);
        }

        return tables.Count == 0 ? null : database.FenceWritersPlannedBefore(tables);
    }

    /// <summary>
    /// The pending change set that the applied <paramref name="entry"/> announced, or null when the entry
    /// is no announcement or its change set was not recorded.
    /// </summary>
    private static PendingSchemaChangeSet? AnnouncedBy(Schema schema, SchemaChangeLogEntry entry) =>
        entry.Op == SchemaOp.PendingChangeSet
        && schema.PendingChangeSet is { } pending
        && string.Equals(pending.ChangeSetId, entry.GetPayload<SchemaChangeSetPayload>().ChangeSetId, StringComparison.Ordinal)
            ? pending
            : null;

    /// <summary>
    /// The live apply of a <see cref="SchemaOp.PublishChangeSet"/> entry. The change set applies to a copy
    /// and the copy is installed in one step (<see cref="ChangeSetDeltaApplier.ApplyPublish"/>). The tables
    /// it changes get new objects, so their cached descriptors are evicted under the old and the new names,
    /// their cached results are dropped on this node, and the writers that pinned the old objects are
    /// fenced. Returns the fence of the commits in flight that wrote one of those tables, or null. A publish
    /// for a change set that is no longer pending only consumes its version.
    /// </summary>
    private static PendingWriteFence? ApplyPublishedChangeSet(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        Schema live = database.Schema;

        if (ChangeSetDeltaApplier.FindDecided(live, entry) is not { } pending)
        {
            live.SchemaVersion = entry.ToVersion;
            return null;
        }

        List<TableSchema> replaced = [];
        foreach (TableSchema table in live.Tables.Values)
        {
            if (pending.Affects(table.Id))
                replaced.Add(table);
        }

        HashSet<string> namesBefore = new(live.Tables.Keys, StringComparer.OrdinalIgnoreCase);
        long callableStampBefore = live.CallableStamp;

        // The tables the change set drops, read before the publish removes them, as for a single drop. The
        // publish checkpoint of the proposer can fail every attempt, and the next checkpoint of this node then
        // deletes their table keys.
        IReadOnlyList<DroppedTableIntent>? droppedTables = DroppedTableStore.CaptureCandidates(database, entry);

        // Before the published schema is installed: a statement that waits for this change set wakes when
        // the pending change set is cleared, and must then take a snapshot that shows the transaction's rows.
        SchemaChangeSetDecisionPayload decision = entry.GetPayload<SchemaChangeSetDecisionPayload>();
        database.RaiseSchemaSnapshotFloor(new Kommander.Time.HLCTimestamp(decision.CommitNode, decision.CommitPhysical, decision.CommitCounter));

        SchemaDeltaApplier.ApplyOrRefuse(live, database, entry);
        DroppedTableStore.RecordIfDropped(database, droppedTables);

        // A changed extension or function changes what a call means in any statement, as for a single
        // entry (InvalidateAppliedTableDescriptor).
        if (live.CallableStamp != callableStampBefore)
            database.Cache?.InvalidateDatabase(database.Id);

        foreach (TableSchema old in replaced)
        {
            if (old.Name is { } oldName)
                database.TableDescriptors.TryRemove(oldName, out _);

            if (old.Id is { Length: > 0 } oldId)
                database.Cache?.InvalidateByTableId(database.Id, oldId);
        }

        // New names: a renamed table, and a table the change set created under a name a stale descriptor
        // may still be cached under.
        foreach ((string name, TableSchema table) in live.Tables)
        {
            if (pending.Affects(table.Id) || !namesBefore.Contains(name))
                database.TableDescriptors.TryRemove(name, out _);
        }

        return replaced.Count == 0 ? null : database.FenceWritersPlannedBefore(replaced);
    }

    /// <summary>
    /// Stamps the tables that <paramref name="targets"/> names with a new write-shape epoch and
    /// returns the fence of the commits in flight that were planned before it, or null when the delta
    /// adds no write obligation or no such commit exists. Runs under the schema lock, after the delta
    /// is fully visible on this node. See <see cref="WriteShapeClock"/>.
    /// </summary>
    private static PendingWriteFence? FenceEarlierWriters(DatabaseDescriptor database, WriteShapeTargets targets, TableSchema? appliedTableSchema)
    {
        if (targets.UseAppliedTable)
            return appliedTableSchema is null ? null : database.FenceWritersPlannedBefore([appliedTableSchema]);

        return targets.Tables is null ? null : database.FenceWritersPlannedBefore(targets.Tables);
    }

    private static void InvalidateAppliedTableDescriptor(
        DatabaseDescriptor database,
        SchemaChangeLogEntry entry,
        TableSchema? tableSchema
    )
    {
        if (entry.Op == SchemaOp.DropTable && tableSchema?.Name is not null)
        {
            database.TableDescriptors.TryRemove(tableSchema.Name, out _);
            return;
        }

        // A materialized view created WITH DATA adopted its staging relation: the name the rows were
        // loaded under no longer answers, and its descriptor would otherwise be handed to a later
        // relation of that name.
        if (entry.Op is SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView)
        {
            SchemaCreateTablePayload created = DecodePayload<SchemaCreateTablePayload>(entry);
            if (created.AdoptStagingTableId is { Length: > 0 } adopted && created.TableId is { Length: > 0 } viewId)
                database.TableDescriptors.TryRemove(MaterializedViewNaming.StagingRelationName(viewId, adopted), out _);
        }

        // For index changes the table stays alive but its cached descriptor no longer
        // reflects the updated index list — evict it so the next open rebuilds from
        // the updated table.Schema.Indexes.
        if ((entry.Op == SchemaOp.AddIndex || entry.Op == SchemaOp.DropIndex) && tableSchema?.Name is not null)
            database.TableDescriptors.TryRemove(tableSchema.Name, out _);

        // For SetElementState targeting an index, evict the descriptor so that
        // TableDescriptor.Indexes is rebuilt with the updated index state on next access.
        // Column SetElementState does not need this because DML reads column state directly
        // from table.Schema.Columns (updated in place by ApplyElementState).
        // Trigger ops need no eviction: DML reads the trigger list from the descriptor's TableSchema,
        // which the apply mutated in place, and the per-node binding lives on the trigger record
        // itself, so the replaced list takes any stale binding with it.

        // A change to the installed extensions changes what function calls mean. The result cache
        // keys on the extension stamp too, so this only frees the entries no lookup can reach any
        // more; it runs here, in the replicated apply, so every node frees its own.
        if (ExtensionDeltaApplier.IsExtensionOp(entry.Op))
            database.Cache?.InvalidateDatabase(database.Id);

        // The same for the inline functions: a new, replaced or dropped function changes what a call
        // means, and the result cache keys on the stamp that moved with it. An owner change and a change
        // of PUBLIC's EXECUTE do not change a result, but they move the stamp as well, so its entries
        // are unreachable too.
        if (InlineFunctionDeltaApplier.IsFunctionOp(entry.Op))
            database.Cache?.InvalidateDatabase(database.Id);

        // A new constraint can take ownership of an index, which changes that index's entry.
        if (entry.Op == SchemaOp.AddForeignKey)
            database.TableDescriptors.TryRemove(DecodePayload<SchemaAddForeignKeyPayload>(entry).TableName, out _);

        if (entry.Op == SchemaOp.SetElementState)
        {
            SchemaElementStatePayload payload = DecodePayload<SchemaElementStatePayload>(entry);
            // A foreign key that goes Absent releases the index it owned, which changes that
            // index's entry — evicted for the same reason as an index state change.
            if (payload.ElementKind is SchemaElementKind.Index or SchemaElementKind.ForeignKey)
                database.TableDescriptors.TryRemove(payload.TableName, out _);
        }

        // An index comment lives on a *copy* of the index entry inside TableDescriptor.Indexes, so a
        // cached descriptor would keep rendering the old comment in SHOW CREATE TABLE. Table and
        // column comments need no eviction: the descriptor shares the very TableSchema/Columns
        // instances that were mutated in place.
        if (entry.Op == SchemaOp.SetComment)
        {
            SchemaSetCommentPayload payload = DecodePayload<SchemaSetCommentPayload>(entry);
            if (payload.Target == CommentTarget.Index)
                database.TableDescriptors.TryRemove(payload.TableName, out _);
        }

        // Renames: evict so the next open rebuilds the descriptor with the new name(s).
        // For table rename, evict both old and new in case a stale entry exists under either.
        // For column/index rename the table name is unchanged; evict by table name.
        if (entry.Op == SchemaOp.RenameTable || entry.Op == SchemaOp.RenameColumn || entry.Op == SchemaOp.RenameIndex)
        {
            SchemaRenamePayload payload = DecodePayload<SchemaRenamePayload>(entry);
            database.TableDescriptors.TryRemove(payload.TableName, out _);
            if (entry.Op == SchemaOp.RenameTable)
                database.TableDescriptors.TryRemove(payload.NewName, out _);
        }

        // A truncate leaves the relation's name, id and schema version untouched and changes only the
        // key-space its rows live in — so nothing a descriptor, a cached result or a costed plan keys
        // on would otherwise look different. Eviction happens here, in the replicated callback, so it
        // runs on every node: the proposer reaches this same callback, and a node that did not issue
        // the statement would otherwise keep answering from rows the swap retired.
        if (entry.Op == SchemaOp.TruncateTable && tableSchema?.Name is not null)
        {
            database.TableDescriptors.TryRemove(tableSchema.Name, out _);

            if (tableSchema.Id is { Length: > 0 } truncatedRelationId)
            {
                database.Cache?.InvalidateByTableId(database.Id, truncatedRelationId);
                database.EvictTableStatistics?.Invoke(truncatedRelationId);
            }
        }

        // A materialized-view refresh swap moves a different relation — a different table id, and so a
        // different keyspace and different column ids — under the same name. Both names must be
        // evicted: the view's own, whose cached descriptor still reads the replaced relation, and the
        // name the rebuilt relation was staged under, whose descriptor would otherwise be handed to
        // the *next* refresh's staging relation and silently write rows into the previous one.
        if (entry.Op == SchemaOp.SetMaterializedViewState && tableSchema?.Name is not null)
        {
            SchemaSetMatViewStatePayload payload = DecodePayload<SchemaSetMatViewStatePayload>(entry);
            if (!string.IsNullOrEmpty(payload.SwapToTableId))
            {
                database.TableDescriptors.TryRemove(tableSchema.Name, out _);
                database.TableDescriptors.TryRemove(
                    MaterializedViewNaming.StagingRelationName(payload.TableId, payload.SwapToTableId), out _);

                // Cached results and statistics are invalidated HERE — in the replicated apply, which
                // runs on every node — and deliberately not at the statement that proposed the swap.
                // A refresh keeps the relation's id and its schema version, so nothing a cached result
                // or a costed plan keys on changes; a node that did not issue the statement would go on
                // answering from rows the swap retired, and costing plans against a distribution that
                // no longer describes anything. The proposer reaches this same callback, so it needs no
                // separate invalidation of its own.
                //
                // Cached plans need no explicit eviction: they are validated against the descriptor's
                // IndexSetGeneration, which comes from a process-global counter, so the descriptor
                // eviction above guarantees the rebuild cannot alias the value a stale plan captured.
                if (tableSchema.Id is { Length: > 0 } relationId)
                {
                    database.Cache?.InvalidateByTableId(database.Id, relationId);
                    database.EvictTableStatistics?.Invoke(relationId);
                }
            }
        }
    }

    /// <summary>
    /// Fired after WAL restore entries have been replayed into this subscriber's schema
    /// (delivered either in real-time during startup if the subscription was registered before
    /// <c>OnRestoreFinished</c> fired, or via the late-subscriber buffer in
    /// <see cref="EmbeddedKahuna.RegisterSchemaApply"/> otherwise). Re-persists the full
    /// in-memory schema to bring the KV checkpoint up to the version the replay reached, then clears
    /// <see cref="DatabaseDescriptor.SchemaSubsystemDegraded"/> so nodes that degraded due to
    /// checkpoint-persist exhaustion recover on the next open without manual intervention.
    ///
    /// <para>The replay reaches only what this node's own log holds. When the stored checkpoint is ahead of it,
    /// because entries were committed while the node was down, the write is skipped
    /// (<see cref="CatalogsManager.PersistFullSchemaCheckpointAsync"/>) and the node installs the stored
    /// checkpoint instead.</para>
    /// </summary>
    private async Task OnSchemaRestoreFinishedAsync(DatabaseDescriptor database)
    {
        long restoredVersion = database.Schema.SchemaVersion;

        // Nothing was replayed → nothing to checkpoint. This re-persist exists to bring the
        // durable KV checkpoint up to the head a WAL *replay* reached. On a fresh node / empty WAL,
        // OnRestoreFinished still fires but the schema is untouched at version 0 (replaying schema
        // deltas only ever advances the version from 0, so version 0 ⟺ no replay). Running the
        // checkpoint's 2PC in that case is pure cost AND races the node's very first live DDL on the
        // schema partition — the source of the CreateTable/INSERT 2PC conflicts and the deadlock
        // below. A node that genuinely created tables persists its checkpoint via the proposer path
        // (SchemaChangePublisher.ReplicateAndWaitLocalApplyAsync), never here. So skip when there is no
        // replayed schema; still clear the degraded flag (a no-op when it was never set).
        if (restoredVersion == 0)
        {
            database.ClearSchemaSubsystemDegraded();
            Diagnostics.SchemaDiag.Log($"RESTORE-FIN-SKIP node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} (nothing replayed; schema at version 0)");
            return;
        }

        // CRITICAL: do NOT hold Schema.Semaphore across PersistFullSchemaCheckpointAsync.
        //
        // That call opens a full 2PC KV transaction writing the {db}/meta/* checkpoint keys, which
        // route to the schema partition. The schema partition applies its committed log entries
        // SERIALLY and inline (see EmbeddedKahuna.RegisterSchemaApply), and a live schema delta's
        // ApplyAsync yields on this very semaphore — so holding it here lets the checkpoint 2PC's
        // entries queue behind a delta's ApplyAsync that is itself blocked on the semaphore we hold:
        // the partition's apply pipeline deadlocks, the 2PC never commits, the semaphore is never
        // released, and the leader's schema-ack gate times out (confirmed via SCHEMA-DIAG: a node
        // logs RESTORE-FIN-LOCKED then never PERSISTED/DONE while its APPLY for the next version
        // never reaches APPLIED). ReplicateAndWaitLocalApplyAsync documents the same hazard and
        // deliberately persists the checkpoint OUTSIDE the schema commit pipeline.
        //
        // The checkpoint is a best-effort durability optimization (the committed schema log is the
        // source of truth and is replayed on restart), so persisting a slightly racy snapshot
        // without the apply lock is safe; PersistFullSchemaCheckpointAsync snapshots the table set
        // so a concurrent apply cannot corrupt the iteration.
        Diagnostics.SchemaDiag.Log($"RESTORE-FIN-ENTER node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} localVer={restoredVersion}");
        try
        {
            if (await catalogs.PersistFullSchemaCheckpointAsync(database).ConfigureAwait(false))
            {
                Diagnostics.SchemaDiag.Log($"RESTORE-FIN-PERSISTED node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name}");

                database.ClearSchemaSubsystemDegraded();

                Log.LogSchemaCheckpointRepersisted(logger, database.Schema.SchemaVersion, database.Name);
            }
            else
            {
                // The stored checkpoint holds changes that were committed while this node was down and that its
                // own log lacks. They are not delivered again, so the node installs the checkpoint now instead
                // of waiting for a miss or a freshness tick.
                Log.LogSchemaReplayBehindCheckpoint(logger, database.Name, database.Schema.SchemaVersion);

                await Meta.SchemaFreshnessReconciler.TryReconcileAsync(database, 0, logger, waitForTurn: true).ConfigureAwait(false);
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Failed to re-persist schema checkpoint after restore for database {DbName}; node will retry on next restart",
                database.Name
            );
        }
        finally
        {
            Diagnostics.SchemaDiag.Log($"RESTORE-FIN-DONE node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name}");
        }
    }

    public async Task<bool> RestoreAsync(DatabaseDescriptor database, byte[] bytes)
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentNullException.ThrowIfNull(bytes);

        Transactional.TransactionSchemaScope.Suppress();

        // Same frame read as the live apply path: replay delivers every committed entry on this
        // partition, including the ones belonging to other databases that share it and the ones
        // this node's checkpoint already contains.
        if (SchemaChangeLogEntryCodec.TryReadHeader(bytes, out SchemaEntryHeader header))
        {
            if (!header.DatabaseId.SequenceEqual(database.IdUtf8))
                return true;

            database.ObserveSchemaEntryHead(header.ToVersion);

            // Restore needs no digest check, unlike the live apply path. Replay delivers the
            // committed tail in order, and the decoded path below already treats every entry at or
            // below the current version as done without inspecting what it carries; the version
            // alone is the whole condition it evaluates.
            if (header.ToVersion <= database.Schema.SchemaVersion)
            {
                database.PublishSchemaApplied(header.ToVersion);
                return true;
            }
        }

        SchemaChangeLogEntry entry = DecodeEntry(database, bytes);

        if (!string.Equals(entry.Database, database.Id, StringComparison.Ordinal))
            return true;

        Diagnostics.SchemaDiag.Log($"RESTORE node={database.Kahuna.Raft.GetLocalEndpoint()} db={database.Name} entry={entry.FromVersion}->{entry.ToVersion} localVer={database.Schema.SchemaVersion}");
        database.ObserveSchemaEntryHead(entry.ToVersion);
        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (entry.ToVersion <= database.Schema.SchemaVersion)
            {
                database.PublishSchemaApplied(entry.ToVersion);
                return true;
            }

            if (entry.FromVersion != database.Schema.SchemaVersion)
            {
                // OnLogRestored delivers the full committed tail deterministically and in order.
                // A FromVersion mismatch here is a genuine gap — data corruption or a bug — not
                // a normal condition. Throw so the caller (Kommander) fires a replication-error
                // event and the node is left in a visibly inconsistent state rather than silently
                // behind. This path does NOT silently skip: the committed log is the source of truth
                // and a missing delta must surface loudly.
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Schema restore for database '{database.Name}' has a gap: expected from-version {database.Schema.SchemaVersion}, got {entry.FromVersion} (target {entry.ToVersion}). OnLogRestored must deliver entries in order; this is a bug."
                );
            }

            // Replay records one intent per unapplied swap. Several truncates can sit between the
            // last checkpoint and the committed head; only the final storage id ends up live, so each
            // intermediate generation needs its own record or its rows become unreachable.
            CatalogsManager.CaptureContentsRetirementIntent(database, entry);

            // A replayed drop whose checkpoint the proposer never wrote still has its table key on disk;
            // the full checkpoint after the restore deletes it and writes the drop's record. A replayed
            // publish records one intent for each table its change set drops.
            IReadOnlyList<DroppedTableIntent>? droppedTables = DroppedTableStore.CaptureCandidates(database, entry);

            SchemaDeltaApplier.ApplyOrRefuse(database.Schema, database, entry);
            DroppedTableStore.RecordIfDropped(database, droppedTables);

            // A publish installs new objects for the tables it changes; descriptors built from the old
            // ones must not be served again.
            if (entry.Op == SchemaOp.PublishChangeSet)
            {
                database.TableDescriptors.Clear();
                database.MarkDeferredPurgesDue();
            }

            if (entry.Op == SchemaOp.PendingChangeSet)
                WatchPendingChangeSet(database);

            Log.LogSchemaChangeRestored(logger, entry.Op, database.Name, entry.FromVersion, entry.ToVersion);

            database.RecordAppliedSchemaEntry(entry.ToVersion, SchemaChangeLogEntryCodec.Fingerprint(bytes));

            database.PublishSchemaApplied(entry.ToVersion);

            return true;
        }
        finally
        {
            database.Schema.ReleaseLock();
        }
    }

    /// <summary>
    /// Deserializes an entry and records that this database paid for it. The count is what a test
    /// reads to prove the frame-header skips above are doing their job; production never looks at it.
    /// </summary>
    private static SchemaChangeLogEntry DecodeEntry(DatabaseDescriptor database, byte[] bytes)
    {
        database.CountSchemaEntryDecode();
        return SchemaChangeLogEntryCodec.Decode(bytes);
    }

    private static bool WasSchemaDeltaApplied(Schema schema, SchemaChangeLogEntry entry)
    {
        // A refused entry was applied as a no-op, so the structure it would have produced is absent
        // by design. Without this, a re-delivered refused entry would look unapplied and be reported
        // as out of order.
        if (schema.FindRefusal(entry) is not null)
            return true;

        return entry.Op switch
        {
            SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView
                => schema.Tables.ContainsKey(DecodePayload<SchemaCreateTablePayload>(entry).TableName),
            SchemaOp.DropTable => SchemaDeltaApplier.WasDropped(schema, DecodePayload<SchemaDropTablePayload>(entry)),
            SchemaOp.AddColumn => HasColumn(schema, DecodePayload<SchemaAlterColumnPayload>(entry)),
            SchemaOp.DropColumn => !HasColumn(schema, DecodePayload<SchemaAlterColumnPayload>(entry)),
            SchemaOp.SetElementState => HasElementState(schema, DecodePayload<SchemaElementStatePayload>(entry)),
            SchemaOp.AddIndex => HasIndex(schema, DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.DropIndex => !HasIndex(schema, DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.RenameTable or SchemaOp.RenameColumn or SchemaOp.RenameIndex => SchemaDeltaApplier.WasRenamed(schema, DecodePayload<SchemaRenamePayload>(entry)),
            // A truncate leaves TableSchema.Version alone, so the version fallback below would call a
            // re-delivered entry "already applied" only by accident. Compare the storage id instead.
            SchemaOp.TruncateTable => WasTruncateApplied(schema, DecodePayload<SchemaTruncateTablePayload>(entry)),
            SchemaOp.AddForeignKey => SchemaDeltaApplier.HasForeignKey(schema, DecodePayload<SchemaAddForeignKeyPayload>(entry)),
            SchemaOp.CreateTrigger => TriggerDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaCreateTriggerPayload>(entry)),
            SchemaOp.DropTrigger => TriggerDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropTriggerPayload>(entry)),
            SchemaOp.CreateExtension => ExtensionDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaExtensionPayload>(entry)),
            SchemaOp.UpdateExtension => ExtensionDeltaApplier.WasUpdateApplied(schema, DecodePayload<SchemaExtensionPayload>(entry)),
            SchemaOp.DropExtension => ExtensionDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropExtensionPayload>(entry)),
            SchemaOp.CreateFunction => InlineFunctionDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaFunctionPayload>(entry)),
            SchemaOp.ReplaceFunction => InlineFunctionDeltaApplier.WasReplaceApplied(schema, DecodePayload<SchemaFunctionPayload>(entry)),
            SchemaOp.DropFunction => InlineFunctionDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropFunctionPayload>(entry)),
            SchemaOp.SetFunctionOwner => InlineFunctionDeltaApplier.WasSetOwnerApplied(schema, DecodePayload<SchemaSetFunctionOwnerPayload>(entry)),
            SchemaOp.CreateProcedure => InlineProcedureDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaProcedurePayload>(entry)),
            SchemaOp.ReplaceProcedure => InlineProcedureDeltaApplier.WasReplaceApplied(schema, DecodePayload<SchemaProcedurePayload>(entry)),
            SchemaOp.DropProcedure => InlineProcedureDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropProcedurePayload>(entry)),
            SchemaOp.SetProcedureOwner => InlineProcedureDeltaApplier.WasSetOwnerApplied(schema, DecodePayload<SchemaSetProcedureOwnerPayload>(entry)),
            SchemaOp.SetExtensionPublicExecute => ExtensionDeltaApplier.WasSetPublicExecuteApplied(schema, DecodePayload<SchemaSetPublicExecutePayload>(entry)),
            SchemaOp.SetFunctionPublicExecute => InlineFunctionDeltaApplier.WasSetPublicExecuteApplied(schema, DecodePayload<SchemaSetPublicExecutePayload>(entry)),
            SchemaOp.SetProcedurePublicExecute => InlineProcedureDeltaApplier.WasSetPublicExecuteApplied(schema, DecodePayload<SchemaSetPublicExecutePayload>(entry)),
            // Edition ops touch no relation; the edition record is the proof.
            SchemaOp.BeginEdition or SchemaOp.SetEditionState or SchemaOp.SetEditionDeadline or SchemaOp.RefusePreviousEdition
                or SchemaOp.ForgetEditions => EditionDeltaApplier.WasApplied(schema, entry),
            _ => schema.SchemaVersion >= entry.ToVersion
        };
    }

    private static bool WasTruncateApplied(Schema schema, SchemaTruncateTablePayload payload)
    {
        foreach (TableSchema candidate in schema.Tables.Values)
        {
            if (string.Equals(candidate.Id, payload.TableId, StringComparison.Ordinal))
                return string.Equals(candidate.EffectiveStorageId, payload.NewStorageId, StringComparison.Ordinal);
        }

        // Gone from the schema: dropped after the entry was proposed. ApplyTruncateTable treats that
        // as a no-op, so treating it as applied here keeps the two consistent.
        return true;
    }

    private static bool HasIndex(Schema schema, SchemaIndexPayload payload)
    {
        return schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) &&
               table.Indexes is not null &&
               table.Indexes.Any(ix => string.Equals(ix.Name, payload.IndexName, StringComparison.OrdinalIgnoreCase));
    }

    private static bool HasColumn(Schema schema, SchemaAlterColumnPayload payload)
    {
        return schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) &&
               table.Columns is not null &&
               table.Columns.Any(column => string.Equals(column.Name, payload.Column.Name, StringComparison.OrdinalIgnoreCase));
    }

    private static bool HasElementState(Schema schema, SchemaElementStatePayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? table))
            return payload.State == SchemaElementState.Absent;

        if (payload.ElementKind == SchemaElementKind.Index)
        {
            TableIndexSchema? index = table.Indexes?.FirstOrDefault(ix => string.Equals(ix.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase));
            return payload.State == SchemaElementState.Absent
                ? index is null
                : index?.State == payload.State;
        }

        if (payload.ElementKind == SchemaElementKind.ForeignKey)
        {
            ForeignKeySchema? foreignKey = table.ForeignKeys?.FirstOrDefault(fk => string.Equals(fk.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase));
            return payload.State == SchemaElementState.Absent
                ? foreignKey is null
                : foreignKey?.State == payload.State;
        }

        if (table.Columns is null)
            return payload.State == SchemaElementState.Absent;

        TableColumnSchema? column = table.Columns.FirstOrDefault(column => string.Equals(column.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase));
        return payload.State == SchemaElementState.Absent
            ? column is null
            : column?.State == payload.State;
    }

    private static T DecodePayload<T>(SchemaChangeLogEntry entry) where T : new()
        => entry.GetPayload<T>();

    /// <summary>
    /// Copies a schema so that a delta applied to the copy cannot be observed through the original. The maps,
    /// the views and the sequences are copied; a table is copied with its columns and its loaded layout
    /// history, so a copy of every table costs as much as the whole catalog.
    /// </summary>
    /// <param name="cloneTable">
    /// Which tables to copy, by name; the others are the live objects, shared, and nothing may change them
    /// through the copy. Null copies every table. A caller that knows which tables its deltas change names
    /// those (<see cref="ChangeSetDeltaApplier.TableChangedBy"/>), or copies none here and each one before
    /// its delta applies (<see cref="ChangeSetDeltaApplier.CopyTableOnWrite"/>).
    /// </param>
    internal static Schema CloneSchema(Schema schema, Func<string, TableSchema, bool>? cloneTable = null)
    {
        Schema clone = new()
        {
            SchemaVersion = schema.SchemaVersion,
            // Copied so a dry run of any delta on the clone meets the same pending-change-set rule the
            // live apply meets. The record is immutable, so sharing it is a copy.
            PendingChangeSet = schema.PendingChangeSet,
            // Immutable as well: an edition delta on the clone replaces the clone's reference only.
            Editions = schema.Editions,
            Tables = new Dictionary<string, TableSchema>(schema.Tables.Count, schema.Tables.Comparer),
            Views = new Dictionary<string, ViewSchema>(schema.Views.Count, schema.Views.Comparer),
            Sequences = new Dictionary<string, SequenceSchema>(schema.Sequences.Count, schema.Sequences.Comparer)
        };

        foreach ((string tableName, TableSchema table) in schema.Tables)
            clone.Tables[tableName] = cloneTable is null || cloneTable(tableName, table) ? CloneTable(table) : table;

        // Views must be cloned, not skipped. This clone is what ValidateSchemaDelta dry-runs against,
        // so an empty view map would make every view delta validate against a database that appears
        // to have no views — a CREATE VIEW over a taken name would pass, and a DROP/RENAME of a view
        // that does exist would fail. The clone must be a copy rather than a share for the same
        // reason the table clone is: apply mutates it.
        foreach ((string viewName, ViewSchema view) in schema.Views)
            clone.Views[viewName] = CloneView(view);

        // Cloned for the same reason views are: the dry-run validator applies the delta to this
        // copy, so a missing sequence map would let a CREATE SEQUENCE over a taken name validate
        // and a DROP of a live sequence fail.
        foreach ((string sequenceName, SequenceSchema sequence) in schema.Sequences)
            clone.Sequences[sequenceName] = sequence.Clone();

        // The installed-extension map is an immutable snapshot, so the clone shares it; the dry-run
        // apply publishes a new map into the clone's own catalog and never touches the live one.
        clone.ExtensionCatalog.Publish(schema.Extensions, schema.ExtensionCatalog.Stamp);

        // The function map is an immutable snapshot too. The copy also takes the names the live
        // catalog saw removed, which the proposer-side reference check reads from the clone.
        clone.FunctionCatalog.CopyFrom(schema.FunctionCatalog);

        // The procedure map is an immutable snapshot. The copy holds no compiled code.
        clone.ProcedureCatalog.Publish(schema.Procedures);

        // The clone holds the same view and materialized-view definitions, so it shares the immutable
        // reverse dependency index instead of rebuilding it from every definition.
        clone.ShareViewDependencyIndexFrom(schema);

        return clone;
    }

    /// <summary>
    /// Copies a view deeply enough that applying a delta to the clone cannot be observed through the
    /// live schema. <see cref="ViewDefinition"/> is shared by reference: every path that changes a
    /// definition replaces the whole instance rather than mutating it in place, so sharing is safe
    /// and copying it would only cost.
    /// </summary>
    internal static ViewSchema CloneView(ViewSchema view) => new()
    {
        Id = view.Id,
        Name = view.Name,
        Definition = view.Definition,
        Comment = view.Comment,
        Generation = view.Generation,
    };

    /// <summary>
    /// Copies a table deeply enough that applying a delta to the clone cannot be observed through the
    /// live schema. Also used to snapshot a relation before a contents swap detaches its key-space,
    /// where the copy becomes the retired generation's self-contained definition.
    /// </summary>
    internal static TableSchema CloneTable(TableSchema table)
    {
        return new()
        {
            Id = table.Id,
            Version = table.Version,
            Name = table.Name,
            Columns = table.Columns is null ? null : [.. table.Columns],
            // TableIndexSchema is immutable so a shallow list copy is sufficient.
            Indexes = table.Indexes is null ? null : [.. table.Indexes],
            // Shallow list copy: the CheckConstraintSchema instances (and their cached parsed AST)
            // are shared, matching the Indexes treatment. Omitting this dropped all checks from the
            // clone, silently losing them for any consumer that promotes the clone to a live schema.
            CheckConstraints = table.CheckConstraints is null ? null : [.. table.CheckConstraints],
            // ForeignKeySchema is immutable too, so a shallow list copy is sufficient. A clone that
            // dropped the list would dry-run a delta against a schema in which nothing is referenced.
            ForeignKeys = table.ForeignKeys is null ? null : [.. table.ForeignKeys],
            // TriggerDefinition is immutable, so a shallow list copy is sufficient. A clone without
            // the list would dry-run a DROP TRIGGER against a table that has none.
            Triggers = table.Triggers is null ? null : [.. table.Triggers],
            // Preserve table settings so a clone promoted to a live schema (or used for validation)
            // does not silently lose the opt-out; matches the Indexes/CheckConstraints treatment.
            Settings = table.Settings is null ? null : new Dictionary<string, string>(table.Settings, StringComparer.Ordinal),
            // Same reason as the two above: a clone promoted to a live schema must not silently
            // arrive undocumented.
            Comment = table.Comment,
            SchemaHistory = table.SchemaHistory is null
                ? null
                : table.SchemaHistory.Select(CloneHistory).ToList(),
            SchemaHistoryLoader = table.SchemaHistoryLoader,
            // Whether a relation is a materialized view, and what query defines it, must survive the
            // clone for the same reason its indexes must: this clone is what schema deltas are
            // dry-run against, so a clone that reports every relation as a plain table would validate
            // a refresh swap against a schema in which no materialized view exists.
            StorageId = table.StorageId,
            ContentsGeneration = table.ContentsGeneration,
            MetadataGeneration = table.MetadataGeneration,
            Kind = table.Kind,
            ViewDefinition = table.ViewDefinition,
            IsPopulated = table.IsPopulated,
            RefreshedAt = table.RefreshedAt,
            ContentsValidFrom = table.ContentsValidFrom
        };
    }

    private static TableSchemaHistory CloneHistory(TableSchemaHistory history)
    {
        return new()
        {
            Version = history.Version,
            Columns = history.Columns is null ? null : [.. history.Columns]
        };
    }
}

/// <summary>
/// Disposes two <see cref="IDisposable"/> instances together. Used by
/// <see cref="SchemaReplicator.Register"/> to bundle the schema-apply subscription
/// with the optional leader-callback subscription into a single token.
/// </summary>
file sealed class CompositeDisposable : IDisposable
{
    private readonly IDisposable first;
    private readonly IDisposable second;

    public CompositeDisposable(IDisposable first, IDisposable second)
    {
        this.first = first;
        this.second = second;
    }

    public void Dispose()
    {
        first.Dispose();
        second.Dispose();
    }
}
