
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Nito.AsyncEx;
using Kommander.Time;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using System.Collections.Concurrent;
using System.Collections.Generic;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Opens a database and wires the <see cref="KvTransactionsManager"/> into the returned
/// <see cref="DatabaseDescriptor"/>. Both standalone and cluster modes use the single
/// process-level shared <see cref="EmbeddedKahuna"/> node; opening a database is a pure
/// metadata load — no per-database node is constructed or started.
/// </summary>
internal sealed class DatabaseOpener
{
    private readonly CommandExecutor commandExecutor;

    /// <summary>Configuration for the engine whose databases this opens; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Reference assignment is atomic and the
    /// record itself stays immutable; readers pin the field once at the top of an operation, so an
    /// in-flight operation keeps the snapshot it started with and a change takes effect at the
    /// next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    private readonly DatabaseDescriptors databaseDescriptors;

    private readonly CatalogsManager catalogs;

    private readonly SchemaReplicator schemaReplicator;

    private readonly SchemaChangeCoordinator coordinator;

    private readonly ILogger<ICamusDB> logger;

    private readonly EmbeddedKahuna sharedNode;

    private readonly bool isClusterMode;

    private readonly Task<DatabaseRegistry> registryTask;

    private readonly IQueryResultCache? cache;

    /// <summary>Evicts a relation's cached statistics; supplied by the engine that owns them.</summary>
    private readonly Action<DatabaseDescriptor, string>? evictTableStatistics;

    /// <summary>
    /// The node's shared data-volume monitor, handed to every database's transaction manager so all
    /// write gates and the node stats call answer from one cache. Null leaves each manager to build its
    /// own.
    /// </summary>
    private readonly Storage.DiskSpaceMonitor? diskSpace;

    /// <summary>
    /// The logger for each database's per-transaction commit and rollback lines, kept in its own
    /// category so they can be filtered apart from the rest of the engine's Debug output. Null sends
    /// them to the main logger.
    /// </summary>
    private readonly ILogger<KvTransactionsManager>? transactionLogger;

    public DatabaseOpener(
        CommandExecutor commandExecutor,
        DatabaseDescriptors databaseDescriptors,
        CatalogsManager catalogs,
        ILogger<ICamusDB> logger,
        CamusDBOptions options,
        EmbeddedKahuna? sharedNode,
        Task<DatabaseRegistry> registryTask,
        bool isClusterMode = false,
        IQueryResultCache? cache = null,
        Action<DatabaseDescriptor, string>? evictTableStatistics = null,
        Storage.DiskSpaceMonitor? diskSpace = null,
        ILogger<KvTransactionsManager>? transactionLogger = null)
    {
        this.commandExecutor = commandExecutor;
        this.transactionLogger = transactionLogger;
        this.options = options;
        this.databaseDescriptors = databaseDescriptors;
        this.catalogs = catalogs;
        this.schemaReplicator = new(catalogs, logger);
        this.coordinator = new(catalogs, logger)
        {
            // Wire column backfill: leader-change resume re-runs it at WriteOnly before
            // advancing to Public so existing rows carry the default before the column
            // becomes visible.
            BackfillAsync = (db, tableName, column, cancellationToken) =>
                commandExecutor.BackfillColumnDefaultsAsync(db, tableName, column, cancellationToken),

            // Wire index backfill: same guarantee for the index add sequence — backfill
            // existing rows with the index entries before the index is published.
            IndexBackfillAsync = (db, tableName, indexInfo, startOffset, onCheckpoint, cancellationToken) =>
                commandExecutor.BackfillIndexEntriesAsync(db, tableName, indexInfo, startOffset, onCheckpoint, cancellationToken),

            // Wire the foreign-key validation pass: a constraint left in WriteOnly by a failed leader
            // is validated before the resumed job publishes it.
            ForeignKeyValidationAsync = (db, tableName, constraintName) =>
                commandExecutor.ValidateForeignKeyRowsAsync(db, tableName, constraintName),

            // Wire the index drop: a constraint that fails validation on resume takes the index the
            // engine built for it along.
            DropIndexAsync = (db, tableName, indexName) =>
                commandExecutor.DropIndexForRemovedConstraintAsync(db, tableName, indexName),

            // Wire the row validation pass: a CHECK or NOT NULL constraint that a failed leader
            // enforced but did not validate is validated, or removed, by the resumed job.
            RowConstraintValidationAsync = (db, tableName, kind, constraintName) =>
                commandExecutor.ValidateRowConstraintAsync(db, tableName, kind, constraintName),

            // Wire the sequence release: a resumed removal of a failed ADD COLUMN drops the sequence
            // its identity column owned once the column is gone.
            ReleaseOwnedSequenceAsync = (db, tableId, sequenceId) =>
                commandExecutor.ReleaseOwnedSequenceAsync(db, tableId, sequenceId),

            // Wire the index purge: the removal of an index that a transaction staged on a shared table
            // and never published purges its entries once the index left the schema.
            PurgeIndexEntriesAsync = (db, storageId, indexId) =>
                commandExecutor.PurgeIndexEntriesAsync(db, storageId, indexId),

            // Wire the purge run: a resumed DROP INDEX replaces its job with a purge record once the index
            // is gone, and the entries are removed in the background.
            SchedulePurge = (db, record) =>
                commandExecutor.ScheduleDeferredPurge(db, record),
        };
        this.logger = logger;
        this.sharedNode = sharedNode ?? throw new ArgumentNullException(nameof(sharedNode), "A shared Kahuna node is required");
        this.isClusterMode = isClusterMode;
        this.registryTask = registryTask;
        this.cache = cache;
        this.evictTableStatistics = evictTableStatistics;
        this.diskSpace = diskSpace;
    }

    /// <summary>
    /// The coordinator that resumes the persisted jobs of a database on this node, with every fill,
    /// backfill and validation delegate wired. The sweep drives jobs through it.
    /// </summary>
    internal SchemaChangeCoordinator ResumeCoordinator => coordinator;

    public async ValueTask<DatabaseDescriptor> Open(string name, bool recoveryMode = false)
    {
        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);

        // Resolve the full registry entry in one call so the id and ancestry come from
        // the same consistent snapshot.  TryResolveEntryAsync checks the in-memory cache
        // first (synchronous fast path) and falls back to a live KV read only on a miss,
        // providing both cross-node visibility and freedom from a TryResolveId→Get TOCTOU
        // window where a concurrent drop could evict the entry between the two lookups.
        DatabaseRegistryEntry? entry = await registry.TryResolveEntryAsync(name).ConfigureAwait(false);

        // A caller with no grant on the database is told it does not exist, with the same error a
        // name that is not registered gets. This is the database-level chokepoint, as
        // TableOpener.Open is the table-level one: every entry point that names a database opens it
        // here — SQL, the row and DDL ticket APIs, a transaction begin under a REST request's scope —
        // so a check placed only on some statements would leave the rest as an existence oracle.
        // It runs before the descriptor is loaded, so a hidden database is never loaded for a caller
        // who may not use it.
        if (entry is null || IsHiddenFromCaller(entry.Id))
            throw DatabaseVisibility.DoesNotExist(name);

        string id = entry.Id;

        // A request through the alias of a renamed database names it by its old name. The descriptor takes the
        // name of the registry entry, so a path that resolves the database again by the descriptor name still
        // finds it after the alias is removed.
        string currentName = DatabaseRegistry.IsSameName(entry.Name, name) ? name : entry.Name;

        // A failed load must not stay cached: it fails while a partition has no leader, and the database
        // has to open once a leader returns, with no restart of the node.
        AsyncLazy<DatabaseDescriptor> lazy = databaseDescriptors.Descriptors.GetOrAdd(
            id, _ => new(() => LoadDatabase(registry, entry, currentName), AsyncLazyFlags.RetryOnFailure));

        DatabaseDescriptor descriptor = await lazy;

        // Only the node that ran a rename refreshes the name of its descriptor at the rename. Another node learns
        // the new name here, at its next open after its registry entry changed.
        if (!DatabaseRegistry.IsSameName(descriptor.Name, entry.Name))
            descriptor.SetName(entry.Name);

        // Guard: if the database was dropped after we resolved the lazy, fail fast
        // with a clean error rather than letting callers hit a disposed Kahuna node.
        if (descriptor.IsDropped)
        {
            databaseDescriptors.Descriptors.TryRemove(id, out _);
            throw DatabaseVisibility.DoesNotExist(name);
        }

        // A user who sees the database only through grants of EXECUTE needs one on a routine that still exists.
        // The routines are known only now that the database is loaded.
        if (IsSeenOnlyThroughDroppedRoutines(descriptor))
            throw DatabaseVisibility.DoesNotExist(name);

        // Stamp before handing the descriptor out, not after the caller takes a use-reference. This
        // is what makes idle eviction safe: a descriptor being resolved right now cannot look idle to
        // a concurrent sweep, so the sweep can never dispose one in the instant between a caller
        // resolving it and referencing it.
        descriptor.Touch();

        // The statement entered its function-scope frame by database name before this open; give it
        // the database now, so its extension calls resolve against what this database installed. The
        // frame object is shared with the caller's flow, so the write reaches it (see
        // ExtensionFunctionScope). A frame entered for another database ignores this.
        Extensions.ExtensionFunctionScope.Current?.Attach(name, descriptor);

        // The same for the schema edition of the statement. It resolves here, after the visibility check
        // above, so a request that may not see the database never loads it.
        await Catalogs.Editions.EditionScope.AttachAsync(name, descriptor).ConfigureAwait(false);

        return descriptor;
    }

    /// <summary>
    /// True when the request this open runs for may not know that <paramref name="databaseId"/>
    /// exists. Reads the ambient <see cref="AuthorizationContext"/>, which carries the caller's
    /// principal; a scope with no principal is engine work and sees every database.
    /// </summary>
    /// <remarks>
    /// Only a caller who holds no grant at all on the database is refused here. Any grant that would
    /// let the caller open a table inside it also makes it visible, so a request that passes the
    /// per-table check never fails this one. A scope that suspends the table check is not checked
    /// either: a suspension is only set inside a statement whose authority was already checked, and
    /// it opens objects of the database that statement runs in.
    /// </remarks>
    /// <summary>
    /// True when the caller sees the database only through grants of <c>EXECUTE</c>, and each of them names a
    /// routine that was dropped. Such a grant gives nothing, so it does not make the database visible either.
    /// </summary>
    private bool IsSeenOnlyThroughDroppedRoutines(DatabaseDescriptor descriptor)
    {
        if (!options.AuthenticationEnabled)
            return false;

        AuthorizationScope scope = AuthorizationContext.Current;

        return !scope.TableCheckSuspended && scope.Principal is { } principal
            && principal.SeesDatabaseOnlyThroughRoutines(descriptor.Id)
            && !principal.HasLiveRoutineGrant(descriptor.Id, descriptor.Schema);
    }

    /// <summary>
    /// The schemas of the registered databases among <paramref name="databaseIds"/>, by id, opened by their names
    /// of now, with no visibility check. For the listing of grants, which hold a database by its id. A database
    /// that is not registered has no entry.
    /// </summary>
    internal async Task<IReadOnlyDictionary<string, Schema>> SchemasByIdAsync(IReadOnlySet<string> databaseIds)
    {
        Dictionary<string, Schema> schemas = new(StringComparer.Ordinal);

        if (databaseIds.Count == 0)
            return schemas;

        DatabaseRegistry registry = await registryTask.ConfigureAwait(false);

        // From storage, not from the cache: a rename on another node changes the name to open.
        foreach (DatabaseRegistryEntry entry in await registry.ScanAllEntriesAsync().ConfigureAwait(false))
        {
            if (!databaseIds.Contains(entry.Id))
                continue;

            using (AuthorizationContext.SuspendTableCheck())
            {
                try
                {
                    schemas[entry.Id] = (await Open(entry.Name).ConfigureAwait(false)).SharedSchema;
                }
                catch (CamusDBException exception) when (exception.Code == CamusDBErrorCodes.DatabaseDoesntExist)
                {
                    // Dropped after the scan.
                }
            }
        }

        return schemas;
    }

    private bool IsHiddenFromCaller(string databaseId)
    {
        if (!options.AuthenticationEnabled)
            return false;

        AuthorizationScope scope = AuthorizationContext.Current;
        return !scope.TableCheckSuspended && DatabaseVisibility.IsHiddenFrom(scope.Principal, databaseId);
    }

    private async Task<DatabaseDescriptor> LoadDatabase(DatabaseRegistry registry, DatabaseRegistryEntry entry, string name)
    {
        string id = entry.Id;
        IReadOnlyList<DatabaseBranchAncestor> ancestors = entry.Ancestors;

        // Both modes use the single shared node. Opening a database is a pure metadata
        // load — no per-database node is constructed, started, or flushed here.
        HLCTimestamp mintLocalT(HLCTimestamp? floor)
        {
            if (floor.HasValue && !floor.Value.IsNull())
                return sharedNode.Raft.HybridLogicalClock.ReceiveEvent(sharedNode.Raft.GetLocalNodeId(), floor.Value);

            return sharedNode.Raft.HybridLogicalClock.SendOrLocalEvent(sharedNode.Raft.GetLocalNodeId());
        }

        // A branch refuses a read at a snapshot older than its fork
        // (CamusDBErrorCodes.SnapshotPrecedesBranchFork). The fork timestamp can come from the clock
        // of another node, and the clock of this node can be behind it. Move the local clock past the
        // fork before any transaction of the branch is minted here, so that a snapshot the server
        // picks is never older than the fork and only a snapshot a statement named can be refused.
        if (ancestors.Count > 0 && ancestors[0].ForkTimestamp.L > 0)
            sharedNode.Raft.HybridLogicalClock.ReceiveEvent(sharedNode.Raft.GetLocalNodeId(), ancestors[0].ForkTimestamp);

        KvTransactionsManager transactions = new(sharedNode.Kahuna, options, (Func<HLCTimestamp?, HLCTimestamp>)mintLocalT, logger, cache, diskSpace, transactionLogger);
        ConcurrentDictionary<string, AsyncLazy<TableDescriptor>> tableDescriptors = new(StringComparer.OrdinalIgnoreCase);

        BranchSnapshotHoldGuard? snapshotProtection = ancestors.Count > 0
            ? await BuildBranchSnapshotGuardAsync(registry, entry).ConfigureAwait(false)
            : null;

        DatabaseDescriptor databaseDescriptor = new(
            id: id,
            name: name,
            kahuna: sharedNode,
            transactions: transactions,
            tableDescriptors: tableDescriptors,
            options: options,
            ancestors: ancestors,
            snapshotProtection: snapshotProtection
        )
        {
            Cache = cache,
        };

        // Bound after construction because the callback closes over the descriptor it belongs to.
        if (evictTableStatistics is not null)
            databaseDescriptor.EvictTableStatistics = tableId => evictTableStatistics(databaseDescriptor, tableId);

        await catalogs.LoadMetaAsync(databaseDescriptor).ConfigureAwait(false);

        // All DDL goes through ReplicateAndWaitLocalApplyAsync (Raft commit + local apply callback).
        // The SchemaReplicator must be registered in both standalone and cluster modes so that
        // ApplyAsync fires after the Raft commit and updates database.Schema.SchemaVersion.
        schemaReplicator.Register(databaseDescriptor, coordinator);

        // A committed schema delta delivered between the LoadMetaAsync read above and the Register
        // call is consumed with no subscriber and never redelivered, so this node would keep the
        // pre-delta schema with nothing to correct it. Re-probe the durable checkpoint now that the
        // subscription is live; a delta whose checkpoint was persisted in the gap is installed here,
        // and one whose checkpoint lands later is caught by the miss-triggered and periodic probes.
        // Best-effort: the probe repairs a rare race and must not fail an otherwise good open.
        try
        {
            await catalogs.ReconcileSchemaFreshnessAsync(databaseDescriptor).ConfigureAwait(false);

            // Under replica placement this node may not host the partition that carries the schema
            // log, in which case the subscription registered above never fires: Raft delivers
            // committed entries to the partition's replicas only. The database still works here,
            // because every schema change reaches it through the durable checkpoint, probed on the
            // fast unhosted cadence. Two things make that safe. The version loaded now is
            // acknowledged to the schema leader, so its ack gate counts this node from the first DDL
            // on and does not advance a staged change past it; and the log line names the replicas,
            // so an operator can see which nodes the database's DDL is routed to.
            if (isClusterMode && !sharedNode.HostsSchemaLog(id))
            {
                databaseDescriptor.PublishSchemaApplied(databaseDescriptor.Schema.SchemaVersion);

                if (logger.IsEnabled(LogLevel.Information))
                {
                    string replicas = string.Join(", ", sharedNode.SchemaLogReplicaEndpoints(id));

                    Log.LogSchemaLogNotHosted(logger, name, databaseDescriptor.SchemaLogPartition, replicas);
                }
            }
        }
        catch (Exception ex)
        {
            logger.LogWarning(
                ex,
                "Post-open schema freshness probe failed for database '{Db}'; the periodic probe will retry",
                name);
        }

        ResumeLeftoverJobsInBackground(databaseDescriptor);

        Log.LogDatabaseOpened(logger, name);

        return databaseDescriptor;
    }

    /// <summary>
    /// Finishes the schema-change jobs that a previous driver left, when this node is the schema leader
    /// of the database as it opens: an ADD COLUMN stopped by a crash, for example, whose column is
    /// unreadable until it is filled or removed, or a CREATE INDEX whose index stays WriteOnly.
    ///
    /// <para><b>Why at open.</b> A job is otherwise resumed when this node becomes the schema leader,
    /// through the callback the open registers. A node that leads before its database is open never
    /// gets that callback for it: a standalone node becomes leader once, when it starts, before any
    /// database is open; and a cluster node that restarts can win the schema partition seconds before
    /// the first request opens the database, which is exactly what a rolling kill produces. In both
    /// cases the jobs would wait for a leadership change that may never come. The leader's periodic
    /// sweep (<see cref="CoordinatorJobSweeper"/>) backs this up.</para>
    ///
    /// <para><b>Why in the background.</b> A resumed fill can rewrite a whole table, and a database must
    /// not wait for that to open. The resume reaches the database through this descriptor, after the
    /// open has completed. A database with no job, which is every database after a clean shutdown,
    /// costs one read of its job list. A failure is logged; the job stays, and the sweep or the next
    /// open tries again.</para>
    /// </summary>
    private void ResumeLeftoverJobsInBackground(DatabaseDescriptor database)
    {
        _ = Task.Run(async () =>
        {
            // The open can run inside a statement, and this task inherits that statement's flow. The
            // jobs it resumes are not part of the statement and must not stop at its time limit.
            StatementDeadline.Suspend();

            try
            {
                if (!await sharedNode.AmISchemaLeaderAsync(database.Id).ConfigureAwait(false))
                    return;

                // The resume reads the job list itself and logs when it is empty, so an open that
                // found nothing to finish shows in the log next to the open.
                await coordinator.ResumeJobsAsync(database, CoordinatorResumeTrigger.DatabaseOpened).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Could not resume the schema-change jobs of database '{Db}' at open", database.Name);
            }
        });
    }

    /// <summary>
    /// Builds the fail-closed snapshot-protection guard a branch descriptor carries for its
    /// lifetime (see <see cref="BranchSnapshotHoldGuard"/>).
    ///
    /// <para>The chain of hold ids the guard verifies — the branch's own hold on its immediate
    /// parent plus each non-root ancestor's hold on <em>its</em> parent — is resolved lazily on the
    /// guard's first verify, not here: a transient registry failure at open time must not poison
    /// the descriptor's <c>AsyncLazy</c>, and every id in the chain is immutable after
    /// registration, so late resolution loses nothing. A durable lost-protection marker found now
    /// pre-latches the guard so the first read fails fast with the recorded reason.</para>
    ///
    /// <para>A branch created before snapshot-floor durability landed has no hold id anywhere in
    /// its chain; its guard then verifies an empty chain (a warning is logged once at open). That
    /// preserves the pre-existing behavior for legacy branches instead of bricking them.</para>
    /// </summary>
    private async Task<BranchSnapshotHoldGuard> BuildBranchSnapshotGuardAsync(
        DatabaseRegistry registry, DatabaseRegistryEntry entry)
    {
        string branchId = entry.Id;
        string branchName = entry.Name;
        string selfHoldId = entry.ImmediateParentHoldId;
        string[] ancestorIds = new string[entry.Ancestors.Count];
        for (int i = 0; i < entry.Ancestors.Count; i++)
            ancestorIds[i] = entry.Ancestors[i].DatabaseId;

        if (string.IsNullOrEmpty(selfHoldId))
            logger.LogWarning(
                "Branch '{Branch}' has no snapshot-hold id (created before snapshot-floor durability); " +
                "its frozen ancestor view is NOT protected against revision reclamation",
                branchName);

        async Task<IReadOnlyList<string>> ResolveChainHoldIds(CancellationToken ct)
        {
            List<string> holdIds = new(ancestorIds.Length);

            if (!string.IsNullOrEmpty(selfHoldId))
                holdIds.Add(selfHoldId);

            // Each non-root ancestor is itself a registered branch owning a hold on ITS parent;
            // this branch's deeper frozen levels stay readable only while those holds live too.
            // The root's entry has an empty hold id and drops out naturally.
            foreach (string ancestorId in ancestorIds)
            {
                DatabaseRegistryEntry? ancestorEntry = await registry.TryResolveEntryByIdAsync(ancestorId).ConfigureAwait(false);
                if (ancestorEntry is null)
                    throw new CamusDBException(
                        CamusDBErrorCodes.TransactionMustRetry,
                        $"Could not resolve ancestor database id '{ancestorId}' of branch '{branchName}' " +
                        "to verify its snapshot protection; retry the operation");

                if (!string.IsNullOrEmpty(ancestorEntry.ImmediateParentHoldId))
                    holdIds.Add(ancestorEntry.ImmediateParentHoldId);
            }

            return holdIds;
        }

        BranchSnapshotHoldGuard guard = new(
            sharedNode.Kahuna,
            logger,
            branchName,
            options.BranchSnapshotHoldLeaseMs,
            ResolveChainHoldIds,
            persistLostAsync: reason => registry.DropMarkers.MarkSnapshotProtectionLostAsync(branchId, reason));

        // Fast-fail path only: a marker written by the renewer (or by another node's guard) makes
        // the very first read fail with the definitive recorded reason. A transient miss here is
        // harmless — a genuinely lost chain still fails closed through the guard's refused renew.
        string? lostReason = await registry.DropMarkers.TryGetSnapshotProtectionLostAsync(branchId).ConfigureAwait(false);
        if (lostReason is not null)
            guard.LatchLostFromDurableMarker(lostReason);

        return guard;
    }
}
