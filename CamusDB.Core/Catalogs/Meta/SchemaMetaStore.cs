
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;
using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.Catalogs.Meta;

/// <summary>
/// Persists one catalog object at a time — the system schema, a table, a view, or the tombstone of
/// a dropped table — into the caller's DDL transaction, so the object and the schema-version
/// counter commit together or not at all.
///
/// <para><b>Every write here bumps the persisted schema version alongside the object.</b> Readers
/// key their caches on that counter to decide whether what they hold is stale, so an object written
/// without its version bump is worse than an object not written at all: it is a change nobody
/// notices. Treat the pair as one write.</para>
///
/// <para><b>No method here may run while the schema lock is held.</b> These writes are replicated,
/// and a replicated write issued under the schema lock deadlocks the schema-log partition behind
/// the lock holder. Each entry point asserts <c>!Schema.IsHeldByCurrentFlow</c> for that reason. A caller
/// that needs the lock must release it first and then persist.</para>
///
/// <para>Every method takes the <see cref="DatabaseDescriptor"/> and reads the store from it. The
/// class holds no state: one engine serves many databases, so a captured store would bind the
/// first database and corrupt the rest.</para>
/// </summary>
internal static class SchemaMetaStore
{
    /// <summary>
    /// Persists the system schema metadata. Schema table metadata is stored per object
    /// through <see cref="PersistSchemaTableAsync"/>.
    /// </summary>
    internal static async Task PersistMetaAsync(DatabaseDescriptor database, KvTransaction tx)
        => await PersistSystemMetaAsync(database, tx).ConfigureAwait(false);

    internal static async Task PersistSystemMetaAsync(DatabaseDescriptor database, KvTransaction tx)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] systemBytes = MetaJsonSerializer.Serialize(database.SystemSchema, MetaJsonContext.Default.SystemSchema);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.SystemKey(database.Id), systemBytes).ConfigureAwait(false);
    }

    /// <summary>
    /// Persists one view's meta blob plus the database schema-version counter, in the caller's
    /// transaction so the two commit together.
    ///
    /// <para>The version write is not incidental: a view definition that landed without its version
    /// bump would be invisible to the expansion cache, which keys on the schema version to decide
    /// whether its parsed body is stale. Both keys must move as one.</para>
    /// </summary>
    internal static async Task PersistSchemaViewAsync(DatabaseDescriptor database, ViewSchema viewSchema, KvTransaction tx)
    {
        // Same invariant as PersistSchemaTableAsync: a replicated KV write must never be issued while
        // the schema lock is held, or the schema-log partition can deadlock behind it.
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaViewAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        if (string.IsNullOrWhiteSpace(viewSchema.Id))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"View '{viewSchema.Name}' has no view id");

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        byte[] viewBytes = MetaJsonSerializer.Serialize(viewSchema, MetaJsonContext.Default.ViewSchema);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ViewKey(database.Id, viewSchema.Id), viewBytes).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes a dropped view's meta blob and advances the persisted schema version, in the caller's
    /// transaction. A view owns no rows and no index keyspace, so unlike a table drop there is
    /// nothing to detach or retain for recovery — deleting the definition removes the whole object.
    /// </summary>
    internal static async Task DeleteSchemaViewAsync(DatabaseDescriptor database, string viewId, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"DeleteSchemaViewAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);
        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.ViewKey(database.Id, viewId)).ConfigureAwait(false);
    }

    /// <summary>
    /// Persists one sequence's catalog record plus the database schema-version counter, in the
    /// caller's transaction so the two commit together.
    /// </summary>
    /// <remarks>
    /// This writes the record only. The Kahuna counter is not a KV key and cannot join this
    /// transaction; the proposer creates or updates it around the replication, and a first
    /// <c>nextval</c> that finds no counter creates one from this record's start value.
    /// </remarks>
    /// <summary>
    /// Writes the records of the editions <paramref name="numbers"/> as memory holds them, and the version
    /// key, in the caller's transaction. A number that memory does not hold is skipped. The records are
    /// immutable objects, so the write reads one consistent copy without the schema lock.
    /// </summary>
    internal static async Task PersistEditionsAsync(DatabaseDescriptor database, IEnumerable<long> numbers, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistEditionsAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        if (database.Schema.Editions is not { } editions)
            return;

        foreach (long number in numbers)
        {
            if (editions.Find(number) is not { } record)
                continue;

            byte[] recordBytes = MetaJsonSerializer.Serialize(record, MetaJsonContext.Default.EditionRecord);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.EditionKey(database.Id, number), recordBytes).ConfigureAwait(false);
        }
    }

    internal static async Task PersistSchemaSequenceAsync(DatabaseDescriptor database, SequenceSchema sequenceSchema, KvTransaction tx)
    {
        // Same invariant as PersistSchemaTableAsync: a replicated KV write must never be issued while
        // the schema lock is held, or the schema-log partition can deadlock behind it.
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaSequenceAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        if (string.IsNullOrWhiteSpace(sequenceSchema.Id))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Sequence '{sequenceSchema.Name}' has no sequence id");

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        byte[] sequenceBytes = MetaJsonSerializer.Serialize(sequenceSchema, MetaJsonContext.Default.SequenceSchema);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.SequenceKey(database.Id, sequenceSchema.Id), sequenceBytes).ConfigureAwait(false);
    }

    /// <summary>
    /// Removes a dropped sequence's catalog record and advances the persisted schema version, in the
    /// caller's transaction. The Kahuna counter is deleted separately by the proposer: it is not a KV
    /// key, so it cannot be removed inside this transaction.
    /// </summary>
    internal static async Task DeleteSchemaSequenceAsync(DatabaseDescriptor database, string sequenceId, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"DeleteSchemaSequenceAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);
        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.SequenceKey(database.Id, sequenceId)).ConfigureAwait(false);
    }

    /// <summary>
    /// Brings the record of one installed extension on disk in line with memory, in the caller's
    /// transaction, and advances the persisted schema version: the record is written when the
    /// extension is installed now, and its key is deleted when it is not. Reading the current state
    /// rather than the delta keeps a checkpoint that runs after a later drop or re-install from
    /// writing back a record memory no longer holds.
    /// </summary>
    internal static async Task PersistSchemaExtensionAsync(DatabaseDescriptor database, string extensionName, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaExtensionAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        if (database.Schema.Extensions.TryGetValue(extensionName, out ExtensionDefinition? extension))
        {
            byte[] extensionBytes = MetaJsonSerializer.Serialize(extension, MetaJsonContext.Default.ExtensionDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ExtensionKey(database.Id, extension.Name), extensionBytes).ConfigureAwait(false);
        }
        else
            await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.ExtensionKey(database.Id, extensionName)).ConfigureAwait(false);
    }

    /// <summary>
    /// Brings the record of one inline function on disk in line with memory, in the caller's
    /// transaction, and advances the persisted schema version: the record is written when the
    /// function exists now, and its key is deleted when it does not. It reads the current state and
    /// not the delta, for the reason given on <see cref="PersistSchemaExtensionAsync"/>.
    /// </summary>
    internal static async Task PersistSchemaFunctionAsync(DatabaseDescriptor database, string functionName, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaFunctionAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        if (database.Schema.Functions.TryGetValue(functionName, out InlineFunctionDefinition? function))
        {
            byte[] functionBytes = MetaJsonSerializer.Serialize(function, MetaJsonContext.Default.InlineFunctionDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.FunctionKey(database.Id, function.Name), functionBytes).ConfigureAwait(false);
        }
        else
            await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.FunctionKey(database.Id, functionName)).ConfigureAwait(false);
    }

    /// <summary>
    /// Brings the record of one inline procedure on disk in line with memory, in the caller's transaction,
    /// and advances the persisted schema version. The same rules as <see cref="PersistSchemaFunctionAsync"/>.
    /// </summary>
    internal static async Task PersistSchemaProcedureAsync(DatabaseDescriptor database, string procedureName, KvTransaction tx)
    {
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaProcedureAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(database.Schema.SchemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        if (database.Schema.Procedures.TryGetValue(procedureName, out InlineProcedureDefinition? procedure))
        {
            byte[] procedureBytes = MetaJsonSerializer.Serialize(procedure, MetaJsonContext.Default.InlineProcedureDefinition);
            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.ProcedureKey(database.Id, procedure.Name), procedureBytes).ConfigureAwait(false);
        }
        else
            await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.ProcedureKey(database.Id, procedureName)).ConfigureAwait(false);
    }

    internal static async Task PersistSchemaTableAsync(DatabaseDescriptor database, TableSchema tableSchema, KvTransaction tx)
        => await PersistSchemaTableAsync(database, tableSchema, database.Schema.SchemaVersion, tx).ConfigureAwait(false);


    internal static async Task PersistSchemaTableAsync(DatabaseDescriptor database, TableSchema tableSchema, long schemaVersion, KvTransaction tx)
    {
        // Replicated KV writes must never be issued while the schema lock is held.
        // A non-zero depth here means a caller violated the invariant (lock-order deadlock risk).
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistSchemaTableAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );

        if (string.IsNullOrWhiteSpace(tableSchema.Id))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Table '{tableSchema.Name}' has no table id");

        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(schemaVersion, MetaJsonContext.Default.Int64);
        byte[] tableBytes = MetaJsonSerializer.Serialize(WithoutHistory(tableSchema), MetaJsonContext.Default.TableSchema);

        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.TableKey(database.Id, tableSchema.Id), tableBytes).ConfigureAwait(false);

        if (tableSchema.SchemaHistory is not null)
        {
            TableSchemaHistory? history = tableSchema.SchemaHistory.FirstOrDefault(x => x.Version == tableSchema.Version);
            if (history is not null)
            {
                // Schema history keys are append-only: once a table version is recorded,
                // readers may safely cache it and load it under their own read timestamp.
                byte[] historyBytes = MetaJsonSerializer.Serialize(history, MetaJsonContext.Default.TableSchemaHistory);
                await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.HistoryKey(database.Id, tableSchema.Id, history.Version), historyBytes).ConfigureAwait(false);
            }
        }

        // Update the grow-only keyspace catalog to track all index ids ever used by this table.
        await WriteKeyspaceCatalogAsync(kahuna, tx, database.Id, tableSchema).ConfigureAwait(false);
    }

    internal static async Task PersistDroppedTableAsync(DatabaseDescriptor database, string tableId, KvTransaction tx)
        => await PersistDroppedTableAsync(database, tableId, database.Schema.SchemaVersion, tx).ConfigureAwait(false);

    internal static Task PersistDroppedTableAsync(DatabaseDescriptor database, string tableId, long schemaVersion, KvTransaction tx)
        => PersistDroppedTableAsync(database, tableId, schemaVersion, tx, deferred: false, formerName: "", droppedAt: default);

    /// <summary>
    /// Persists the checkpoint side of a <c>DROP TABLE</c>: bumps the schema version and stages the drop
    /// (<see cref="StageDroppedTableAsync"/>) in the same transaction.
    /// </summary>
    /// <param name="purge">
    /// For a drop without retention outside a transaction: the record that removes the table's data in the
    /// background, written in the same transaction for the same reason as the orphan record. Writing it
    /// again on a replay writes the same key with the same content.
    /// </param>
    /// <param name="capturedSchema">
    /// The relation as it was right before the drop, when the caller knows it better than the persisted
    /// table key does: the publish of a transaction's change set, where the relation may have been created
    /// or altered by the same change set, so the key is absent or holds an older layout. Null reads the key.
    /// </param>
    /// <param name="sequenceIds">The owned sequences the drop removed, whose catalog keys go with the table key.</param>
    internal static async Task PersistDroppedTableAsync(
        DatabaseDescriptor database, string tableId, long schemaVersion, KvTransaction tx,
        bool deferred, string formerName, HLCTimestamp droppedAt, TableSchema? capturedSchema = null,
        DeferredPurgeRecord? purge = null, IReadOnlyList<string>? sequenceIds = null)
    {
        // See PersistSchemaTableAsync above.
        System.Diagnostics.Debug.Assert(
            !database.Schema.IsHeldByCurrentFlow,
            $"PersistDroppedTableAsync called while Schema lock is held on database '{database.Name}' — no replicated write may run under a schema lock"
        );
        IKahuna kahuna = database.Kahuna.Kahuna;

        byte[] versionBytes = MetaJsonSerializer.Serialize(schemaVersion, MetaJsonContext.Default.Int64);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.VersionKey(database.Id), versionBytes).ConfigureAwait(false);

        await StageDroppedTableAsync(database, tableId, tx, deferred, formerName, droppedAt, capturedSchema, purge, sequenceIds).ConfigureAwait(false);
    }

    /// <summary>
    /// Stages the durable side of one dropped table in <paramref name="tx"/>, without the version key:
    /// deletes its meta key and writes what keeps its data reachable. A deferred drop writes the orphan
    /// record, read from the table's persisted schema (still present at this point) so the detach and the
    /// recovery record are one atomic commit; a replay that finds the meta key gone writes nothing. A drop
    /// without retention writes its <paramref name="purge"/> record and deletes the catalog keys of the
    /// owned sequences the delta removed.
    ///
    /// <para><b>A deferred drop keeps a record of retired contents at the relation's id.</b> Such a record
    /// is at <c>orphan:{tableId}</c> only when an older version wrote it: it used the retired storage id as
    /// its id, and on a first <c>TRUNCATE</c> that is the relation's own id. The drop moves it to its
    /// suffixed id (<see cref="OrphanTableStore.MoveRetiredContentsRecordAsync"/>) before it writes its own
    /// record there.</para>
    ///
    /// <para><b>Only an orphan record of a dropped relation is deleted by a drop without retention.</b> A
    /// record of that kind for the same id is stale: a <c>RELINK</c> that brought the relation back crashed
    /// before it deleted it, and the purge is about to empty the storage it names. A record of retired
    /// contents with an old key, or of a materialized view's replaced contents that an older version filed
    /// under the view's own id, can also be at that id. It still protects a generation of rows the purge
    /// does not touch, so it stays until its own reclaim.</para>
    /// </summary>
    internal static async Task StageDroppedTableAsync(
        DatabaseDescriptor database, string tableId, KvTransaction tx,
        bool deferred, string formerName, HLCTimestamp droppedAt, TableSchema? capturedSchema = null,
        DeferredPurgeRecord? purge = null, IReadOnlyList<string>? sequenceIds = null)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;

        if (deferred && capturedSchema is not null)
        {
            await OrphanTableStore.MoveRetiredContentsRecordAsync(kahuna, tx, database.Id, tableId).ConfigureAwait(false);

            byte[] capturedOrphanBytes = MetaJsonSerializer.Serialize(new OrphanTableRecord
            {
                TableId = tableId,
                FormerName = formerName,
                DroppedAt = droppedAt,
                Schema = WithoutHistory(capturedSchema),
            }, MetaJsonContext.Default.OrphanTableRecord);

            await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.OrphanKey(database.Id, tableId), capturedOrphanBytes).ConfigureAwait(false);
        }
        else if (deferred)
        {
            // Capture the table's persisted schema before deleting it, and write the orphan record in the
            // same transaction so a crash can never leave the table detached without a recovery record.
            (KeyValueResponseType getType, ReadOnlyKeyValueEntry? tableEntry) = await kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, MetaKeys.TableKey(database.Id, tableId), -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(getType);

            if (getType == KeyValueResponseType.Get && tableEntry?.Value is { Length: > 0 })
            {
                await OrphanTableStore.MoveRetiredContentsRecordAsync(kahuna, tx, database.Id, tableId).ConfigureAwait(false);

                TableSchema captured = MetaJsonSerializer.Deserialize(tableEntry.Value, MetaJsonContext.Default.TableSchema);
                byte[] orphanBytes = MetaJsonSerializer.Serialize(new OrphanTableRecord
                {
                    TableId = tableId,
                    FormerName = formerName,
                    DroppedAt = droppedAt,
                    Schema = captured,
                }, MetaJsonContext.Default.OrphanTableRecord);

                await MetaKeyWriter.WriteMetaKey(kahuna, tx, MetaKeys.OrphanKey(database.Id, tableId), orphanBytes).ConfigureAwait(false);
            }
            // else: meta key already gone (idempotent replay) — the orphan record was written on the
            // original checkpoint; nothing more to do.
        }
        else
        {
            // See the summary: a stale record of this relation goes, a record of retired contents stays.
            if (await IsDroppedRelationOrphanAsync(kahuna, database.Id, tableId).ConfigureAwait(false))
                await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.OrphanKey(database.Id, tableId)).ConfigureAwait(false);

            if (purge is not null)
                await MetaKeyWriter.WriteMetaKey(
                    kahuna, tx, MetaKeys.PurgeKey(database.Id, purge.PurgeId),
                    MetaJsonSerializer.Serialize(purge, MetaJsonContext.Default.DeferredPurgeRecord)).ConfigureAwait(false);

            if (sequenceIds is not null)
            {
                foreach (string sequenceId in sequenceIds)
                    await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.SequenceKey(database.Id, sequenceId)).ConfigureAwait(false);
            }
        }

        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.TableKey(database.Id, tableId)).ConfigureAwait(false);
    }

    /// <summary>
    /// True when <c>{dbId}/meta/orphan:{tableId}</c> holds the record of a dropped relation; false when it is
    /// absent or holds retired contents. A plain read of the latest committed value.
    /// </summary>
    private static async Task<bool> IsDroppedRelationOrphanAsync(IKahuna kahuna, string dbId, string tableId)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, MetaKeys.OrphanKey(dbId, tableId), -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(type);

        if (type != KeyValueResponseType.Get || entry?.Value is not { Length: > 0 } bytes)
            return false;

        OrphanTableRecord orphan = MetaJsonSerializer.Deserialize(bytes, MetaJsonContext.Default.OrphanTableRecord);
        return orphan.Kind == OrphanKind.DroppedTable && !orphan.ReplacedMaterializedViewContents;
    }

    /// <summary>
    /// Writes or updates the persisted keyspace catalog entry for <paramref name="tableSchema"/>.
    /// The catalog records every index id ever allocated for this table — it grows monotonically
    /// and never shrinks on DropIndex or DropTable, so DROP DATABASE can purge orphaned
    /// overlay entries for indexes dropped before the database was dropped.
    /// </summary>
    internal static async Task WriteKeyspaceCatalogAsync(
        IKahuna kahuna, KvTransaction tx, string dbId, TableSchema tableSchema)
    {
        if (string.IsNullOrEmpty(tableSchema.Id))
            return;

        string storageId = tableSchema.EffectiveStorageId;
        string catalogKey = MetaKeys.KeyspaceCatalogKey(dbId, storageId);

        // Load existing catalog to accumulate ids from previously dropped indexes.
        // This read uses HLCTimestamp.Zero (non-transactional) because the caller holds
        // Schema.Semaphore, which serializes all writes to this key on a single node. The
        // read is not read-your-writes with tx; it sees the last committed value, which is
        // correct here since the semaphore ensures no concurrent write races this read.
        HashSet<string> allIndexIds = [];
        (KeyValueResponseType readType, ReadOnlyKeyValueEntry? existingEntry) =
            await kahuna.LocateAndTryGetValue(
                HLCTimestamp.Zero, catalogKey, -1, HLCTimestamp.Zero,
                KeyValueDurability.Persistent, CancellationToken.None
            ).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(readType);

        if (readType == KeyValueResponseType.Get && existingEntry?.Value is { Length: > 0 } existingBytes)
        {
            string[]? existingIds = MetaJsonSerializer.Deserialize(existingBytes, MetaJsonContext.Default.StringArray);
            foreach (string id in existingIds)
                allIndexIds.Add(id);
        }
        else if (!string.Equals(storageId, tableSchema.Id, StringComparison.Ordinal))
        {
            // Compatibility: relations swapped before the catalog was keyed by storage generation
            // have their only entry under the relation id. Read it once and let this write copy it
            // forward to the storage-keyed entry.
            (KeyValueResponseType legacyType, ReadOnlyKeyValueEntry? legacyEntry) =
                await kahuna.LocateAndTryGetValue(
                    HLCTimestamp.Zero, MetaKeys.KeyspaceCatalogKey(dbId, tableSchema.Id), -1, HLCTimestamp.Zero,
                    KeyValueDurability.Persistent, CancellationToken.None
                ).ConfigureAwait(false);
            KahunaRetryPolicy.ThrowIfReadRefused(legacyType);

            if (legacyType == KeyValueResponseType.Get && legacyEntry?.Value is { Length: > 0 } legacyBytes)
            {
                foreach (string id in MetaJsonSerializer.Deserialize(legacyBytes, MetaJsonContext.Default.StringArray))
                    allIndexIds.Add(id);
            }
        }

        // Union with live indexes in the current schema.
        if (tableSchema.Indexes is not null)
            foreach (TableIndexSchema idx in tableSchema.Indexes)
                if (!string.IsNullOrEmpty(idx.Id))
                    allIndexIds.Add(idx.Id);

        // Always write the catalog entry even when the index list is empty. The catalog is
        // keyed by tableId, so its presence alone tells DROP DATABASE to purge the row bucket
        // {dbId}:{tableId}|r for tables that were dropped before the database was dropped,
        // regardless of whether the table had any indexes.
        byte[] catalogBytes = MetaJsonSerializer.Serialize(allIndexIds.ToArray(), MetaJsonContext.Default.StringArray);
        await MetaKeyWriter.WriteMetaKey(kahuna, tx, catalogKey, catalogBytes).ConfigureAwait(false);
    }

    /// <summary>
    /// The form of a table's schema that is written to its meta key: everything except the retained
    /// column history, which lives in its own per-version keys.
    /// </summary>
    /// <remarks>
    /// This projection is the durable record of the relation, so every field that must survive a
    /// reopen has to be listed here — a field omitted is silently lost on the next restart while
    /// looking perfectly correct in memory for the whole life of the process. That is why the
    /// materialized-view fields are here: without them a materialized view would come back from disk
    /// as an ordinary table, readable and writable and with no way left to refresh it.
    /// </remarks>
    internal static TableSchema WithoutHistory(TableSchema tableSchema)
    {
        return new()
        {
            Id = tableSchema.Id,
            Version = tableSchema.Version,
            Name = tableSchema.Name,
            Columns = tableSchema.Columns,
            Indexes = tableSchema.Indexes,
            CheckConstraints = tableSchema.CheckConstraints,
            ForeignKeys = tableSchema.ForeignKeys,
            Triggers = tableSchema.Triggers,
            Settings = tableSchema.Settings,
            Comment = tableSchema.Comment,
            StorageId = tableSchema.StorageId,
            ContentsGeneration = tableSchema.ContentsGeneration,
            // The truncate cut. Without it a restarted node forgets where the current contents begin, and
            // a time-travel read from before a TRUNCATE answers "no rows" instead of being refused.
            ContentsValidFrom = tableSchema.ContentsValidFrom,
            MetadataGeneration = tableSchema.MetadataGeneration,
            Kind = tableSchema.Kind,
            ViewDefinition = tableSchema.ViewDefinition,
            IsPopulated = tableSchema.IsPopulated,
            RefreshedAt = tableSchema.RefreshedAt,
            SchemaHistory = null
        };
    }
}
