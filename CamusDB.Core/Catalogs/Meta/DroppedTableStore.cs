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
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Catalogs.Meta;

/// <summary>
/// Makes the checkpoint of a committed <c>DropTable</c> delta durable even when the proposer never wrote it.
/// See <see cref="DroppedTableIntent"/> for the failure this closes.
///
/// <para><b>Capture and persist run in different places.</b> <see cref="CaptureCandidates"/> and
/// <see cref="RecordIfDropped"/> run in the apply pipeline, under the schema lock, and write no KV: a write
/// from there re-enters the schema partition and deadlocks it. <see cref="PersistAsync"/> runs in every
/// checkpoint transaction this node writes: the checkpoint of a later entry, and the full checkpoint after
/// a WAL restore.</para>
///
/// <para><b>A drop is staged only while its table key is still on disk.</b> An absent key means a
/// checkpoint of the drop already committed, with its orphan or purge record, so writing the record again
/// could bring back an orphan record that a reclaim or a <c>RELINK</c> already used. A table that is live
/// again in this node's schema (a <c>RELINK</c> that kept its id) is never staged. Only the latest intent
/// of a table id is staged. So a table that a change set created and dropped, and whose publish checkpoint
/// was lost, gets no orphan record: its key was never on disk.</para>
/// </summary>
internal static class DroppedTableStore
{
    /// <summary>
    /// The intents an entry would record, read before the apply: one for a <c>DropTable</c> entry, and one for
    /// each <c>DropTable</c> delta of a <c>PublishChangeSet</c> entry whose change set is pending. Null for any
    /// other entry, and when no drop names a table with its expected id. Call it under the schema lock,
    /// immediately before the apply, and pass the result to <see cref="RecordIfDropped"/> after it.
    /// </summary>
    internal static IReadOnlyList<DroppedTableIntent>? CaptureCandidates(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        if (entry.Op == SchemaOp.DropTable)
            return Capture(database.Schema, entry, inChangeSet: false) is { } candidate ? [candidate] : null;

        if (entry.Op == SchemaOp.PublishChangeSet)
            return CaptureChangeSet(database, entry);

        return null;
    }

    /// <summary>
    /// The intents of the drops in the change set that <paramref name="entry"/> publishes. The deltas apply in
    /// order to a copy of the schema, so each drop reads its table as the change set left it right before that
    /// drop: a table the change set renamed or altered is found under its last name, with its last layout. The
    /// publisher reads the dropped ids for its own checkpoint the same way.
    /// </summary>
    private static List<DroppedTableIntent>? CaptureChangeSet(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        if (ChangeSetDeltaApplier.FindDecided(database.Schema, entry) is not { } pending)
            return null;

        List<SchemaChangeLogEntry> deltas = ChangeSetDeltaApplier.DecodeDeltas(pending.Payload, entry);
        if (!deltas.Exists(static delta => delta.Op == SchemaOp.DropTable))
            return null;

        // Every table a delta names is in the affected set, so the copy owns each table it changes.
        Schema copy = SchemaReplicator.CloneSchema(database.Schema, (_, table) => table.Id is { } id && pending.AffectedTableIds.Contains(id));
        copy.PendingChangeSet = null;

        List<DroppedTableIntent> candidates = [];

        foreach (SchemaChangeLogEntry delta in deltas)
        {
            if (delta.Op == SchemaOp.DropTable && Capture(copy, delta, inChangeSet: true) is { } candidate)
                candidates.Add(candidate);

            SchemaDeltaApplier.ApplyOrRefuse(copy, database, delta);
        }

        return candidates.Count == 0 ? null : candidates;
    }

    /// <summary>
    /// The intent of one <c>DropTable</c> entry or delta, read from <paramref name="schema"/> before it applies;
    /// null when it names no table with its expected id. Inside a change set the intent writes no purge record
    /// and deletes no sequence key (see <see cref="DroppedTableIntent"/>), and a deferred drop keeps the table
    /// as the change set left it, for its orphan record.
    /// </summary>
    private static DroppedTableIntent? Capture(Schema schema, SchemaChangeLogEntry entry, bool inChangeSet)
    {
        SchemaDropTablePayload payload = SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry);

        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) || table.Id is not { Length: > 0 } tableId)
            return null;

        if (payload.ExpectedTableId is { Length: > 0 } expected && !string.Equals(tableId, expected, StringComparison.Ordinal))
            return null;

        return new DroppedTableIntent
        {
            TableId = tableId,
            TableName = payload.TableName,
            ToVersion = entry.ToVersion,
            DroppedAt = entry.Ts,
            Deferred = payload.Deferred,
            Purge = !inChangeSet && !payload.Deferred && payload.PurgeStorageId is { Length: > 0 } storageId
                ? DeferredPurgeRecord.ForDroppedTable(tableId, storageId, payload.PurgeIndexIds ?? [], payload.PurgeSequenceIds ?? [], entry.ToVersion)
                : null,
            SequenceIds = inChangeSet ? [] : payload.PurgeSequenceIds ?? [],
            CapturedSchema = inChangeSet && payload.Deferred ? SchemaMetaStore.WithoutHistory(table) : null,
        };
    }

    /// <summary>
    /// Records each of <paramref name="candidates"/> whose table the apply removed. A refused or failed apply
    /// leaves the table in the schema and records nothing.
    /// </summary>
    internal static void RecordIfDropped(DatabaseDescriptor database, IReadOnlyList<DroppedTableIntent>? candidates)
    {
        if (candidates is null)
            return;

        foreach (DroppedTableIntent candidate in candidates)
        {
            if (SchemaDeltaApplier.FindRelationById(database.Schema, candidate.TableId) is null)
                database.AddDroppedTable(candidate);
        }
    }

    /// <summary>
    /// Stages every drop this node holds and has not checkpointed, in <paramref name="tx"/>, and returns the
    /// intents it handled, for the caller to complete after the commit, and whether it staged a purge record.
    /// An intent of <paramref name="handledEntry"/> itself, a drop or a publish, is returned without staging:
    /// the caller staged that entry already.
    /// </summary>
    internal static async Task<(IReadOnlyList<DroppedTableIntent> Handled, bool StagedPurge)> PersistAsync(
        DatabaseDescriptor database, KvTransaction tx, SchemaChangeLogEntry? handledEntry)
    {
        DroppedTableIntent[] pending = database.PendingDroppedTables();
        if (pending.Length == 0)
            return ([], false);

        // The latest intent of each table id is the one that describes its last drop.
        Dictionary<string, DroppedTableIntent> latest = new(StringComparer.Ordinal);
        foreach (DroppedTableIntent intent in pending)
        {
            if (!latest.TryGetValue(intent.TableId, out DroppedTableIntent? seen) || seen.ToVersion < intent.ToVersion)
                latest[intent.TableId] = intent;
        }

        bool stagedPurge = false;

        foreach (DroppedTableIntent intent in latest.Values)
        {
            if (handledEntry is { Op: SchemaOp.DropTable or SchemaOp.PublishChangeSet } && handledEntry.ToVersion == intent.ToVersion)
            {
                stagedPurge |= intent.Purge is not null;
                continue;
            }

            if (SchemaDeltaApplier.FindRelationById(database.Schema, intent.TableId) is not null)
                continue;

            if (!await TableKeyExistsAsync(database, intent.TableId).ConfigureAwait(false))
                continue;

            await SchemaMetaStore.StageDroppedTableAsync(
                database, intent.TableId, tx,
                deferred: intent.Deferred,
                formerName: intent.TableName,
                droppedAt: intent.DroppedAt,
                capturedSchema: intent.CapturedSchema,
                purge: intent.Purge,
                sequenceIds: intent.SequenceIds).ConfigureAwait(false);

            stagedPurge |= intent.Purge is not null;
        }

        return (pending, stagedPurge);
    }

    /// <summary>True when the meta key of <paramref name="tableId"/> is on disk; a plain read of the latest committed value.</summary>
    private static async Task<bool> TableKeyExistsAsync(DatabaseDescriptor database, string tableId)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await database.Kahuna.Kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, MetaKeys.TableKey(database.Id, tableId), -1, HLCTimestamp.Zero,
            KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(type);

        return type == KeyValueResponseType.Get && entry?.Value is { Length: > 0 };
    }
}
