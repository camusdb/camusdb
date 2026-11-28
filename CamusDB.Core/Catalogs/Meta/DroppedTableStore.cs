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
/// <para><b>Capture and persist run in different places.</b> <see cref="CaptureCandidate"/> and
/// <see cref="RecordIfDropped"/> run in the apply pipeline, under the schema lock, and write no KV: a write
/// from there re-enters the schema partition and deadlocks it. <see cref="PersistAsync"/> runs in every
/// checkpoint transaction this node writes: the checkpoint of a later entry, and the full checkpoint after
/// a WAL restore.</para>
///
/// <para><b>A drop is staged only while its table key is still on disk.</b> An absent key means a
/// checkpoint of the drop already committed, with its orphan or purge record, so writing the record again
/// could bring back an orphan record that a reclaim or a <c>RELINK</c> already used. A table that is live
/// again in this node's schema (a <c>RELINK</c> that kept its id) is never staged. Only the latest intent
/// of a table id is staged.</para>
/// </summary>
internal static class DroppedTableStore
{
    /// <summary>
    /// The intent a <c>DropTable</c> entry would record, read before the apply from the table it names; null
    /// for any other entry, and when the entry names no table with its expected id. Call it under the schema
    /// lock, immediately before the apply, and pass the result to <see cref="RecordIfDropped"/> after it.
    /// </summary>
    internal static DroppedTableIntent? CaptureCandidate(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        if (entry.Op != SchemaOp.DropTable)
            return null;

        SchemaDropTablePayload payload = SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry);

        if (!database.Schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) || table.Id is not { Length: > 0 } tableId)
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
            Purge = !payload.Deferred && payload.PurgeStorageId is { Length: > 0 } storageId
                ? DeferredPurgeRecord.ForDroppedTable(tableId, storageId, payload.PurgeIndexIds ?? [], payload.PurgeSequenceIds ?? [], entry.ToVersion)
                : null,
            SequenceIds = payload.PurgeSequenceIds ?? [],
        };
    }

    /// <summary>
    /// Records <paramref name="candidate"/> when the apply removed its table. A refused or failed apply leaves
    /// the table in the schema and records nothing.
    /// </summary>
    internal static void RecordIfDropped(DatabaseDescriptor database, DroppedTableIntent? candidate)
    {
        if (candidate is null || SchemaDeltaApplier.FindRelationById(database.Schema, candidate.TableId) is not null)
            return;

        database.AddDroppedTable(candidate);
    }

    /// <summary>
    /// Stages every drop this node holds and has not checkpointed, in <paramref name="tx"/>, and returns the
    /// intents it handled, for the caller to complete after the commit, and whether it staged a purge record.
    /// An intent of <paramref name="handledEntry"/> itself is returned without staging: the caller staged that
    /// entry already.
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
            if (handledEntry is { Op: SchemaOp.DropTable } && handledEntry.ToVersion == intent.ToVersion)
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
