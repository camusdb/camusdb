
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
/// Reads and writes the orphan record of a deferred-dropped relation. The record is what keeps a
/// detached table's data reclaimable by the garbage collector and re-attachable by a relink: once
/// the table is gone from the schema, this record is the only thing that still names its key-space.
///
/// <para>Writing an orphan record is not done here — it happens inside
/// <see cref="SchemaMetaStore.PersistDroppedTableAsync"/>, in the same transaction that deletes the
/// table's meta key, so a crash can never detach a table without leaving its recovery record.
/// This class covers the read and the delete halves.</para>
///
/// <para>The reads are lock-free point reads at a zero snapshot. They see the last committed value,
/// which is what a reclaim or relink decision needs, and they never block a concurrent DDL.</para>
/// </summary>
internal static class OrphanTableStore
{
    /// <summary>
    /// Deletes a table orphan record within <paramref name="tx"/>. Called on relink (the table is being
    /// reattached) and by the GC after the table's data has been purged.
    /// </summary>
    internal static async Task DeleteTableOrphanAsync(DatabaseDescriptor database, string tableId, KvTransaction tx)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;
        await MetaKeyWriter.DeleteMetaKey(kahuna, tx, MetaKeys.OrphanKey(database.Id, tableId)).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads the orphan record for <paramref name="tableId"/>, or <c>null</c> if none exists. Lock-free
    /// point read (zero-identity snapshot); used by relink and the GC to confirm the record before acting.
    /// </summary>
    internal static Task<OrphanTableRecord?> TryGetTableOrphanAsync(DatabaseDescriptor database, string tableId)
        => ReadOrphanAsync(database.Kahuna.Kahuna, MetaKeys.OrphanKey(database.Id, tableId));

    private static async Task<OrphanTableRecord?> ReadOrphanAsync(IKahuna kahuna, string key)
    {
        (KeyValueResponseType type, ReadOnlyKeyValueEntry? entry) = await kahuna.LocateAndTryGetValue(
            HLCTimestamp.Zero, key, -1,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None
        ).ConfigureAwait(false);
        KahunaRetryPolicy.ThrowIfReadRefused(type);

        if (type != KeyValueResponseType.Get || entry?.Value is null)
            return null;

        return MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.OrphanTableRecord);
    }

    /// <summary>
    /// Moves a record of retired contents out of <c>orphan:{tableId}</c> before a deferred drop writes the
    /// dropped table's record there, in the drop's transaction. Only a record that an older version wrote
    /// can be at that key: it used the retired storage id as its id, and on a first truncate that id is
    /// the relation's own id. The record goes to <see cref="OrphanTableRecord.RetiredContentsId"/> of that
    /// storage id with the same content, so its retention clock and any relink target stay.
    /// </summary>
    /// <remarks>
    /// The key is locked before it is read. A relink that writes its target into the record holds the
    /// same lock until its commit, so the move copies the record with the target, or the relink sees the
    /// dropped table's record and stops (<see cref="RelationCatalog.RecordRelinkTargetAsync"/>).
    /// </remarks>
    internal static async Task MoveRetiredContentsRecordAsync(IKahuna kahuna, KvTransaction tx, string dbId, string tableId)
    {
        string key = MetaKeys.OrphanKey(dbId, tableId);

        if (!await MetaKeyWriter.LockMetaKey(kahuna, tx, key).ConfigureAwait(false))
            return;

        if (await ReadOrphanAsync(kahuna, key).ConfigureAwait(false) is not { Kind: OrphanKind.RetiredContents } stored)
            return;

        // The old id is the storage id, so the key names the storage even if the field does not.
        stored.TableId = OrphanTableRecord.RetiredContentsId(tableId);

        await MetaKeyWriter.WriteMetaKey(
            kahuna, tx, MetaKeys.OrphanKey(dbId, stored.TableId),
            MetaJsonSerializer.Serialize(stored, MetaJsonContext.Default.OrphanTableRecord)).ConfigureAwait(false);
    }

    /// <summary>
    /// Locks the key of <paramref name="record"/> in <paramref name="tx"/> and reads it again. True when the
    /// key still holds the same retired contents, so the caller can write or delete it. False when
    /// <paramref name="tx"/> skips catalog writes, or when the record is gone or another record holds its
    /// key: a deferred drop of the source relation moved a record with an old key and wrote the dropped
    /// table's record there.
    /// </summary>
    internal static async Task<bool> LockSameRetiredContentsAsync(DatabaseDescriptor database, OrphanTableRecord record, KvTransaction tx)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;
        string key = MetaKeys.OrphanKey(database.Id, record.TableId);

        if (!await MetaKeyWriter.LockMetaKey(kahuna, tx, key).ConfigureAwait(false))
            return false;

        return OrphanTableRecord.IsSameRetiredContents(await ReadOrphanAsync(kahuna, key).ConfigureAwait(false), record);
    }

    /// <summary>
    /// Deletes the record of retired contents that a relink consumed, in <paramref name="tx"/>, when its
    /// key still holds those contents (<see cref="LockSameRetiredContentsAsync"/>). Otherwise it deletes
    /// nothing: a record that a drop moved carries the relink target, and the reclaim sweep deletes it
    /// once it sees the target live on that storage.
    /// </summary>
    internal static async Task DeleteRetiredContentsRecordAsync(DatabaseDescriptor database, OrphanTableRecord record, KvTransaction tx)
    {
        if (await LockSameRetiredContentsAsync(database, record, tx).ConfigureAwait(false))
            await MetaKeyWriter.DeleteMetaKey(database.Kahuna.Kahuna, tx, MetaKeys.OrphanKey(database.Id, record.TableId)).ConfigureAwait(false);
    }

    /// <summary>
    /// Scans the database meta bucket and returns every orphaned-table record. Backing store for
    /// <c>SHOW ORPHAN TABLES</c> and the GC reclamation sweep.
    /// </summary>
    internal static async Task<List<OrphanTableRecord>> LoadTableOrphansAsync(DatabaseDescriptor database)
    {
        IKahuna kahuna = database.Kahuna.Kahuna;
        string metaBucket = MetaKeys.MetaBucketPrefix(database.Id);
        string orphanPrefix = MetaKeys.OrphanKeyPrefix(database.Id);
        List<OrphanTableRecord> orphans = [];

        await foreach ((string key, ReadOnlyKeyValueEntry entry) in kahuna.LocateAndScanRange(
            HLCTimestamp.Zero, metaBucket, null, true, null, true, 512,
            HLCTimestamp.Zero, KeyValueDurability.Persistent, CancellationToken.None).ConfigureAwait(false))
        {
            if (!key.StartsWith(orphanPrefix, StringComparison.Ordinal) || entry.Value is null)
                continue;

            orphans.Add(MetaJsonSerializer.Deserialize(entry.Value, MetaJsonContext.Default.OrphanTableRecord));
        }

        return orphans;
    }
}
