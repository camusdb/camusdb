/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Statistics;
using CamusDB.Core.Transactions;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Removes one table from the schema through the replicated <c>DropTable</c> delta. No drop removes a row
/// or an index entry in the statement; the data stays on disk until a record that names it removes it.
///
/// <para><b>Three kinds of drop.</b> A deferred drop (a root database without <c>FORCE</c>) keeps the data
/// for a <c>RELINK</c>: the checkpoint of the delta writes the orphan record, and the orphan reclaimer
/// removes the data after the retention window. A drop without retention (<c>FORCE</c>, or any drop in a
/// branch database) outside a transaction puts the table's storage id and index ids in the delta, and the
/// checkpoint writes a <see cref="DeferredPurgeKind.TableData"/> purge record in the KV transaction that
/// deletes the table's meta key. The caller schedules that record on <see cref="DeferredPurgeRunner"/>,
/// which removes the data in bounded batches. Inside a transaction with a private schema the drop adds
/// the purge record to the change set, which commits with the transaction, so a ROLLBACK restores the
/// table with every row.</para>
///
/// <para><b>Why the data is not removed in the statement.</b> The delta and its checkpoint commit before
/// the caller's DDL transaction does. A delete of every row and index entry in that transaction made the
/// statement's time, memory and commit grow with the table, under a commit timeout sized for metadata.
/// When that commit failed, its rollback restored the data while the table stayed out of the schema of
/// every node, with no record on disk that named the data. Now the DDL transaction carries metadata only,
/// and the record is durable as soon as the table leaves the persisted schema.</para>
///
/// <para><b>What a statement that resolved the table before the drop sees.</b> The purge deletes with
/// autocommit tombstones at timestamps after the drop, and the store keeps the earlier versions, so a read
/// at a snapshot before the drop reads the rows as they were; a statement that opens the table after the
/// drop finds no table. A Serializable read-write scan locks the rows it read: the purge cannot delete
/// those, so it stops with its record kept, and a later run finishes it after the scan's transaction
/// ended. The logical per-row delete this path used to run in a root database gave a reader the same
/// answer, so the physical purge replaces it, as it already did for a drop inside a transaction. In a
/// branch database the purge removes the branch's own entries only: the inherited rows live under the
/// ancestors, and nothing reads them once the branch schema no longer names the table.</para>
///
/// <para><b>Nothing in memory changes before the delta is applied.</b> The in-memory schema, the cached
/// descriptor and the statistics entry are touched only after the delta commits, so a delta refused at
/// validation, at apply, or by a failed replication leaves the table as it was.</para>
/// </summary>
internal sealed class TableDropper
{
    private readonly CatalogsManager catalogs;

    private readonly StatisticsManager statistics;

    private readonly ILogger<ICamusDB> logger;

    private readonly DeferredPurgeRunner deferredPurges;

    public TableDropper(CatalogsManager catalogs, StatisticsManager statistics, ILogger<ICamusDB> logger, DeferredPurgeRunner deferredPurges)
    {
        this.catalogs = catalogs;
        this.statistics = statistics;
        this.logger = logger;
        this.deferredPurges = deferredPurges;
    }

    /// <summary>
    /// Test-only hook: awaited after the drop's rules ran under the DDL gate and before its delta is
    /// proposed. A test commits a conflicting schema change at that point, the way one from another node
    /// arrives, so the delta's validation refuses the drop. Null in production; a test clears it after use.
    /// </summary>
    internal Func<Task>? TestInterceptBeforeDelta { get; set; }

    /// <summary>The ids of the sequences that columns of <paramref name="tableId"/> own, read under the DDL gate.</summary>
    private static List<string> OwnedSequenceIds(DatabaseDescriptor database, string tableId)
    {
        List<string> owned = [];

        foreach (SequenceSchema sequence in database.Schema.Sequences.Values)
        {
            if (string.Equals(sequence.OwnedByTableId, tableId, StringComparison.Ordinal) && sequence.Id is { Length: > 0 } id)
                owned.Add(id);
        }

        return owned;
    }

    /// <summary>
    /// Drops <paramref name="table"/> inside <paramref name="tx"/>. The caller holds the DDL semaphore
    /// and has already run every rule that can refuse the drop; the delta's apply runs the rules that
    /// depend on other relations once more, in log order, and may still refuse. Up to that point this
    /// method has made no change outside the transaction.
    ///
    /// <para>The ticket's name must still name <paramref name="table"/> when this runs. A table dropped
    /// since the caller opened it is reported as <see cref="CamusDBErrorCodes.TableDoesntExist"/>, or
    /// answered false for <c>IF EXISTS</c>, and a name another relation took since then is reported as
    /// <see cref="CamusDBErrorCodes.ConcurrentSchemaChange"/>.</para>
    /// </summary>
    /// <param name="outcome">
    /// Filled as the drop goes, and read by the caller after the DDL transaction ended, also when its commit
    /// failed: outside a transaction the delta commits first, and once it applied the drop stands.
    /// </param>
    public async Task<bool> Drop(
        DatabaseDescriptor database,
        TableDescriptor table,
        DropTableTicket ticket,
        KvTransaction tx,
        TableDropOutcome outcome
    )
    {
        string tableId = table.Id;

        // The caller opened the table by name before it took the DDL gate, and a statement that held the gate
        // meanwhile can have dropped the table, or given its name or its id to another relation. A delta for
        // the stale table would then change nothing, and a purge started for it would remove the rows of the
        // renamed table or of the orphan a deferred drop kept. Checked under the gate, before any change.
        if (ticket.IfExists && !database.Schema.Tables.ContainsKey(ticket.TableName))
            return false;

        DDL.SchemaDdlService.RequireOpenedRelationIsCurrent(database, ticket.TableName, tableId);
        TableSchema current = database.Schema.Tables[ticket.TableName];

        // A table in a root database dropped without FORCE is retained as a recoverable orphan: its
        // rows, index entries, and schema-history keys are left on disk and the table id becomes
        // relinkable until the garbage collector reclaims it after the retention window. Tables in
        // branch databases (and any FORCE drop) have no retention — their rows live in ancestor
        // COW overlays whose recovery is out of scope.
        bool deferred = !ticket.Force && database.Ancestors.Count == 0;

        CamusDB.Core.Catalogs.Transactional.TransactionSchemaOverlay? overlay =
            CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database);

        DeferredPurgeRecord? purge = null;
        DroppedTableData? purgeData = null;

        if (!deferred)
        {
            // Every index the table has, by stable id, so the purge reaches each key space even after a
            // RENAME INDEX, and also in a branch database, which has no key-space catalog of its own for
            // a table it inherited. Read under the DDL gate, which index DDL also takes, so no index is
            // added meanwhile. Both lists, because the descriptor was opened before the gate and can miss
            // an index that a CREATE INDEX added while this statement waited, and the schema of a table
            // written before indexes moved into it can lack one the descriptor has. A GIN index's key
            // space goes with the ordered ones. An extra id costs one empty scan; a missing one leaks.
            List<string> indexIds = new(table.AllIndexes.Count);
            foreach (TableIndexSchema index in table.AllIndexes.Values)
                indexIds.Add(index.KvId);

            if (current.Indexes is { } schemaIndexes)
            {
                foreach (TableIndexSchema index in schemaIndexes)
                {
                    if (!indexIds.Contains(index.KvId))
                        indexIds.Add(index.KvId);
                }
            }

            // The storage of the live schema: a TRUNCATE while this statement waited for the gate moved the
            // table to a new storage generation, and the retired one has its own orphan record.
            string storageId = current.EffectiveStorageId;

            if (overlay is not null)
            {
                // Inside a transaction with a private schema the purge record commits with the
                // transaction and removes the data after the publish. Added before the delta, because
                // the private schema accepts a drop without retention only with its purge record.
                purge = overlay.AddDeferredPurge(DeferredPurgeKind.TableData, tableId, storageId, indexIds);
            }
            else
            {
                // Outside a transaction the checkpoint of the delta writes the record; see the class summary.
                // The delta also removes the sequences the table owns, so the record names their counters.
                purgeData = new DroppedTableData(storageId, indexIds, OwnedSequenceIds(database, tableId));
            }
        }

        // The replicated delta. It is the last step that can refuse the drop; once it returns the
        // table is gone from every node's schema and nothing below may fail the statement.
        try
        {
            if (TestInterceptBeforeDelta is { } beforeDelta)
                await beforeDelta().ConfigureAwait(false);

            DeferredPurgeRecord? checkpointed = await catalogs.DropTableSchema(
                database, ticket.TableName, tableId, tx, deferred, purgeData).ConfigureAwait(false);

            if (overlay is null)
            {
                outcome.SchemaDropped = true;
                outcome.SequencesDroppedWithTable = purgeData is not null;

                // Only a record that is on disk may start a purge: a checkpoint that failed every attempt
                // leaves the drop pending on this node, and the next checkpoint writes the record.
                if (!database.SchemaSubsystemDegraded && !database.HasPendingDroppedTable(tableId))
                    outcome.Purge = checkpointed;
            }
        }
        catch (Exception ex) when (overlay is null
            && ex is not CamusDBException { Code: CamusDBErrorCodes.TableDoesntExist or CamusDBErrorCodes.ConcurrentSchemaChange }
            && SchemaDeltaApplier.FindRelationById(database.Schema, tableId) is null)
        {
            // The table was here under the gate, so the delta applied on this node and the failure came after
            // it: the wait for the other nodes' acknowledgements. A refusal of the delta is not caught, because
            // nothing of this statement applied. The table is gone and the drop stands. The checkpoint, when
            // it committed, marked the purges due, so the sweep starts the purge; no record is handed to the
            // caller, because this path cannot tell whether the checkpoint committed.
            logger.LogWarning(ex, "DROP TABLE of '{TableName}' was applied, but a step after its schema change failed; the drop stands", ticket.TableName);

            outcome.SchemaDropped = true;
            outcome.SequencesDroppedWithTable = purgeData is not null;
        }
        catch
        {
            if (purge is not null)
                overlay!.RemoveDeferredPurge(purge);

            throw;
        }

        if (purge is not null)
        {
            DatabaseDescriptor shared = overlay!.Database;
            overlay.AddAfterPublish(() =>
            {
                deferredPurges.Schedule(shared, purge);
                return Task.CompletedTask;
            });
        }

        Log.LogTableRemovedFromDatabaseSchema(logger, ticket.TableName);

        // Statistics cleanup. Every path evicts the in-memory entry (otherwise it leaks for the process
        // lifetime, and a pending background flush could re-create the persisted blob after the drop).
        // The persisted blob stays: a RELINK of a deferred drop reloads it, and the orphan reclaimer or
        // the purge record of a drop without retention deletes it with the data.
        statistics.EvictTableStats(database, tableId);

        // In cluster mode delete all persisted coordinator job records for this table so a
        // subsequent leader-change resume cannot replay them against a new table that happens
        // to share the same name.
        //
        // Ordering: DROP TABLE is a replicated schema op serialized through the schema lock and
        // the single-schema-leader invariant. Any in-progress coordinator step for this table is
        // also serialized through that path, so the coordinator cannot be mid-step when we reach
        // here. We rely on that serialization rather than explicitly cancelling the in-memory job.
        //
        // Best-effort: a transient KV failure is logged and swallowed — a failed delete leaves an
        // orphan that will fail harmlessly on its first resume step because the table schema is
        // already gone. The resume-time table-id mismatch check is the structural backstop for
        // the aliasing hazard.
        try
        {
            await catalogs.DeleteCoordinatorJobsForTableAsync(database, tableId, tx, current).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Failed to clean up coordinator jobs for dropped table '{TableName}'", ticket.TableName);
        }

        try
        {
            await database.SystemSchemaSemaphore.WaitAsync().ConfigureAwait(false);

            if (database.SystemSchema.Tables.Remove(table.Id))
                Log.LogTableRemovedFromSystemSchema(logger, ticket.TableName);

            await catalogs.PersistMetaAsync(database, tx).ConfigureAwait(false);
        }
        finally
        {
            database.SystemSchemaSemaphore.Release();
        }

        database.TableDescriptors.TryRemove(ticket.TableName, out _);

        Log.LogTableDropped(logger, ticket.TableName);

        return true;
    }
}

/// <summary>
/// What <see cref="TableDropper.Drop"/> did, for its caller to read after the DDL transaction ended. Outside
/// a transaction the <c>DropTable</c> delta and its checkpoint commit before the DDL transaction does, so a
/// failure of that commit does not undo the drop: the caller reports the drop, drops the owned sequences
/// and schedules <see cref="Purge"/> all the same.
/// </summary>
internal sealed class TableDropOutcome
{
    /// <summary>
    /// True once the delta of a drop outside a transaction applied: the table is out of the schema of every
    /// node. Stays false inside a transaction with a private schema, where the transaction decides.
    /// </summary>
    public bool SchemaDropped { get; set; }

    /// <summary>
    /// The purge record the checkpoint of a drop without retention wrote, for the caller to schedule once
    /// the statement's other work is done. Null for a deferred drop and inside a transaction.
    /// </summary>
    public DeferredPurgeRecord? Purge { get; set; }

    /// <summary>
    /// True when the delta removed the table's owned sequences with it, a drop without retention outside a
    /// transaction; the caller then drops no sequence of its own.
    /// </summary>
    public bool SequencesDroppedWithTable { get; set; }
}
