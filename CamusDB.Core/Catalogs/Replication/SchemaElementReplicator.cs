
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.Catalogs.Replication;

/// <summary>
/// Proposes a change to one element of a relation — a column, an index, a constraint, a comment, a
/// settings block — and does not return until the cluster has applied it.
///
/// <para><b>Every method here follows the same three beats, and the order is the point:</b> take the
/// schema lock, build and validate the delta against the current version, <b>release the lock</b>,
/// and only then hand the entry to <see cref="SchemaChangePublisher"/>. Replication re-enters the
/// schema partition's apply pipeline, which yields on that same lock — proposing while holding it
/// deadlocks the partition. The lock covers the read-then-build window so the version the entry
/// claims to follow is still the live one; it must not cover the round-trip.</para>
///
/// <para><b>The delta is validated inside the lock, by dry-running it against a clone of the
/// schema.</b> A delta that cannot apply is rejected here, where the caller still gets an error,
/// rather than at apply time on every node, where a throw would wedge the serial pipeline for that
/// database.</para>
///
/// <para>The staged operations (<see cref="ReplicateAddColumnInStateAsync"/>,
/// <see cref="ReplicateAddIndexInStateAsync"/>, <see cref="ReplicateElementStateAsync"/>) exist so a
/// new element can be introduced through <c>Absent -> DeleteOnly -> WriteOnly -> Public</c> instead
/// of appearing everywhere at once. Backfilling the element's data happens between those states, in
/// committed steps the coordinator drives — never from here.</para>
/// </summary>
internal sealed class SchemaElementReplicator
{
    private readonly SchemaChangePublisher publisher;

    public SchemaElementReplicator(SchemaChangePublisher publisher)
    {
        // Captured, not read per call: a wrong construction order must fail at startup rather than
        // as a null reference in the middle of a DDL statement.
        ArgumentNullException.ThrowIfNull(publisher);

        this.publisher = publisher;
    }

    /// <summary>
    /// Replicates a completed index change through the schema log: the drop of an index, in both modes, and
    /// the AddIndex of an index that a transaction built over its own rows. Must be called AFTER the local
    /// work is done and <c>table.Schema.Indexes</c> reflects the final state.
    /// </summary>
    internal async Task ReplicateIndexChangeAsync(
        DatabaseDescriptor database,
        AlterIndexTicket ticket,
        TableDescriptor table,
        KvTransaction tx
    )
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = ticket.Operation is AlterIndexOperation.DropIndex or AlterIndexOperation.DropPrimaryKey
                ? SchemaChangeEntryFactory.DropIndexEntry(database, ticket, tx)
                : SchemaChangeEntryFactory.AddIndexEntry(database, ticket, table, tx);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes an <c>AddColumn</c> delta with <paramref name="initialState"/> and replicates
    /// it to all cluster nodes via the schema log.  Used by
    /// <see cref="SchemaChangeCoordinator"/> to begin a staged add sequence in
    /// <c>DeleteOnly</c> rather than jumping straight to <c>Public</c>. Valid in both modes: a standalone
    /// node is the only member of its own schema log.
    /// </summary>
    internal async Task ReplicateAddColumnInStateAsync(
        DatabaseDescriptor database,
        string tableName,
        ColumnInfo column,
        SchemaElementState initialState
    )
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.AddColumnInStateEntry(database, tableName, column, initialState);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a single <c>SetElementState</c> delta and replicates it to all cluster nodes
    /// via the schema log, then waits for every live node to ack the resulting version.
    /// Validates the state transition before proposing. Valid in both modes.
    /// </summary>
    internal async Task ReplicateElementStateAsync(
        DatabaseDescriptor database,
        string tableName,
        string elementName,
        SchemaElementState targetState,
        SchemaElementKind elementKind = SchemaElementKind.Column
    )
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.ElementStateEntry(database, tableName, elementName, targetState, elementKind);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes an <c>AddIndex</c> delta with <paramref name="initialState"/> and replicates
    /// it to all cluster nodes via the schema log. Used by <see cref="SchemaChangeCoordinator"/>
    /// to begin the staged add sequence in <c>DeleteOnly</c> rather than jumping straight to
    /// <c>Public</c>. Valid in both modes.
    /// </summary>
    internal async Task ReplicateAddIndexInStateAsync(
        DatabaseDescriptor database,
        string tableName,
        IndexBuildInfo indexBuildInfo,
        SchemaElementState initialState
    )
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.AddIndexInStateEntry(database, tableName, indexBuildInfo, initialState);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <c>DropIndex</c> delta and replicates it to all cluster nodes.
    /// Used to compensate a failed coordinator-driven add-index sequence: if the
    /// index was added in <c>DeleteOnly</c> or <c>WriteOnly</c> state but the sequence
    /// did not reach <c>Public</c>, this removes it cleanly on every node. No-op if the index is
    /// already absent (idempotent). Valid in both modes.
    /// </summary>
    internal async Task ReplicateDropIndexAsync(DatabaseDescriptor database, string tableName, string indexName)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.DropIndexByNameEntry(database, tableName, indexName);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes an <see cref="SchemaOp.AddForeignKey"/> delta for the table named
    /// <paramref name="tableName"/>, which must still have the id <paramref name="tableId"/>, and waits
    /// for the cluster to apply it. Valid in both modes: a standalone node is the only member of its own
    /// schema group. The dry run under the schema lock refuses a constraint that the live schema no
    /// longer allows, here, where the caller still gets the error.
    /// </summary>
    internal async Task ReplicateAddForeignKeyAsync(
        DatabaseDescriptor database,
        string tableName,
        string tableId,
        ForeignKeySchema foreignKey,
        string? claimedIndexId)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (!database.Schema.Tables.TryGetValue(tableName, out TableSchema? table)
                || !string.Equals(table.Id, tableId, StringComparison.Ordinal))
                throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{tableName}' does not exist");

            entry = SchemaChangeEntryFactory.AddForeignKeyEntry(database, table, foreignKey, claimedIndexId);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.CreateTrigger"/> delta for the table named
    /// <paramref name="tableName"/> and waits for the cluster to apply it. Valid in both modes. The
    /// checks run under the schema lock against the live schema, so the caller gets the error: the
    /// table still exists with the id the statement resolved, it is a plain table, and the name is free.
    /// The lock is released before the replication, which must never run under it.
    /// </summary>
    /// <param name="check">
    /// Runs under the schema lock with the live schema, after the table and name checks. The DDL repeats its
    /// <c>EXECUTE</c> check here, so a <c>REVOKE ... FROM PUBLIC</c> that applied while the statement compiled
    /// the body or waited for the leader refuses the trigger. It throws to refuse.
    /// </param>
    internal async Task ReplicateCreateTriggerAsync(
        DatabaseDescriptor database, string tableName, string tableId, TriggerDefinition trigger, Action<Schema>? check = null)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (!database.Schema.Tables.TryGetValue(tableName, out TableSchema? table)
                || !string.Equals(table.Id, tableId, StringComparison.Ordinal))
                throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{tableName}' does not exist");

            if (TriggerDeltaApplier.Find(table, trigger.Name) is not null)
                throw new CamusDBException(
                    CamusDBErrorCodes.TriggerAlreadyExists,
                    $"Table '{tableName}' already has a trigger named '{trigger.Name}'");

            check?.Invoke(database.Schema);

            entry = SchemaChangeEntryFactory.CreateTriggerEntry(database, table, trigger);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.DropTrigger"/> delta and waits for the cluster to apply it. A
    /// trigger the table does not have is refused here, under the schema lock, with
    /// <see cref="CamusDBErrorCodes.TriggerNotFound"/>.
    /// </summary>
    /// <param name="check">
    /// Runs under the schema lock with the table and the trigger record the delta removes, so a
    /// privilege decision that depends on the record (its owner) sees the record that is dropped, and
    /// not one that a concurrent <c>DROP TRIGGER</c> and <c>CREATE TRIGGER</c> of the same name put in
    /// its place. It throws to refuse.
    /// </param>
    internal async Task ReplicateDropTriggerAsync(
        DatabaseDescriptor database, string tableName, string triggerName, Action<TableSchema, TriggerDefinition>? check = null)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            if (!database.Schema.Tables.TryGetValue(tableName, out TableSchema? table))
                throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{tableName}' does not exist");

            if (TriggerDeltaApplier.Find(table, triggerName) is not { } trigger)
                throw new CamusDBException(
                    CamusDBErrorCodes.TriggerNotFound,
                    $"Table '{tableName}' has no trigger named '{triggerName}'");

            check?.Invoke(table, trigger);

            entry = SchemaChangeEntryFactory.DropTriggerEntry(database, table, triggerName);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <see cref="SchemaOp.SetTableSettings"/> delta and replicates it to all cluster nodes,
    /// so every node's in-memory <see cref="TableSchema.Settings"/> updates and the KV checkpoint is
    /// rewritten. Advances the database schema version (like check constraints) but not
    /// <see cref="TableSchema.Version"/> — settings do not affect row encoding.
    ///
    /// <para><b>Both modes use this path.</b> A standalone node is the only member of its own schema
    /// group, so proposing costs it a single-node commit and buys the same guarantees the cluster gets:
    /// the database schema version and the descriptor's head-version fence advance together, from the
    /// one place that advances them for every other schema operation. The earlier standalone shortcut
    /// wrote the table blob directly and left the version untouched, which made a background sweep that
    /// keys on the database schema version unable to notice a table's settings changing at all — TTL
    /// could be switched on and the sweep would never see it. Changing settings <em>is</em> a schema
    /// change; do not reintroduce a mode-specific path that pretends otherwise.</para>
    /// </summary>
    internal async Task ReplicateSetTableSettingsAsync(
        DatabaseDescriptor database,
        string tableName,
        IReadOnlyDictionary<string, string> settings,
        IReadOnlyCollection<string>? removedKeys = null)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.SetTableSettingsEntry(database, tableName, settings, removedKeys);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    internal async Task ReplicateSetCommentAsync(
        DatabaseDescriptor database,
        string tableName,
        CommentTarget target,
        string? elementName,
        string? comment)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.SetCommentEntry(database, tableName, target, elementName, comment);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes an <c>AddCheckConstraint</c> delta and replicates it to all cluster nodes, which enforce
    /// the constraint from their apply on. The proposer must already have validated the expression. It reads
    /// the existing rows afterwards (<see cref="SchemaChangeCoordinator.ValidateRowConstraintAsync"/>), so
    /// that no write can break the constraint behind the read. Valid in both modes.
    /// </summary>
    internal async Task ReplicateAddCheckConstraintAsync(
        DatabaseDescriptor database,
        string tableName,
        string constraintName,
        string expression,
        string[] referencedColumns)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.AddCheckConstraintEntry(database, tableName, constraintName, expression, referencedColumns);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <c>DropCheckConstraint</c> delta and replicates it to all cluster nodes.
    /// Idempotent: if the constraint is already absent, the delta is a no-op but still advances
    /// the schema version.
    /// Only valid when <c>isClusterMode</c>; standalone nodes apply the change directly.
    /// </summary>
    internal async Task ReplicateDropCheckConstraintAsync(
        DatabaseDescriptor database,
        string tableName,
        string constraintName)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.DropCheckConstraintEntry(database, tableName, constraintName);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <c>SetColumnStorage</c> delta and replicates it to all cluster nodes. The delta is
    /// validated against a clone of the schema under the schema lock first, so an unknown column or a
    /// type that cannot carry a strategy is refused before anything is proposed.
    /// Only valid when <c>isClusterMode</c>; standalone nodes apply the change directly.
    /// </summary>
    internal async Task ReplicateSetColumnStorageAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnName,
        ColumnStorageStrategy storage)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.SetColumnStorageEntry(database, tableName, columnName, storage);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <c>SetColumnUsing</c> delta, which sets or clears the <c>USING</c> expression of one column during a
    /// schema edition migration. In an edition block the delta joins the change set of the block. Valid in both modes.
    /// </summary>
    internal async Task ReplicateSetColumnUsingAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnId,
        ColumnUsingExpression? expression)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.SetColumnUsingEntry(database, tableName, columnId, expression);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }

    /// <summary>
    /// Proposes a <c>SetColumnNotNull</c> delta and replicates it to all cluster nodes.
    /// Idempotent: if the column's NOT NULL state already matches, the delta is a no-op but still
    /// advances the schema version.
    /// Valid in both modes. A standalone node uses it to set the flag; to clear it, the node changes the
    /// schema in place.
    /// </summary>
    internal async Task ReplicateSetColumnNotNullAsync(
        DatabaseDescriptor database,
        string tableName,
        string columnName,
        bool notNull,
        string? constraintName)
    {
        SchemaChangeLogEntry entry;

        await database.Schema.AcquireLockAsync().ConfigureAwait(false);
        try
        {
            entry = SchemaChangeEntryFactory.SetColumnNotNullEntry(database, tableName, columnName, notNull, constraintName);
            SchemaDeltaApplier.ValidateSchemaDelta(database, entry);
        }
        finally
        {
            database.Schema.ReleaseLock();
        }

        await publisher.ReplicateAndWaitLocalApplyAsync(database, entry).ConfigureAwait(false);
    }
}
