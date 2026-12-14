/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Editions;
using Kommander.Time;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Applies the edition deltas (<see cref="SchemaOp.BeginEdition"/>, <see cref="SchemaOp.SetEditionState"/>,
/// <see cref="SchemaOp.SetEditionDeadline"/>, <see cref="SchemaOp.RefusePreviousEdition"/>, <see cref="SchemaOp.ForgetEditions"/>), and records the deltas of a <c>BEGIN EDITION</c> block as the
/// migration of the new edition (<see cref="RecordBlockDelta"/>).
///
/// <para><b>Every change builds a new <see cref="SchemaEditions"/></b> and stores it in
/// <c>Schema.Editions</c> with one reference write. The apply runs under the schema lock, and a reader
/// without the lock sees the old object or the new one.</para>
///
/// <para><b>Each delta is safe to apply two times.</b> A re-delivered <c>BeginEdition</c> finds its record
/// and does nothing; a re-delivered state change finds the edition in its new state and does nothing. A
/// precondition that does not hold for any other reason refuses the delta with a
/// <see cref="SchemaDeltaRefusedException"/>, the same way on every node.</para>
///
/// <para><b>No clock.</b> Every time comes from the payload, which the proposer filled.</para>
/// </summary>
internal static class EditionDeltaApplier
{
    internal static bool IsEditionOp(SchemaOp op) =>
        op is SchemaOp.BeginEdition or SchemaOp.SetEditionState or SchemaOp.SetEditionDeadline or SchemaOp.RefusePreviousEdition
            or SchemaOp.ForgetEditions;

    /// <summary>
    /// Creates the edition in <see cref="EditionState.Starting"/> with an empty migration that records the
    /// deltas after it. Refused while another migration is live, and for a name the database used before.
    /// </summary>
    internal static void ApplyBeginEdition(Schema schema, SchemaBeginEditionPayload payload)
    {
        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;

        if (editions.Find(payload.Number) is { } existing)
        {
            if (EditionNames.Comparer.Equals(existing.Name, payload.Name))
                return;

            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"Edition number {payload.Number} is taken by edition '{existing.Name}'; retry BEGIN EDITION");
        }

        if (editions.Find(payload.Name) is { } named)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionAlreadyExists,
                $"Edition '{named.Name}' exists or existed in this database; an edition name is not used again");

        if (editions.Migrating is { } migrating)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionMigrationActive,
                $"Edition '{migrating.Name}' is {migrating.State}; complete or roll it back before BEGIN EDITION");

        if (editions.Current.Number != payload.ParentNumber)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"The current edition changed to '{editions.Current.Name}' while BEGIN EDITION ran; retry it");

        EditionRecord record = new()
        {
            Number = payload.Number,
            Name = payload.Name,
            State = EditionState.Starting,
            ParentNumber = payload.ParentNumber,
            CreatedAt = payload.CreatedAt,
            StateChangedAt = payload.CreatedAt,
            Deadline = payload.Deadline,
            Migration = new EditionMigration { Recording = true },
        };

        schema.Editions = editions.With(record);
    }

    /// <summary>
    /// Moves an edition, and optionally its parent, to new states. A re-delivered entry finds the edition in
    /// the new state and does nothing. An edition in a state other than the expected one refuses the delta.
    /// </summary>
    internal static void ApplySetEditionState(Schema schema, SchemaEditionStatePayload payload)
    {
        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;

        if (editions.Find(payload.Number) is not { } record)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionNotSelectable,
                $"Edition number {payload.Number} does not exist");

        // A step whose expected and new states are the same records an error, or clears it, and changes
        // nothing else.
        if (payload.ExpectedState == payload.State)
        {
            if (record.State != payload.State)
                throw new SchemaDeltaRefusedException(
                    CamusDBErrorCodes.ConcurrentSchemaChange,
                    $"Edition '{record.Name}' is {record.State}, not {payload.State}; the error was not recorded");

            if (!string.Equals(record.LastError, payload.Error, StringComparison.Ordinal))
                schema.Editions = editions.With(record.With(stateChangedAt: payload.At, lastError: payload.Error, clearError: payload.Error is null));

            return;
        }

        if (record.State == payload.State && !(payload.EndsBlock && record.Migration is { Recording: true }))
            return;

        if (record.State != payload.ExpectedState)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"Edition '{record.Name}' is {record.State}, not {payload.ExpectedState}; the step changed nothing");

        EditionMigration? migration = record.Migration;

        if (payload.EndsBlock && migration is not null)
            migration = new EditionMigration
            {
                Recording = false,
                IntroducedIds = migration.IntroducedIds,
                RenamedRelations = migration.RenamedRelations,
                RenamedColumns = migration.RenamedColumns,
                IntroducedColumns = migration.IntroducedColumns,
                RenamedIndexes = migration.RenamedIndexes,
            };

        EditionRecord changed = record.With(
            state: payload.State,
            stateChangedAt: payload.At,
            lastError: payload.Error,
            clearError: payload.Error is null,
            migration: migration,
            clearMigration: payload.ClearsMigration);

        SchemaEditions next = editions.With(changed);

        if (payload.ParentState is { } parentState && record.ParentNumber is { } parentNumber && next.Find(parentNumber) is { } parent
            && parent.State != parentState)
            next = next.With(parent.With(state: parentState, stateChangedAt: payload.At));

        schema.Editions = next;
    }

    /// <summary>
    /// Sets or clears the deadline of an edition. Only an edition whose migration is live has one. A new deadline
    /// takes back a refusal of the previous edition (<see cref="EditionRecord.PreviousRefusedAt"/>): the previous
    /// edition takes requests again until the new deadline passes.
    /// </summary>
    internal static void ApplySetEditionDeadline(Schema schema, SchemaEditionDeadlinePayload payload)
    {
        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;

        if (editions.Find(payload.Number) is not { } record)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionNotSelectable,
                $"Edition number {payload.Number} does not exist");

        if (record.Deadline == payload.Deadline)
            return;

        if (record.State is not (EditionState.Starting or EditionState.Active))
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionNotSelectable,
                $"Edition '{record.Name}' is {record.State}; only an edition that is starting or active has a deadline");

        schema.Editions = editions.With(record.With(deadline: payload.Deadline, previousRefusedAt: HLCTimestamp.Zero));
    }

    /// <summary>
    /// Closes the previous edition to requests because the deadline of <paramref name="payload"/> passed. Applies
    /// only while the edition is active and its deadline is the one the proposer read: a new deadline or a
    /// lifecycle step that applied first makes the proposal stale, and every node refuses it in the same way. A
    /// re-delivered entry finds the refusal recorded and does nothing.
    /// </summary>
    internal static void ApplyRefusePreviousEdition(Schema schema, SchemaEditionRefusalPayload payload)
    {
        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;

        if (editions.Find(payload.Number) is not { } record)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.EditionNotSelectable,
                $"Edition number {payload.Number} does not exist");

        if (record.Deadline != payload.Deadline || payload.Deadline.IsNull())
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"The deadline of edition '{record.Name}' changed; the previous edition keeps taking requests");

        if (!record.PreviousRefusedAt.IsNull())
            return;

        if (record.State != EditionState.Active)
            throw new SchemaDeltaRefusedException(
                CamusDBErrorCodes.ConcurrentSchemaChange,
                $"Edition '{record.Name}' is {record.State}, not Active; its deadline closes nothing");

        schema.Editions = editions.With(record.With(previousRefusedAt: payload.At));
    }

    /// <summary>
    /// Marks each finished edition of <paramref name="payload"/> as forgotten. A number with no record, a record that
    /// is forgotten already, and a record that is not finished are skipped: a finished state never changes, so the
    /// skip is the same on every node, and a delta applied two times changes nothing the second time. The records
    /// change in one pass and publish one snapshot, so a delta that forgets many editions costs one copy of the list.
    /// </summary>
    internal static void ApplyForgetEditions(Schema schema, SchemaEditionForgetPayload payload)
    {
        SchemaEditions editions = schema.Editions ?? SchemaEditions.Baseline;
        HashSet<long> numbers = [.. payload.Numbers];

        List<EditionRecord>? records = null;
        for (int i = 0; i < editions.Records.Count; i++)
        {
            EditionRecord record = editions.Records[i];
            if (!numbers.Contains(record.Number) || record is not { Forgotten: false, State: EditionState.Retired or EditionState.RolledBack })
                continue;

            records ??= [.. editions.Records];
            records[i] = record.With(forgotten: true, clearError: true);
        }

        if (records is not null)
            schema.Editions = new SchemaEditions(records);
    }

    /// <summary>
    /// The numbers of the edition records that the checkpoint of <paramref name="entry"/> writes: the edition
    /// the delta names, and its parent. For <see cref="SchemaOp.ForgetEditions"/>, each forgotten edition.
    /// </summary>
    internal static IEnumerable<long> RecordsWrittenBy(Schema schema, SchemaChangeLogEntry entry)
    {
        if (entry.Op == SchemaOp.ForgetEditions)
            return entry.GetPayload<SchemaEditionForgetPayload>().Numbers;

        long number = entry.Op switch
        {
            SchemaOp.BeginEdition => entry.GetPayload<SchemaBeginEditionPayload>().Number,
            SchemaOp.SetEditionState => entry.GetPayload<SchemaEditionStatePayload>().Number,
            SchemaOp.RefusePreviousEdition => entry.GetPayload<SchemaEditionRefusalPayload>().Number,
            _ => entry.GetPayload<SchemaEditionDeadlinePayload>().Number,
        };

        if (schema.Editions?.Find(number)?.ParentNumber is { } parent)
            return [number, parent];

        return [number];
    }

    /// <summary>
    /// True when <paramref name="entry"/> is applied in <paramref name="schema"/>: the publisher asks this
    /// after a wait for the local apply, so the answer must hold for a re-delivered entry too.
    /// </summary>
    internal static bool WasApplied(Schema schema, SchemaChangeLogEntry entry)
    {
        SchemaEditions? editions = schema.Editions;

        switch (entry.Op)
        {
            case SchemaOp.BeginEdition:
            {
                SchemaBeginEditionPayload payload = entry.GetPayload<SchemaBeginEditionPayload>();
                return editions?.Find(payload.Number) is { } record && EditionNames.Comparer.Equals(record.Name, payload.Name);
            }
            case SchemaOp.SetEditionState:
            {
                SchemaEditionStatePayload payload = entry.GetPayload<SchemaEditionStatePayload>();
                return (editions ?? SchemaEditions.Baseline).Find(payload.Number) is { } record
                    && record.State == payload.State
                    && (!payload.EndsBlock || record.Migration is not { Recording: true })
                    && (payload.ExpectedState != payload.State || string.Equals(record.LastError, payload.Error, StringComparison.Ordinal));
            }
            case SchemaOp.SetEditionDeadline:
            {
                SchemaEditionDeadlinePayload payload = entry.GetPayload<SchemaEditionDeadlinePayload>();
                return (editions ?? SchemaEditions.Baseline).Find(payload.Number) is { } record && record.Deadline == payload.Deadline;
            }
            case SchemaOp.RefusePreviousEdition:
            {
                SchemaEditionRefusalPayload payload = entry.GetPayload<SchemaEditionRefusalPayload>();
                return (editions ?? SchemaEditions.Baseline).Find(payload.Number) is { } record
                    && record.Deadline == payload.Deadline
                    && !record.PreviousRefusedAt.IsNull();
            }
            case SchemaOp.ForgetEditions:
            {
                // A record that the apply skipped stays as it was, so only a finished record that is not forgotten
                // shows that the delta did not apply.
                SchemaEditionForgetPayload payload = entry.GetPayload<SchemaEditionForgetPayload>();
                foreach (long number in payload.Numbers)
                {
                    if ((editions ?? SchemaEditions.Baseline).Find(number) is { Forgotten: false, State: EditionState.Retired or EditionState.RolledBack })
                        return false;
                }

                return true;
            }
            default:
                return false;
        }
    }

    /// <summary>
    /// Records a delta of a <c>BEGIN EDITION</c> block in the migration of the new edition. Called after every
    /// applied delta; does nothing unless the migration records. Runs under the schema lock, after the delta
    /// changed the maps.
    ///
    /// <list type="bullet">
    /// <item>A create adds the new relation to the introduced ids.</item>
    /// <item>A rename of a relation or a column that the migration did not create keeps its first name, the
    /// name in the previous edition. A second rename keeps the first record. A rename back to that name
    /// removes the record.</item>
    /// <item>A drop in a block is a rename to a hidden name (<see cref="EditionNames.RetiredName"/>), so it is
    /// recorded as a rename. A drop of a column is the same (<see cref="EditionNames.RetiredColumnName"/>).</item>
    /// <item>A column that becomes readable on a table that the migration did not create is an added column.
    /// On a table of both editions ADD COLUMN stages the column on the shared table during the statement, and
    /// the change set holds only the step that makes it readable; on a table with no row it can also be one
    /// add delta. A rename of such a column records nothing: the previous edition has no name for it.</item>
    /// <item>A rename of an index of a table that the migration did not create keeps the first name of the index,
    /// as for a column. <c>ALTER COLUMN … TYPE</c> renames the indexes of the column it changes this way.</item>
    /// </list>
    /// </summary>
    internal static void RecordBlockDelta(Schema schema, SchemaChangeLogEntry entry)
    {
        if (schema.Editions is not { Migrating: { Migration.Recording: true } record } editions)
            return;

        if (IsEditionOp(entry.Op))
            return;

        EditionMigration migration = record.Migration!;
        EditionMigration? next = null;

        switch (entry.Op)
        {
            case SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView:
            {
                string name = entry.GetPayload<SchemaCreateTablePayload>().TableName;
                if (schema.Tables.TryGetValue(name, out TableSchema? created) && created.Id is { } id)
                    next = WithIntroduced(migration, id);
                break;
            }
            case SchemaOp.CreateView:
            {
                string name = entry.GetPayload<SchemaViewPayload>().ViewName;
                if (schema.Views.TryGetValue(name, out ViewSchema? created) && created.Id is { } id)
                    next = WithIntroduced(migration, id);
                break;
            }
            case SchemaOp.CreateSequence:
            {
                string name = entry.GetPayload<SchemaSequencePayload>().SequenceName;
                if (schema.Sequences.TryGetValue(name, out SequenceSchema? created) && created.Id is { } id)
                    next = WithIntroduced(migration, id);
                break;
            }
            case SchemaOp.RenameTable:
            {
                SchemaRenamePayload payload = entry.GetPayload<SchemaRenamePayload>();
                if (schema.Tables.TryGetValue(payload.NewName, out TableSchema? renamed) && renamed.Id is { } id)
                    next = WithRenamedRelation(migration, editions, EditionRelationKind.Table, id, payload.TableName, payload.NewName);
                break;
            }
            case SchemaOp.RenameView:
            {
                SchemaRenamePayload payload = entry.GetPayload<SchemaRenamePayload>();
                if (schema.Views.TryGetValue(payload.NewName, out ViewSchema? renamed) && renamed.Id is { } id)
                    next = WithRenamedRelation(migration, editions, EditionRelationKind.View, id, payload.TableName, payload.NewName);
                break;
            }
            case SchemaOp.RenameSequence:
            {
                SchemaRenamePayload payload = entry.GetPayload<SchemaRenamePayload>();
                if (schema.Sequences.TryGetValue(payload.NewName, out SequenceSchema? renamed) && renamed.Id is { } id)
                    next = WithRenamedRelation(migration, editions, EditionRelationKind.Sequence, id, payload.TableName, payload.NewName);
                break;
            }
            case SchemaOp.RenameColumn:
            {
                SchemaRenamePayload payload = entry.GetPayload<SchemaRenamePayload>();
                if (schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) && table.Id is { } tableId
                    && !editions.IsIntroduced(tableId)
                    && table.Columns?.Find(c => string.Equals(c.Name, payload.NewName, StringComparison.OrdinalIgnoreCase)) is { } column
                    && !IsIntroducedColumn(migration, tableId, column.Id))
                    next = WithRenamedColumn(migration, tableId, column.Id, payload.ElementName ?? "", payload.NewName);
                break;
            }
            case SchemaOp.RenameIndex:
            {
                SchemaRenamePayload payload = entry.GetPayload<SchemaRenamePayload>();
                if (schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) && table.Id is { } tableId
                    && !editions.IsIntroduced(tableId)
                    && table.Indexes?.Find(i => string.Equals(i.Name, payload.NewName, StringComparison.OrdinalIgnoreCase)) is { Id: { } indexId })
                    next = WithRenamedIndex(migration, tableId, indexId, payload.ElementName ?? "", payload.NewName);
                break;
            }
            case SchemaOp.AddColumn:
            {
                SchemaAlterColumnPayload payload = entry.GetPayload<SchemaAlterColumnPayload>();
                next = AddedColumn(schema, editions, migration, payload.TableName, payload.Column.Name);
                break;
            }
            case SchemaOp.SetElementState:
            {
                SchemaElementStatePayload payload = entry.GetPayload<SchemaElementStatePayload>();
                if (payload is { ElementKind: SchemaElementKind.Column, State: SchemaElementState.Public })
                    next = AddedColumn(schema, editions, migration, payload.TableName, payload.ElementName);
                break;
            }
        }

        if (next is not null)
            schema.Editions = editions.With(record.With(migration: next));
    }

    /// <summary>
    /// The migration with the public column <paramref name="columnName"/> of <paramref name="tableName"/> added
    /// to <see cref="EditionMigration.IntroducedColumns"/>, or null when there is nothing to record: the table
    /// is new in the migration, the column is not public yet, or the column is listed already. A hidden name
    /// counts: <c>ALTER COLUMN … TYPE</c> adds its new column under a hidden name and renames it later in the
    /// block.
    /// </summary>
    private static EditionMigration? AddedColumn(Schema schema, SchemaEditions editions, EditionMigration migration, string tableName, string columnName)
    {
        if (!schema.Tables.TryGetValue(tableName, out TableSchema? table) || table.Id is not { } tableId || editions.IsIntroduced(tableId))
            return null;

        if (table.Columns?.Find(c => string.Equals(c.Name, columnName, StringComparison.OrdinalIgnoreCase)) is not { } column
            || column.State != SchemaElementState.Public
            || IsIntroducedColumn(migration, tableId, column.Id))
            return null;

        return new EditionMigration
        {
            Recording = migration.Recording,
            IntroducedIds = migration.IntroducedIds,
            RenamedRelations = migration.RenamedRelations,
            RenamedColumns = migration.RenamedColumns,
            IntroducedColumns = [.. migration.IntroducedColumns, new EditionIntroducedColumn { TableId = tableId, ColumnId = column.Id }],
            RenamedIndexes = migration.RenamedIndexes,
        };
    }

    private static bool IsIntroducedColumn(EditionMigration migration, string tableId, string columnId) =>
        migration.IntroducedColumns.Exists(c =>
            string.Equals(c.TableId, tableId, StringComparison.Ordinal) && string.Equals(c.ColumnId, columnId, StringComparison.Ordinal));

    private static EditionMigration WithIntroduced(EditionMigration migration, string id)
    {
        if (migration.IntroducedIds.Contains(id))
            return migration;

        return new EditionMigration
        {
            Recording = migration.Recording,
            IntroducedIds = [.. migration.IntroducedIds, id],
            RenamedRelations = migration.RenamedRelations,
            RenamedColumns = migration.RenamedColumns,
            IntroducedColumns = migration.IntroducedColumns,
            RenamedIndexes = migration.RenamedIndexes,
        };
    }

    private static EditionMigration? WithRenamedRelation(
        EditionMigration migration, SchemaEditions editions, EditionRelationKind kind, string id, string oldName, string newName)
    {
        // A relation the block created has no name in the previous edition.
        if (editions.IsIntroduced(id))
            return null;

        int index = migration.RenamedRelations.FindIndex(r => string.Equals(r.Id, id, StringComparison.Ordinal));

        if (index >= 0)
        {
            // Renamed back to its previous name, in the same spelling: the relation is as it was.
            if (!string.Equals(migration.RenamedRelations[index].PreviousName, newName, StringComparison.Ordinal))
                return null;

            List<EditionRenamedRelation> without = [.. migration.RenamedRelations];
            without.RemoveAt(index);
            return Copy(migration, renamedRelations: without);
        }

        return Copy(migration, renamedRelations: [.. migration.RenamedRelations, new EditionRenamedRelation { Kind = kind, Id = id, PreviousName = oldName }]);
    }

    private static EditionMigration? WithRenamedColumn(EditionMigration migration, string tableId, string columnId, string oldName, string newName)
    {
        int index = migration.RenamedColumns.FindIndex(c =>
            string.Equals(c.TableId, tableId, StringComparison.Ordinal) && string.Equals(c.ColumnId, columnId, StringComparison.Ordinal));

        if (index >= 0)
        {
            if (!string.Equals(migration.RenamedColumns[index].PreviousName, newName, StringComparison.Ordinal))
                return null;

            List<EditionRenamedColumn> without = [.. migration.RenamedColumns];
            without.RemoveAt(index);
            return Copy(migration, renamedColumns: without);
        }

        return Copy(migration, renamedColumns: [.. migration.RenamedColumns, new EditionRenamedColumn { TableId = tableId, ColumnId = columnId, PreviousName = oldName }]);
    }

    private static EditionMigration? WithRenamedIndex(EditionMigration migration, string tableId, string indexId, string oldName, string newName)
    {
        int index = migration.RenamedIndexes.FindIndex(i =>
            string.Equals(i.TableId, tableId, StringComparison.Ordinal) && string.Equals(i.IndexId, indexId, StringComparison.Ordinal));

        if (index >= 0)
        {
            if (!string.Equals(migration.RenamedIndexes[index].PreviousName, newName, StringComparison.Ordinal))
                return null;

            List<EditionRenamedIndex> without = [.. migration.RenamedIndexes];
            without.RemoveAt(index);
            return Copy(migration, renamedIndexes: without);
        }

        return Copy(migration, renamedIndexes: [.. migration.RenamedIndexes, new EditionRenamedIndex { TableId = tableId, IndexId = indexId, PreviousName = oldName }]);
    }

    private static EditionMigration Copy(
        EditionMigration migration,
        List<EditionRenamedRelation>? renamedRelations = null,
        List<EditionRenamedColumn>? renamedColumns = null,
        List<EditionRenamedIndex>? renamedIndexes = null) => new()
    {
        Recording = migration.Recording,
        IntroducedIds = migration.IntroducedIds,
        RenamedRelations = renamedRelations ?? migration.RenamedRelations,
        RenamedColumns = renamedColumns ?? migration.RenamedColumns,
        IntroducedColumns = migration.IntroducedColumns,
        RenamedIndexes = renamedIndexes ?? migration.RenamedIndexes,
    };

    /// <summary>
    /// Refuses an ordinary schema change of a relation that the active migration renamed or dropped, or whose
    /// columns it renamed.
    /// The change would apply to both editions, and the previous edition of the relation would no longer
    /// match what its clients read. Also refuses a create or a rename that takes a name the migration
    /// changed: the previous edition still answers to that name, and would hold two relations of one name.
    /// Checked only while the new edition is <see cref="EditionState.Active"/>: the lifecycle job moves the
    /// edition to <see cref="EditionState.Completing"/> or <see cref="EditionState.RollingBack"/> before it
    /// proposes its own renames and drops, and the DDL dispatcher refuses user statements in those states.
    /// </summary>
    internal static void RequireNotTouchedByActiveMigration(Schema schema, SchemaChangeLogEntry entry)
    {
        if (schema.Editions is not { Migrating: { State: EditionState.Active } migrating, Migration: { } migration } editions)
            return;

        if (TakenName(entry) is { } taken)
        {
            foreach (EditionRenamedRelation previous in migration.RenamedRelations)
            {
                if (string.Equals(previous.PreviousName, taken, StringComparison.OrdinalIgnoreCase))
                    throw new SchemaDeltaRefusedException(
                        CamusDBErrorCodes.TableAlreadyExists,
                        $"Relation '{taken}' exists in edition '{editions.Previous?.Name}', which stays in use while edition " +
                        $"'{migrating.Name}' is active; complete or roll back the edition first");
            }
        }

        // Steps of work that started before the change, which change no name and no column that a client
        // reads: the cut of a TRUNCATE, the refresh of a materialized view, a state step of an index build.
        if (entry.Op is SchemaOp.TruncateTable or SchemaOp.SetMaterializedViewState or SchemaOp.SetElementState
            || IsEditionOp(entry.Op) || ChangeSetDeltaApplier.IsChangeSetOp(entry.Op))
            return;

        string? target = TargetRelationId(schema, entry);

        // A definition that a relation of the migration does not own must survive both outcomes of the migration.
        if (target is null || !editions.IsIntroduced(target))
            RequireNoReferenceToIntroduced(schema, editions, migrating, entry);

        // A relation that the migration created is visible in the new edition only, so a change of it
        // cannot change what a client of the previous edition reads.
        if (target is not { } id || editions.IsIntroduced(id) || !editions.Touches(id))
            return;

        throw new SchemaDeltaRefusedException(
            CamusDBErrorCodes.EditionMigrationActive,
            $"The relation is part of the migration of edition '{migrating.Name}'; complete or roll back the edition before you change it again");
    }

    /// <summary>
    /// Refuses an ordinary delta that makes a definition read a relation or a column that the active migration
    /// created: a view or a materialized view that reads it, a foreign key that references it, or a column default
    /// that draws from its sequence. The rollback of the migration drops what it created, and the definition would
    /// then read an object that no longer exists: a view fails at its next read, a default at the next insert, and
    /// a foreign key stops the rollback itself. A delta on a relation that the migration created is not checked:
    /// the rollback drops that relation too. Runs in log order on every node, as the rest of this guard.
    /// </summary>
    private static void RequireNoReferenceToIntroduced(Schema schema, SchemaEditions editions, EditionRecord migrating, SchemaChangeLogEntry entry)
    {
        switch (entry.Op)
        {
            case SchemaOp.CreateTable:
            case SchemaOp.CreatePopulatedMaterializedView:
            {
                SchemaCreateTablePayload payload = entry.GetPayload<SchemaCreateTablePayload>();

                foreach (ForeignKeySchema foreignKey in payload.ForeignKeys ?? [])
                    RequireNotIntroduced(schema, editions, migrating, foreignKey.ReferencedTableId, foreignKey.ReferencedColumnIds, $"foreign key '{foreignKey.Name}'");

                foreach (SchemaColumnPayload column in payload.Columns)
                    RequireSequenceNotIntroduced(schema, editions, migrating, column.DefaultSequenceId, $"default of column '{column.Name}'");

                RequireViewNotReadingIntroduced(schema, editions, migrating, payload.ViewDefinition, $"materialized view '{payload.TableName}'");
                return;
            }

            case SchemaOp.CreateView:
            case SchemaOp.ReplaceView:
            {
                SchemaViewPayload payload = entry.GetPayload<SchemaViewPayload>();
                RequireViewNotReadingIntroduced(schema, editions, migrating, payload.Definition, $"view '{payload.ViewName}'");
                return;
            }

            case SchemaOp.AddForeignKey:
            {
                if (entry.GetPayload<SchemaAddForeignKeyPayload>().ForeignKey is { } foreignKey)
                    RequireNotIntroduced(schema, editions, migrating, foreignKey.ReferencedTableId, foreignKey.ReferencedColumnIds, $"foreign key '{foreignKey.Name}'");
                return;
            }

            case SchemaOp.AddColumn:
            {
                SchemaColumnPayload? column = entry.GetPayload<SchemaAlterColumnPayload>().Column;
                RequireSequenceNotIntroduced(schema, editions, migrating, column?.DefaultSequenceId, $"default of column '{column?.Name}'");
                return;
            }
        }
    }

    private static void RequireViewNotReadingIntroduced(Schema schema, SchemaEditions editions, EditionRecord migrating, ViewDefinition? definition, string what)
    {
        if (definition is null)
            return;

        foreach (string id in definition.DependsOnTableIds ?? [])
            RequireNotIntroduced(schema, editions, migrating, id, columnIds: null, what);

        foreach (string id in definition.DependsOnViewIds ?? [])
            RequireNotIntroduced(schema, editions, migrating, id, columnIds: null, what);

        if (definition.DependsOnColumnIds is { Count: > 0 } columns)
        {
            foreach (string tableId in definition.DependsOnTableIds ?? [])
                RequireNotIntroduced(schema, editions, migrating, tableId, columns, what);
        }
    }

    private static void RequireSequenceNotIntroduced(Schema schema, SchemaEditions editions, EditionRecord migrating, string? sequenceId, string what)
    {
        if (sequenceId is not null && editions.IsIntroduced(sequenceId))
            throw ReferenceRefused(migrating, what, $"sequence '{NameOf(schema, sequenceId)}'");
    }

    /// <summary>
    /// Refuses a reference to the relation <paramref name="relationId"/> when the migration created it, and to each of
    /// <paramref name="columnIds"/> that the migration added to it. A column id of another table is ignored.
    /// </summary>
    private static void RequireNotIntroduced(
        Schema schema, SchemaEditions editions, EditionRecord migrating, string? relationId, IEnumerable<string>? columnIds, string what)
    {
        if (relationId is null)
            return;

        if (editions.IsIntroduced(relationId))
            throw ReferenceRefused(migrating, what, $"relation '{NameOf(schema, relationId)}'");

        if (columnIds is null || editions.IntroducedColumns(relationId) is not { } added)
            return;

        foreach (string columnId in columnIds)
        {
            if (!added.Contains(columnId))
                continue;

            string? columnName = FindTableById(schema, relationId)?.Columns?.Find(c => string.Equals(c.Id, columnId, StringComparison.Ordinal))?.Name;
            throw ReferenceRefused(migrating, what, $"column '{NameOf(schema, relationId)}.{columnName ?? columnId}'");
        }
    }

    private static SchemaDeltaRefusedException ReferenceRefused(EditionRecord migrating, string what, string target) => new(
        CamusDBErrorCodes.EditionMigrationActive,
        $"The {what} would read {target}, which edition '{migrating.Name}' created and its rollback drops; " +
        $"complete the edition first, or make the change inside the edition block");

    private static TableSchema? FindTableById(Schema schema, string id)
    {
        foreach (TableSchema table in schema.Tables.Values)
        {
            if (string.Equals(table.Id, id, StringComparison.Ordinal))
                return table;
        }

        return null;
    }

    /// <summary>The name of the relation <paramref name="id"/> in <paramref name="schema"/>, or the id.</summary>
    private static string NameOf(Schema schema, string id)
    {
        if (FindTableById(schema, id)?.Name is { } table)
            return table;

        foreach (ViewSchema view in schema.Views.Values)
        {
            if (string.Equals(view.Id, id, StringComparison.Ordinal))
                return view.Name ?? id;
        }

        foreach (SequenceSchema sequence in schema.Sequences.Values)
        {
            if (string.Equals(sequence.Id, id, StringComparison.Ordinal))
                return sequence.Name ?? id;
        }

        return id;
    }

    /// <summary>The relation name that a create or a rename takes, or null for another delta.</summary>
    private static string? TakenName(SchemaChangeLogEntry entry) => entry.Op switch
    {
        SchemaOp.CreateTable => entry.GetPayload<SchemaCreateTablePayload>().TableName,
        SchemaOp.CreateView => entry.GetPayload<SchemaViewPayload>().ViewName,
        SchemaOp.CreateSequence => entry.GetPayload<SchemaSequencePayload>().SequenceName,
        SchemaOp.RenameTable or SchemaOp.RenameView or SchemaOp.RenameSequence => entry.GetPayload<SchemaRenamePayload>().NewName,
        _ => null,
    };

    /// <summary>The id of the relation an ordinary delta changes, or null when it changes none or the relation is not found.</summary>
    internal static string? TargetRelationId(Schema schema, SchemaChangeLogEntry entry)
    {
        switch (entry.Op)
        {
            case SchemaOp.RenameView:
            case SchemaOp.DropView:
            case SchemaOp.ReplaceView:
            case SchemaOp.SetViewDefinition:
            {
                string? name = entry.Op switch
                {
                    SchemaOp.RenameView => entry.GetPayload<SchemaRenamePayload>().TableName,
                    SchemaOp.DropView => entry.GetPayload<SchemaDropViewPayload>().ViewName,
                    SchemaOp.ReplaceView => entry.GetPayload<SchemaViewPayload>().ViewName,
                    _ => entry.GetPayload<SchemaSetViewDefinitionPayload>().ViewName,
                };
                return name is not null && schema.Views.TryGetValue(name, out ViewSchema? view) ? view.Id : null;
            }
            case SchemaOp.RenameSequence:
            case SchemaOp.DropSequence:
            {
                string name = entry.Op == SchemaOp.RenameSequence
                    ? entry.GetPayload<SchemaRenamePayload>().TableName
                    : entry.GetPayload<SchemaDropSequencePayload>().SequenceName;
                return schema.Sequences.TryGetValue(name, out SequenceSchema? sequence) ? sequence.Id : null;
            }
            case SchemaOp.AlterSequence:
                return entry.GetPayload<SchemaAlterSequencePayload>().SequenceId;
        }

        if (ChangeSetDeltaApplier.TargetTableName(entry) is { } tableName && schema.Tables.TryGetValue(tableName, out TableSchema? table))
            return table.Id;

        return null;
    }
}
