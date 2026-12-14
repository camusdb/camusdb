
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Serializer;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Shared machinery for applying a committed <see cref="SchemaChangeLogEntry"/> to in-memory
/// schema: payload decoding, relation lookup by immutable id, the dry-run validator, and the
/// idempotency predicates that answer "has this delta already landed?".
///
/// <para><b>Nothing under <c>Catalogs.Apply</c> may touch KV.</b> Apply runs inside the schema
/// partition's commit pipeline on every node, and a KV write from there re-enters the same
/// partition and deadlocks it. That rule used to live in a doc comment; it is now structural —
/// no type in this namespace takes an <c>IKahuna</c> or a <c>KvTransaction</c> in any signature,
/// so the compiler refuses the mistake.</para>
///
/// <para><b>The idempotency predicates check structure, not the version counter.</b> A re-delivered
/// entry has to be recognised by what it did to the schema — is the column there, did the storage
/// id move — because several ops leave the version untouched. A truncate is the clearest case: it
/// does not move <c>TableSchema.Version</c>, so a version comparison would call an unrelated later
/// DDL "the same truncate". Only the storage id proves it.</para>
///
/// <para><b>A delta that cannot find its target is a no-op, never an error.</b> The apply pipeline
/// is serial and shared; an exception there wedges every subsequent delta for the database.</para>
/// </summary>
internal static class SchemaDeltaApplier
{
    /// <summary>
    /// Applies <paramref name="entry"/> to <paramref name="schema"/> without a database context. Valid
    /// for every op except <see cref="SchemaOp.RelinkTable"/>, which needs a database to configure the
    /// reattached table's history loader. Used by unit tests that exercise the pure apply logic on a bare
    /// schema.
    /// </summary>
    public static TableSchema? ApplySchemaDelta(Schema schema, SchemaChangeLogEntry entry)
    {
        if (entry.Op == SchemaOp.RelinkTable)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "RelinkTable requires a database context to apply; use the 3-argument overload.");

        return ApplySchemaDelta(schema, database: null!, entry);
    }

    /// <summary>
    /// Applies <paramref name="entry"/> to <paramref name="schema"/> (which is either the live
    /// <c>database.Schema</c> for a real apply, or a throwaway clone for dry-run validation).
    /// <paramref name="database"/> is used only by <see cref="SchemaOp.RelinkTable"/> to configure the
    /// reattached table's lazy history loader; it must not be treated as the mutation target.
    /// </summary>
    public static TableSchema? ApplySchemaDelta(Schema schema, DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        // A pending change set reserves the schema for its publish: any other delta is refused, in log
        // order on every node, so the publish applies onto the schema its pending entry dry-ran.
        if (schema.PendingChangeSet is { } pending && !ChangeSetDeltaApplier.IsChangeSetOp(entry.Op))
            throw ChangeSetDeltaApplier.RefuseWhilePending(pending, entry.Op);

        // A migration that is active owns the names and the columns it changed in both editions. One check
        // here covers a single statement, each delta of a change set, and a replay.
        if (schema.Editions?.Migration is not null)
            EditionDeltaApplier.RequireNotTouchedByActiveMigration(schema, entry);

        TableSchema? tableSchema = entry.Op switch
        {
            SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView
                => TableDeltaApplier.ApplyCreateTable(schema, SchemaDeltaApplier.DecodePayload<SchemaCreateTablePayload>(entry)),
            SchemaOp.RelinkTable => TableDeltaApplier.ApplyRelinkTable(schema, database, SchemaDeltaApplier.DecodePayload<SchemaRelinkTablePayload>(entry)),
            SchemaOp.DropTable => TableDeltaApplier.ApplyDropTable(schema, SchemaDeltaApplier.DecodePayload<SchemaDropTablePayload>(entry)),
            SchemaOp.AddColumn => ColumnDeltaApplier.ApplyAlterColumn(schema, SchemaDeltaApplier.DecodePayload<SchemaAlterColumnPayload>(entry), entry.Op),
            SchemaOp.DropColumn => ColumnDeltaApplier.ApplyAlterColumn(schema, SchemaDeltaApplier.DecodePayload<SchemaAlterColumnPayload>(entry), entry.Op),
            SchemaOp.SetElementState => ElementStateApplier.ApplyElementState(schema, SchemaDeltaApplier.DecodePayload<SchemaElementStatePayload>(entry)),
            SchemaOp.AddIndex => IndexDeltaApplier.ApplyAddIndex(schema, SchemaDeltaApplier.DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.DropIndex => IndexDeltaApplier.ApplyDropIndex(schema, SchemaDeltaApplier.DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.RenameTable => TableDeltaApplier.ApplyRenameTable(schema, SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry)),
            SchemaOp.RenameColumn => ColumnDeltaApplier.ApplyRenameColumn(schema, SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry)),
            SchemaOp.RenameIndex => IndexDeltaApplier.ApplyRenameIndex(schema, SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry)),
            SchemaOp.AddCheckConstraint => ConstraintDeltaApplier.ApplyAddCheckConstraint(schema, SchemaDeltaApplier.DecodePayload<SchemaCheckConstraintPayload>(entry)),
            SchemaOp.DropCheckConstraint => ConstraintDeltaApplier.ApplyDropCheckConstraint(schema, SchemaDeltaApplier.DecodePayload<SchemaCheckConstraintPayload>(entry)),
            SchemaOp.SetColumnNotNull => ConstraintDeltaApplier.ApplySetColumnNotNull(schema, SchemaDeltaApplier.DecodePayload<SchemaSetColumnNotNullPayload>(entry)),
            SchemaOp.SetColumnStorage => ConstraintDeltaApplier.ApplySetColumnStorage(schema, SchemaDeltaApplier.DecodePayload<SchemaSetColumnStoragePayload>(entry)),
            SchemaOp.SetColumnUsing => ColumnDeltaApplier.ApplySetColumnUsing(schema, SchemaDeltaApplier.DecodePayload<SchemaColumnUsingPayload>(entry)),
            SchemaOp.SetTableSettings => TableDeltaApplier.ApplySetTableSettings(schema, SchemaDeltaApplier.DecodePayload<SchemaSetTableSettingsPayload>(entry)),
            SchemaOp.SetComment => TableDeltaApplier.ApplySetComment(schema, SchemaDeltaApplier.DecodePayload<SchemaSetCommentPayload>(entry)),
            SchemaOp.CreateView => ViewDeltaApplier.ApplyCreateView(schema, SchemaDeltaApplier.DecodePayload<SchemaViewPayload>(entry), replacing: false),
            SchemaOp.ReplaceView => ViewDeltaApplier.ApplyCreateView(schema, SchemaDeltaApplier.DecodePayload<SchemaViewPayload>(entry), replacing: true),
            SchemaOp.DropView => ViewDeltaApplier.ApplyDropView(schema, SchemaDeltaApplier.DecodePayload<SchemaDropViewPayload>(entry)),
            SchemaOp.RenameView => ViewDeltaApplier.ApplyRenameView(schema, SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry)),
            SchemaOp.SetViewDefinition => ViewDeltaApplier.ApplySetViewDefinition(schema, SchemaDeltaApplier.DecodePayload<SchemaSetViewDefinitionPayload>(entry)),
            SchemaOp.SetMaterializedViewState => ViewDeltaApplier.ApplySetMaterializedViewState(schema, SchemaDeltaApplier.DecodePayload<SchemaSetMatViewStatePayload>(entry)),
            SchemaOp.TruncateTable => TableDeltaApplier.ApplyTruncateTable(schema, SchemaDeltaApplier.DecodePayload<SchemaTruncateTablePayload>(entry)),
            SchemaOp.CreateSequence => SequenceDeltaApplier.ApplyCreateSequence(schema, SchemaDeltaApplier.DecodePayload<SchemaSequencePayload>(entry)),
            SchemaOp.DropSequence => SequenceDeltaApplier.ApplyDropSequence(schema, SchemaDeltaApplier.DecodePayload<SchemaDropSequencePayload>(entry)),
            SchemaOp.RenameSequence => SequenceDeltaApplier.ApplyRenameSequence(schema, SchemaDeltaApplier.DecodePayload<SchemaRenamePayload>(entry)),
            SchemaOp.AlterSequence => SequenceDeltaApplier.ApplyAlterSequence(schema, SchemaDeltaApplier.DecodePayload<SchemaAlterSequencePayload>(entry)),
            SchemaOp.AddForeignKey => ForeignKeyDeltaApplier.ApplyAddForeignKey(schema, SchemaDeltaApplier.DecodePayload<SchemaAddForeignKeyPayload>(entry)),
            SchemaOp.CreateTrigger => TriggerDeltaApplier.ApplyCreateTrigger(schema, SchemaDeltaApplier.DecodePayload<SchemaCreateTriggerPayload>(entry)),
            SchemaOp.DropTrigger => TriggerDeltaApplier.ApplyDropTrigger(schema, SchemaDeltaApplier.DecodePayload<SchemaDropTriggerPayload>(entry)),
            SchemaOp.CreateExtension => ExtensionDeltaApplier.ApplyCreateExtension(schema, SchemaDeltaApplier.DecodePayload<SchemaExtensionPayload>(entry), entry.ToVersion),
            SchemaOp.UpdateExtension => ExtensionDeltaApplier.ApplyUpdateExtension(schema, SchemaDeltaApplier.DecodePayload<SchemaExtensionPayload>(entry), entry.ToVersion),
            SchemaOp.DropExtension => ExtensionDeltaApplier.ApplyDropExtension(schema, SchemaDeltaApplier.DecodePayload<SchemaDropExtensionPayload>(entry), entry.ToVersion),
            SchemaOp.CreateFunction => InlineFunctionDeltaApplier.ApplyCreateFunction(schema, SchemaDeltaApplier.DecodePayload<SchemaFunctionPayload>(entry), entry.ToVersion),
            SchemaOp.ReplaceFunction => InlineFunctionDeltaApplier.ApplyReplaceFunction(schema, SchemaDeltaApplier.DecodePayload<SchemaFunctionPayload>(entry), entry.ToVersion),
            SchemaOp.DropFunction => InlineFunctionDeltaApplier.ApplyDropFunction(schema, SchemaDeltaApplier.DecodePayload<SchemaDropFunctionPayload>(entry), entry.ToVersion),
            SchemaOp.SetFunctionOwner => InlineFunctionDeltaApplier.ApplySetFunctionOwner(schema, SchemaDeltaApplier.DecodePayload<SchemaSetFunctionOwnerPayload>(entry), entry.ToVersion),
            SchemaOp.CreateProcedure => InlineProcedureDeltaApplier.ApplyCreateProcedure(schema, SchemaDeltaApplier.DecodePayload<SchemaProcedurePayload>(entry)),
            SchemaOp.ReplaceProcedure => InlineProcedureDeltaApplier.ApplyReplaceProcedure(schema, SchemaDeltaApplier.DecodePayload<SchemaProcedurePayload>(entry)),
            SchemaOp.DropProcedure => InlineProcedureDeltaApplier.ApplyDropProcedure(schema, SchemaDeltaApplier.DecodePayload<SchemaDropProcedurePayload>(entry)),
            SchemaOp.SetProcedureOwner => InlineProcedureDeltaApplier.ApplySetProcedureOwner(schema, SchemaDeltaApplier.DecodePayload<SchemaSetProcedureOwnerPayload>(entry)),
            SchemaOp.SetExtensionPublicExecute => ExtensionDeltaApplier.ApplySetPublicExecute(schema, SchemaDeltaApplier.DecodePayload<SchemaSetPublicExecutePayload>(entry), entry.ToVersion),
            SchemaOp.SetFunctionPublicExecute => InlineFunctionDeltaApplier.ApplySetPublicExecute(schema, SchemaDeltaApplier.DecodePayload<SchemaSetPublicExecutePayload>(entry), entry.ToVersion),
            SchemaOp.SetProcedurePublicExecute => InlineProcedureDeltaApplier.ApplySetPublicExecute(schema, SchemaDeltaApplier.DecodePayload<SchemaSetPublicExecutePayload>(entry)),
            SchemaOp.PendingChangeSet => ApplyChangeSetOp(() => ChangeSetDeltaApplier.ApplyPending(schema, database, entry)),
            SchemaOp.PublishChangeSet => ApplyChangeSetOp(() => ChangeSetDeltaApplier.ApplyPublish(schema, database, entry)),
            SchemaOp.AbortChangeSet => ApplyChangeSetOp(() => ChangeSetDeltaApplier.ApplyAbort(schema, entry)),
            SchemaOp.BeginEdition => ApplyChangeSetOp(() => EditionDeltaApplier.ApplyBeginEdition(schema, SchemaDeltaApplier.DecodePayload<SchemaBeginEditionPayload>(entry))),
            SchemaOp.SetEditionState => ApplyChangeSetOp(() => EditionDeltaApplier.ApplySetEditionState(schema, SchemaDeltaApplier.DecodePayload<SchemaEditionStatePayload>(entry))),
            SchemaOp.SetEditionDeadline => ApplyChangeSetOp(() => EditionDeltaApplier.ApplySetEditionDeadline(schema, SchemaDeltaApplier.DecodePayload<SchemaEditionDeadlinePayload>(entry))),
            SchemaOp.RefusePreviousEdition => ApplyChangeSetOp(() => EditionDeltaApplier.ApplyRefusePreviousEdition(schema, SchemaDeltaApplier.DecodePayload<SchemaEditionRefusalPayload>(entry))),
            SchemaOp.ForgetEditions => ApplyChangeSetOp(() => EditionDeltaApplier.ApplyForgetEditions(schema, SchemaDeltaApplier.DecodePayload<SchemaEditionForgetPayload>(entry))),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown schema operation '{entry.Op}'")
        };

        // The deltas of a BEGIN EDITION block become the migration data of the new edition. Recorded here,
        // after the delta changed the maps, so the hook sees the ids of the relations the delta created.
        if (schema.Editions?.Migration is { Recording: true })
            EditionDeltaApplier.RecordBlockDelta(schema, entry);

        // Same reasoning as the generation bump below, and for the same reason it lives here: every
        // op that can create, drop or rename a relation lands in this method, and a stored view body
        // resolves the relations it reads through this index. Rebuilt before the version advances so
        // a lock-free reader sees either the pre-delta index or the post-delta one, never a torn one.
        schema.RebuildRelationNameIndex();

        // Rebuilt alongside the relation index, and for the same reason: a column default resolves
        // its sequence through it, so an index left stale by a create, drop or rename would either
        // miss a live sequence or hand back one that is gone.
        schema.RebuildSequenceIdIndex();

        // Rebuilt with the other published indexes and for the same reason: a parent's DML finds the
        // constraints that reference it through this graph, so a graph left stale by a create, drop,
        // rename or constraint change would check the wrong tables, or none.
        schema.RebuildForeignKeyGraph();

        schema.SchemaVersion = entry.ToVersion;

        // One place, deliberately. Every op that touches a relation lands here, so a generation bump
        // cannot be forgotten by an apply arm — and a forgotten bump is indistinguishable from "nothing
        // changed" to anything doing a compare-and-swap against it.
        if (tableSchema is not null)
            tableSchema.MetadataGeneration++;

        return tableSchema;
    }

    /// <summary>
    /// Runs an op that returns no relation inside the switch above, which expects one back: a change-set
    /// op (the publish applies its deltas through this same method, one at a time) or an edition op.
    /// </summary>
    private static TableSchema? ApplyChangeSetOp(Action apply)
    {
        apply();
        return null;
    }

    /// <summary>
    /// Applies a committed delta on the live path — a replicated apply or a replay — turning a
    /// <see cref="SchemaDeltaRefusedException"/> into a no-op that still consumes the entry's version.
    /// </summary>
    /// <remarks>
    /// A refusal is deterministic: every node applies the same entry at the same log position against
    /// the same schema, so every node refuses it. Advancing the version keeps the log moving; recording
    /// the refusal lets the proposer tell its caller the change did not land
    /// (<see cref="Replication.SchemaChangePublisher.ReplicateAndWaitLocalApplyAsync"/>). The dry-run
    /// validator does not come through here, so there the refusal is the error the statement fails
    /// with.
    /// </remarks>
    internal static TableSchema? ApplyOrRefuse(Schema schema, DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        try
        {
            return ApplySchemaDelta(schema, database, entry);
        }
        catch (SchemaDeltaRefusedException refused)
        {
            schema.RecordRefusal(entry, refused.Code, refused.Message);
            schema.SchemaVersion = entry.ToVersion;
            return null;
        }
    }

    internal static T DecodePayload<T>(SchemaChangeLogEntry entry) where T : new()
        => entry.GetPayload<T>();

    /// <summary>
    /// Finds a live relation by its immutable id. Used where a name would be the wrong key because the
    /// operation can outlive a concurrent rename.
    /// </summary>
    internal static TableSchema? FindRelationById(Schema schema, string tableId)
    {
        foreach (TableSchema candidate in schema.Tables.Values)
        {
            if (string.Equals(candidate.Id, tableId, StringComparison.Ordinal))
                return candidate;
        }

        return null;
    }

    /// <summary>
    /// Applies a RenameView delta by swapping the map key. The view's id is deliberately unchanged,
    /// so dependents that recorded it keep resolving across the rename.
    /// </summary>
    /// <summary>
    /// Applies the dependent-view conversions carried by a rename, in the same apply as the rename
    /// itself. Idempotent: overwriting a definition with the one already stored is a no-op, so a
    /// re-delivered entry replays harmlessly. A view that is no longer present is skipped rather than
    /// failing — it was dropped after the entry was proposed, and a rename must not wedge on that.
    /// </summary>
    internal static void ApplyDependentViewRewrites(Schema schema, SchemaRenamePayload payload)
    {
        if (payload.DependentViewDefinitions is not { Count: > 0 } rewrites)
            return;

        foreach ((string viewName, ViewDefinition definition) in rewrites)
        {
            if (schema.Views.TryGetValue(viewName, out ViewSchema? view))
            {
                ViewDefinition? before = view.Definition;
                view.Definition = definition;
                view.Generation++;
                schema.ReplaceViewDependencyEdges(view.Id, before, definition);
            }
            else if (schema.Tables.TryGetValue(viewName, out TableSchema? relation) && relation.IsMaterializedView)
            {
                // A materialized view: the body is read by its next refresh only.
                ViewDefinition? before = relation.ViewDefinition;
                relation.ViewDefinition = definition;
                schema.ReplaceViewDependencyEdges(relation.Id, before, definition);
            }
        }
    }

    internal static void ValidateSchemaDelta(DatabaseDescriptor database, SchemaChangeLogEntry entry)
    {
        // A column that a typed trigger maps cannot be dropped or renamed (checked on the live schema,
        // before the delta), and a typed trigger cannot land after one of its columns went away.
        CamusDB.Core.Extensions.TypedTriggerColumnGuard.Check(database.Schema, entry);

        // Dry-run: apply to a throwaway clone so validation has no side effects on the live schema. Only the
        // table the delta changes is copied.
        Schema clone = SchemaReplicator.CloneSchema(database.Schema, ChangeSetDeltaApplier.TableChangedBy(entry));
        try
        {
            ApplySchemaDelta(clone, database, entry);
        }
        catch (SchemaDeltaRefusedException refused)
        {
            // Here a refusal is simply the statement's error. The type only matters to the live apply,
            // which turns it into a no-op, so it does not leave this method.
            throw new CamusDBException(refused.Code, refused.Message);
        }

        // Proposer only, under the schema lock: a stored call to an extension function must still
        // resolve, because a DROP EXTENSION can commit after the statement resolved it.
        CamusDB.Core.Extensions.ExtensionReferenceGuard.Check(clone, entry);
    }

    internal static bool WasSchemaDeltaApplied(Schema schema, SchemaChangeLogEntry entry)
    {
        // A refused entry was applied as a no-op, so the structure it would have produced is absent
        // by design. The refusal record is the proof it landed.
        if (schema.FindRefusal(entry) is not null)
            return true;

        return entry.Op switch
        {
            SchemaOp.CreateTable or SchemaOp.CreatePopulatedMaterializedView
                => schema.Tables.ContainsKey(DecodePayload<SchemaCreateTablePayload>(entry).TableName),
            SchemaOp.RelinkTable => schema.Tables.ContainsKey(DecodePayload<SchemaRelinkTablePayload>(entry).TableName),
            SchemaOp.DropTable => WasDropped(schema, DecodePayload<SchemaDropTablePayload>(entry)),
            SchemaOp.AddColumn => HasColumn(schema, DecodePayload<SchemaAlterColumnPayload>(entry)),
            SchemaOp.DropColumn => !HasColumn(schema, DecodePayload<SchemaAlterColumnPayload>(entry)),
            SchemaOp.SetElementState => HasElementState(schema, DecodePayload<SchemaElementStatePayload>(entry)),
            SchemaOp.AddIndex => HasIndex(schema, DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.DropIndex => !HasIndex(schema, DecodePayload<SchemaIndexPayload>(entry)),
            SchemaOp.RenameTable or SchemaOp.RenameColumn or SchemaOp.RenameIndex => WasRenamed(schema, DecodePayload<SchemaRenamePayload>(entry)),
            // View ops check the view map, not the table map — WasRenamed above would look in the
            // wrong place for a RenameView and report "not applied" forever.
            SchemaOp.CreateView or SchemaOp.ReplaceView => schema.Views.ContainsKey(DecodePayload<SchemaViewPayload>(entry).ViewName),
            SchemaOp.DropView => !schema.Views.ContainsKey(DecodePayload<SchemaDropViewPayload>(entry).ViewName),
            SchemaOp.RenameView => WasViewRenamed(schema, DecodePayload<SchemaRenamePayload>(entry)),
            // Sequence ops read the sequence map for the same reason view ops read the view map: a
            // lookup in Tables would answer "not applied" forever and the proposer would time out.
            SchemaOp.CreateSequence => schema.Sequences.ContainsKey(DecodePayload<SchemaSequencePayload>(entry).SequenceName),
            SchemaOp.DropSequence => !schema.Sequences.ContainsKey(DecodePayload<SchemaDropSequencePayload>(entry).SequenceName),
            SchemaOp.RenameSequence => WasSequenceRenamed(schema, DecodePayload<SchemaRenamePayload>(entry)),
            // A truncate does not move TableSchema.Version, so the fallback below would answer
            // "applied" for any unrelated DDL that did. The storage id is the only proof.
            SchemaOp.TruncateTable => WasTruncateApplied(schema, DecodePayload<SchemaTruncateTablePayload>(entry)),
            // Answered from the constraint's immutable id, so a constraint of the same name that a
            // later statement added is not mistaken for this one.
            SchemaOp.AddForeignKey => HasForeignKey(schema, DecodePayload<SchemaAddForeignKeyPayload>(entry)),
            // Trigger ops do not move TableSchema.Version, so the version fallback would answer
            // "applied" for any unrelated DDL that did. The table's own list is the proof.
            SchemaOp.CreateTrigger => TriggerDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaCreateTriggerPayload>(entry)),
            SchemaOp.DropTrigger => TriggerDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropTriggerPayload>(entry)),
            // Extension ops touch no relation, so the version fallback would answer "applied" for any
            // unrelated DDL that moved the version. The installed record is the proof.
            SchemaOp.CreateExtension => ExtensionDeltaApplier.WasCreateApplied(schema, DecodePayload<SchemaExtensionPayload>(entry)),
            SchemaOp.UpdateExtension => ExtensionDeltaApplier.WasUpdateApplied(schema, DecodePayload<SchemaExtensionPayload>(entry)),
            SchemaOp.DropExtension => ExtensionDeltaApplier.WasDropApplied(schema, DecodePayload<SchemaDropExtensionPayload>(entry)),
            // Function and procedure ops touch no relation either; the record is the proof.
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

    internal static bool HasForeignKey(Schema schema, SchemaAddForeignKeyPayload payload) =>
        payload.ForeignKey is { } foreignKey
        && schema.Tables.TryGetValue(payload.TableName, out TableSchema? table)
        && table.ForeignKeys?.Exists(fk => string.Equals(fk.Id, foreignKey.Id, StringComparison.Ordinal)) == true;

    /// <summary>
    /// True when the table, column or index rename is visible in <paramref name="schema"/>. Names are
    /// case-insensitive, so a rename that changes only the letter case is applied when the object carries
    /// the new spelling; any other rename is applied when an object answers to the new name, in any spelling
    /// a later rename gave it.
    /// </summary>
    internal static bool WasRenamed(Schema schema, SchemaRenamePayload payload)
    {
        StringComparison nameComparison = RenameNameComparison(
            payload, payload.Kind == SchemaRenameKind.Table ? payload.TableName : payload.ElementName);

        return payload.Kind switch
        {
            SchemaRenameKind.Table =>
                schema.Tables.TryGetValue(payload.NewName, out TableSchema? renamed) &&
                string.Equals(renamed.Name, payload.NewName, nameComparison) &&
                (nameComparison == StringComparison.Ordinal || !schema.Tables.ContainsKey(payload.TableName)),
            SchemaRenameKind.Column =>
                schema.Tables.TryGetValue(payload.TableName, out TableSchema? ct) &&
                ct.Columns is not null &&
                ct.Columns.Any(c => string.Equals(c.Name, payload.NewName, nameComparison)),
            SchemaRenameKind.Index =>
                schema.Tables.TryGetValue(payload.TableName, out TableSchema? it) &&
                it.Indexes is not null &&
                it.Indexes.Any(ix => string.Equals(ix.Name, payload.NewName, nameComparison)),
            _ => false
        };
    }

    /// <summary>True when the view rename is visible in <paramref name="schema"/>, with the same case rule as <see cref="WasRenamed"/>.</summary>
    internal static bool WasViewRenamed(Schema schema, SchemaRenamePayload payload) =>
        schema.Views.TryGetValue(payload.NewName, out ViewSchema? view)
        && string.Equals(view.Name, payload.NewName, RenameNameComparison(payload, payload.TableName));

    /// <summary>True when the sequence rename is visible in <paramref name="schema"/>, with the same case rule as <see cref="WasRenamed"/>.</summary>
    internal static bool WasSequenceRenamed(Schema schema, SchemaRenamePayload payload) =>
        schema.Sequences.TryGetValue(payload.NewName, out SequenceSchema? sequence)
        && string.Equals(sequence.Name, payload.NewName, RenameNameComparison(payload, payload.TableName));

    /// <summary>
    /// Ordinal for a rename that changes only the letter case, because only the spelling shows that it
    /// landed; case-insensitive for any other rename.
    /// </summary>
    private static StringComparison RenameNameComparison(SchemaRenamePayload payload, string? oldName) =>
        string.Equals(payload.NewName, oldName, StringComparison.OrdinalIgnoreCase)
            ? StringComparison.Ordinal
            : StringComparison.OrdinalIgnoreCase;

    internal static bool HasIndex(Schema schema, SchemaIndexPayload payload)
    {
        return schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) &&
               table.Indexes is not null &&
               table.Indexes.Any(ix => string.Equals(ix.Name, payload.IndexName, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// True when no relation with the dropped id still has the name. A different relation that took
    /// the name since does not make the drop look unapplied.
    /// </summary>
    internal static bool WasDropped(Schema schema, SchemaDropTablePayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? current))
            return true;

        return payload.ExpectedTableId is { Length: > 0 } expected
            && !string.Equals(current.Id, expected, StringComparison.Ordinal);
    }

    internal static bool HasColumn(Schema schema, SchemaAlterColumnPayload payload)
    {
        return schema.Tables.TryGetValue(payload.TableName, out TableSchema? table) &&
               table.Columns is not null &&
               table.Columns.Any(column => string.Equals(column.Name, payload.Column.Name, StringComparison.OrdinalIgnoreCase));
    }

    internal static bool HasElementState(Schema schema, SchemaElementStatePayload payload)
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

    /// <summary>
    /// Whether <paramref name="payload"/>'s contents swap is present in <paramref name="schema"/>.
    /// </summary>
    /// <remarks>
    /// A truncate deliberately does not bump <see cref="TableSchema.Version"/>, so the generic
    /// "the version moved" test would report success the moment any other DDL advanced it. The target
    /// storage id is the only thing that proves this particular delta landed. A relation that is gone
    /// counts as applied, matching the no-op arm of <see cref="ApplyTruncateTable"/> — otherwise a
    /// proposer would wait for a transition that can never happen.
    /// </remarks>
    internal static bool WasTruncateApplied(Schema schema, SchemaTruncateTablePayload payload)
    {
        TableSchema? live = FindRelationById(schema, payload.TableId);
        return live is null || string.Equals(live.EffectiveStorageId, payload.NewStorageId, StringComparison.Ordinal);
    }
}
