
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using Kommander.Time;

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// Discriminator for <see cref="SchemaElementStatePayload"/>: whether the state
/// transition targets a column, an index or a foreign-key constraint. Persisted as an integer in
/// the schema log and in coordinator job records, so members are only ever appended.
/// </summary>
public enum SchemaElementKind
{
    Column,
    Index,

    /// <summary>
    /// A <see cref="ForeignKeySchema"/> on the named table, found by constraint name. Its ladder is
    /// shorter than the column and index ladder: a constraint is added at <c>WriteOnly</c> (enforced,
    /// not yet validated), goes to <c>Public</c> after the validation pass, and goes to <c>Absent</c>
    /// in one step, because an early stop of enforcement is always safe. Like an index, a state
    /// change does not bump <see cref="TableSchema.Version"/>: a constraint is not part of the row
    /// encoding.
    /// </summary>
    ForeignKey,

    /// <summary>
    /// A CHECK constraint on the named table, found by constraint name. It has no state ladder and
    /// never appears in a <see cref="SchemaOp.SetElementState"/> delta. It names only a coordinator job:
    /// the job is recorded before <c>ADD CONSTRAINT ... CHECK</c> replicates the constraint, and is
    /// deleted after the existing rows were validated, or after a failed validation removed the
    /// constraint. A leader that finds the job validates again, so a constraint that is enforced but
    /// was never validated cannot stay after a crash.
    /// </summary>
    Check,

    /// <summary>
    /// A column's NOT NULL constraint, found by its constraint name
    /// (<see cref="TableColumnSchema.NotNullConstraintName"/>). Like <see cref="Check"/>, it names only a
    /// coordinator job, recorded by <c>ALTER COLUMN ... SET NOT NULL</c> on a column that was nullable.
    /// A failed validation makes the column nullable again.
    /// </summary>
    NotNull,
}

public sealed class SchemaCreateTablePayload
{
    /// <summary>
    /// Storage parameters supplied inline on <c>CREATE TABLE ... WITH (...)</c>, or null when none.
    /// Replicated with the rest of the table definition so every node's schema agrees on them from the
    /// moment the table exists, rather than only after a later ALTER.
    /// </summary>
    public Dictionary<string, string>? Settings { get; set; }

    public string? TableId { get; set; }

    public string TableName { get; set; } = "";

    public SchemaColumnPayload[] Columns { get; set; } = [];

    // Inline constraints (PRIMARY KEY / UNIQUE / INDEX declared in CREATE TABLE) are folded into
    // this single CreateTable delta so creating a table is exactly one schema version. A new table
    // is empty, so its indexes are born at Public with nothing to backfill. Null/empty on tables
    // declared without inline constraints, and on log entries written before this field existed.
    public TableIndexSchema[]? Indexes { get; set; }

    /// <summary>
    /// CHECK constraints declared in the CREATE TABLE statement (both column-level, desugared to
    /// named constraints, and explicit table-level forms). Null/empty when no checks were declared;
    /// absent in log entries written before this field existed (backward-compatible: null → no checks).
    /// The <c>ParsedCondition</c> field on each entry is not persisted (<c>[JsonIgnore]</c>); it is
    /// rebuilt from <c>Expression</c> at table-open time.
    /// </summary>
    public CheckConstraintSchema[]? CheckConstraints { get; set; }

    /// <summary>
    /// Foreign keys declared in the CREATE TABLE statement, fully resolved to ids by the proposer.
    /// Folded into this one delta together with any index a constraint needs for its parent-side
    /// probe (in <see cref="Indexes"/>, with <see cref="TableIndexSchema.OwnerConstraintId"/> set),
    /// so no second DDL step can leave a constraint without its index. Each arrives in the state the
    /// proposer chose: <c>Public</c> on a standalone node, <c>WriteOnly</c> in a cluster, where the
    /// validation pass runs after every node has applied this delta. Null when none was declared,
    /// and absent in log entries written before this field existed.
    /// </summary>
    public ForeignKeySchema[]? ForeignKeys { get; set; }

    /// <summary>
    /// Table-level comment declared with a trailing <c>) COMMENT '…'</c> on the CREATE TABLE
    /// statement. Null when none was declared, and absent in log entries written before this field
    /// existed (backward-compatible: null ⇒ no comment).
    /// </summary>
    public string? Comment { get; set; }

    /// <summary>
    /// Whether the relation being created is an ordinary table or a materialized view. Absent in
    /// entries written before this field existed, which decode to <c>Table</c> — the correct answer
    /// for every relation that predates materialized views.
    /// </summary>
    public RelationKind Kind { get; set; }

    /// <summary>The query that populates a materialized view. Null for an ordinary table.</summary>
    public ViewDefinition? ViewDefinition { get; set; }

    /// <summary>
    /// Whether the materialized view is created already populated. Always false at
    /// <c>CREATE</c> time — even <c>WITH DATA</c> creates the relation empty and then refreshes it,
    /// so that a refresh failure leaves an unpopulated view rather than a view that claims data it
    /// does not have.
    /// </summary>
    public bool IsPopulated { get; set; }

    /// <summary>
    /// Re-check at apply what the proposer checked against its own snapshot: that no view holds the
    /// name — views and relations share one namespace, and a view may be proposed from another node —
    /// and, for a materialized view, that every relation its body reads still exists and that it
    /// closes no cycle. False in entries written before these checks existed, which apply unchecked so
    /// a replay reaches the answer the original apply did.
    /// </summary>
    public bool ApplyPreconditions { get; set; }

    /// <summary>
    /// For <c>CREATE MATERIALIZED VIEW … WITH DATA</c>: the id of the staging relation the rows were
    /// loaded into. The apply creates the materialized view on that storage, already populated, and
    /// removes the staging relation, in this one change — so the view never exists without its rows.
    /// Null for every other create.
    /// </summary>
    public string? AdoptStagingTableId { get; set; }

    /// <summary>With <see cref="AdoptStagingTableId"/>: the snapshot the adopted rows were read at.</summary>
    public HLCTimestamp? RefreshedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateView"/> and <see cref="SchemaOp.ReplaceView"/>: the whole
/// view, including the id the proposer allocated. The id is carried in the payload rather than
/// generated during apply so every node assigns the same one — the same rule table ids follow.
/// </summary>
public sealed class SchemaViewPayload
{
    public string? ViewId { get; set; }

    public string ViewName { get; set; } = "";

    public ViewDefinition? Definition { get; set; }

    /// <summary>The view's comment, carried so a replace does not silently drop it.</summary>
    public string? Comment { get; set; }

    /// <summary>
    /// For a replace, the <see cref="ViewSchema.Generation"/> the replacement was validated against
    /// — its shape compatibility, its owner and its cycle check were all computed from that
    /// definition. Apply refuses the replace when the live view has moved on, so two concurrent
    /// replaces that are each compatible with the old shape, but not with each other, cannot both
    /// land. Null in entries written before preconditions existed, which apply unchecked.
    /// </summary>
    public long? ExpectedGeneration { get; set; }

    /// <summary>
    /// Re-check, at apply, that every relation the body reads still exists and that the view does
    /// not close a cycle. A drop committed after the statement checked its dependencies, and before
    /// this entry, would otherwise leave the view reading something gone. False in entries written
    /// before preconditions existed, which apply unchecked.
    /// </summary>
    public bool ValidateDependencies { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropView"/>. Carries only the name: a view owns no keyspace, so
/// unlike a table drop there is nothing to detach, retain, or reclaim — the definition is the whole
/// object.
/// </summary>
public sealed class SchemaDropViewPayload
{
    public string ViewName { get; set; } = "";

    /// <summary>
    /// The id of the view the statement meant to drop. A name dropped and re-created by somebody else
    /// since then names a different view, which apply refuses to drop. Null in older entries.
    /// </summary>
    public string? ExpectedViewId { get; set; }

    /// <summary>
    /// Refuse the drop, at apply, while any view or materialized view still reads this one. The
    /// statement checked that already, but a dependent created between that check — or a
    /// <c>CASCADE</c>'s scan of the dependents — and this entry would otherwise be left reading
    /// nothing. False in older entries, which apply unchecked.
    /// </summary>
    public bool RequireNoDependents { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetViewDefinition"/>: the rewritten body for one dependent view
/// after a base table or column was renamed.
/// </summary>
public sealed class SchemaSetViewDefinitionPayload
{
    public string ViewName { get; set; } = "";

    /// <summary>
    /// The definition to store. Always present, also for a change that only sets the comment: a node
    /// that predates <see cref="SetComment"/> applies this field alone, and must keep the definition it
    /// has rather than lose it.
    /// </summary>
    public ViewDefinition? Definition { get; set; }

    /// <summary>
    /// The <see cref="ViewSchema.Generation"/> the change was computed against. Apply refuses it when
    /// the view has moved on, so an <c>ALTER VIEW … OWNER TO</c> or <c>COMMENT ON VIEW</c> cannot put
    /// back a definition a concurrent <c>CREATE OR REPLACE</c> replaced. Null in older entries.
    /// </summary>
    public long? ExpectedGeneration { get; set; }

    /// <summary>Whether <see cref="Comment"/> is to be stored (<c>COMMENT ON VIEW</c>).</summary>
    public bool SetComment { get; set; }

    /// <summary>The comment to store when <see cref="SetComment"/> is set; null removes it.</summary>
    public string? Comment { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateSequence"/>: the whole catalog record, including the id
/// the proposer allocated. The id travels in the payload rather than being minted during apply so
/// every node records the same one — the same rule table and view ids follow, and here it also
/// decides the name of the Kahuna counter.
/// </summary>
public sealed class SchemaSequencePayload
{
    public string? SequenceId { get; set; }

    public string SequenceName { get; set; } = "";

    public long StartValue { get; set; } = 1;

    public long Increment { get; set; } = 1;

    public long MinValue { get; set; } = 1;

    public long? MaxValue { get; set; }

    public int? CacheSize { get; set; }

    /// <summary>The relation id that owns this sequence, or null for a free-standing sequence.</summary>
    public string? OwnedByTableId { get; set; }

    public string? Comment { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropSequence"/>. Carries the id as well as the name: apply
/// removes the record by name, and the checkpoint still has to delete the meta key by id once it is
/// gone from memory.
/// </summary>
public sealed class SchemaDropSequencePayload
{
    public string SequenceName { get; set; } = "";

    public string? SequenceId { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.AlterSequence"/>: the fields the statement named, and nothing
/// else. A null field is "leave this as the record has it", which is why every value is nullable
/// even where the record's own field is not.
/// </summary>
/// <remarks>
/// Keyed by <see cref="SequenceId"/> rather than by name so an alter cannot be sent to a different
/// sequence by a rename that committed between the proposal and the apply.
/// </remarks>
public sealed class SchemaAlterSequencePayload
{
    public string SequenceId { get; set; } = "";

    /// <summary>The recorded start value, moved by <c>ALTER SEQUENCE … START WITH</c>.</summary>
    public long? StartValue { get; set; }

    public long? Increment { get; set; }

    public long? MinValue { get; set; }

    public long? MaxValue { get; set; }

    /// <summary>Removes the maximum. Distinguishes <c>NO MAXVALUE</c> from "not named".</summary>
    public bool RemoveMaxValue { get; set; }

    public int? CacheSize { get; set; }

    /// <summary>Removes the per-sequence cache size, returning the sequence to the node-wide setting.</summary>
    public bool RemoveCacheSize { get; set; }

    /// <summary>Sets the owning relation. Ignored unless <see cref="SetOwner"/> is true.</summary>
    public string? OwnedByTableId { get; set; }

    /// <summary>
    /// Whether the owner field is part of this change. Without it, clearing an owner and leaving it
    /// alone would both be "a null".
    /// </summary>
    public bool SetOwner { get; set; }

    /// <summary>The new comment. Ignored unless <see cref="SetComment"/> is true; null removes it.</summary>
    public string? Comment { get; set; }

    /// <summary>
    /// Whether the comment is part of this change. A null comment removes one, so it cannot double
    /// as "not mentioned".
    /// </summary>
    public bool SetComment { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetMaterializedViewState"/>.
/// </summary>
/// <remarks>
/// Keyed by <see cref="TableId"/> rather than by name because a refresh can outlive a concurrent
/// rename: the job that started against <c>mv</c> must still mark the relation it actually built,
/// not whatever now answers to that name.
/// </remarks>
public sealed class SchemaSetMatViewStatePayload
{
    public string TableId { get; set; } = "";

    public bool IsPopulated { get; set; }

    /// <summary>The snapshot the refresh read its source at, in HLC form, or null when the state
    /// change is an invalidation rather than a completion.</summary>
    public HLCTimestamp? RefreshedAt { get; set; }

    /// <summary>
    /// The table id of the freshly built relation the live name should now point at, when this state
    /// change is the swap half of a build-and-swap refresh. Null for a plain flag update.
    /// </summary>
    public string? SwapToTableId { get; set; }

    /// <summary>
    /// The materialized view's metadata generation when the rebuild began, for a swap to compare
    /// against before publishing. Null skips the check — a plain flag update replaces no definition
    /// and so cannot lose one.
    /// </summary>
    /// <remarks>
    /// Carried in the payload rather than checked only at the proposer so the comparison happens
    /// inside the apply: it is then evaluated during the dry-run under the schema lock (which is what
    /// aborts the refresh) and again on every node, so a swap can never be applied somewhere its
    /// precondition does not hold.
    /// </remarks>
    public long? ExpectedMetadataGeneration { get; set; }
}

public sealed class SchemaAlterColumnPayload
{
    public string TableName { get; set; } = "";

    public SchemaColumnPayload Column { get; set; } = new();
}

public sealed class SchemaColumnPayload
{
    public string? Id { get; set; }

    public string Name { get; set; } = "";

    public ColumnType Type { get; set; }

    public bool NotNull { get; set; }

    public ColumnValue? DefaultValue { get; set; }

    /// <summary>
    /// Name of a nullary volatile scalar function evaluated per inserted row for this column's
    /// default (e.g. <c>gen_uuid_v7</c>). Null for constant or absent defaults.
    /// </summary>
    public string? DefaultFunction { get; set; }

    /// <summary>
    /// The immutable id of the sequence this column's default draws from, or null. Absent in
    /// entries written before this field existed, which decode to null — the correct answer for
    /// every column that predates sequences.
    /// </summary>
    public string? DefaultSequenceId { get; set; }

    /// <summary>True for a column declared <c>GENERATED ALWAYS AS IDENTITY</c>.</summary>
    public bool IdentityAlways { get; set; }

    public SchemaElementState State { get; set; } = SchemaElementState.Public;

    /// <summary>
    /// Maximum length in characters (String) or bytes (Bytes). Null = unbounded-but-default-capped.
    /// </summary>
    public int? MaxLength { get; set; }

    /// <summary>
    /// The declared integer width in bits: 16 or 32. Null means int64, which is also what an entry
    /// written before the width existed decodes to.
    /// </summary>
    public int? IntegerBits { get; set; }

    /// <summary>
    /// Element type for Array columns. Null for non-Array types.
    /// </summary>
    public ColumnType? ArrayElementType { get; set; }

    /// <summary>
    /// Name of the NOT NULL constraint for this column, when named. Null for unnamed NOT NULL.
    /// </summary>
    public string? NotNullConstraintName { get; set; }

    /// <summary>
    /// Free-text column comment. Null when absent; an empty string is a present-but-empty comment.
    /// </summary>
    public string? Comment { get; set; }

    /// <summary>
    /// Column storage strategy. Null when unset, which means the default; an entry written before the
    /// strategy existed deserializes to null and so keeps the default.
    /// </summary>
    public ColumnStorageStrategy? Storage { get; set; }

    /// <summary>
    /// The <see cref="TableColumnSchema.UsingExpression"/> of the column, or null. Absent in entries written
    /// before schema editions had column expressions, which decode to null.
    /// </summary>
    public ColumnUsingExpression? UsingExpression { get; set; }

    public static SchemaColumnPayload FromColumnInfo(ColumnInfo column)
    {
        return new()
        {
            Name = column.Name,
            Type = column.Type,
            NotNull = column.NotNull,
            DefaultValue = column.Default,
            DefaultFunction = column.DefaultFunction,
            DefaultSequenceId = column.DefaultSequenceId,
            IdentityAlways = column.IdentityAlways,
            MaxLength = column.MaxLength,
            IntegerBits = column.IntegerBits,
            ArrayElementType = column.ArrayElementType,
            NotNullConstraintName = column.NotNullConstraintName,
            Comment = column.Comment,
            Storage = column.Storage,
            UsingExpression = column.UsingExpression,
        };
    }
}

/// <summary>
/// Sets or clears the <see cref="TableColumnSchema.UsingExpression"/> of one column. A schema edition sets it on
/// a column that its block drops (<c>DROP COLUMN … DOWN USING</c>, and the old column of <c>ALTER COLUMN … TYPE</c>),
/// and its completion and rollback clear it on every column of the migration.
/// </summary>
public sealed class SchemaColumnUsingPayload
{
    public string TableName { get; set; } = "";

    /// <summary>The immutable id of the column.</summary>
    public string ColumnId { get; set; } = "";

    /// <summary>The expression, or null to clear it.</summary>
    public ColumnUsingExpression? Expression { get; set; }
}

public sealed class SchemaDropTablePayload
{
    public string TableName { get; set; } = "";

    /// <summary>
    /// When <c>true</c> the table is being dropped deferred (recoverable): the schema-checkpoint that
    /// deletes the per-table meta key also writes the table's orphan record in the <em>same</em>
    /// transaction, so the detach and the recovery record commit atomically. When <c>false</c> (default,
    /// and for old replayed entries) the drop is immediate and no orphan record is written.
    /// </summary>
    public bool Deferred { get; set; }

    /// <summary>
    /// The id of the relation the proposer dropped. The apply refuses the entry when
    /// <see cref="TableName"/> names a relation with a different id: a rename and a create committed
    /// between the proposer's checks and this entry would otherwise make it drop the newcomer. Null on
    /// entries written before the field existed, which drop by name.
    /// </summary>
    public string? ExpectedTableId { get; set; }

    /// <summary>
    /// The storage id whose data the drop leaves to a background purge, set only for a drop without
    /// retention outside a transaction. The checkpoint that deletes the table's meta key then writes a
    /// <see cref="DeferredPurgeRecord.ForDroppedTable"/> record in the same KV transaction. Carried in the
    /// entry, with <see cref="PurgeIndexIds"/>, because the apply removes the table from the schema and the
    /// checkpoint runs after it. Null for a deferred drop (its orphan record keeps the data), for a drop
    /// inside a transaction (its change set writes the record), and for entries written before the field
    /// existed, whose statement removed the data in its own DDL transaction.
    /// </summary>
    public string? PurgeStorageId { get; set; }

    /// <summary>
    /// With <see cref="PurgeStorageId"/>: the stable id of every index of the table
    /// (<c>TableIndexSchema.KvId</c>), read under the DDL gate when the entry was built.
    /// </summary>
    public List<string>? PurgeIndexIds { get; set; }

    /// <summary>
    /// With <see cref="PurgeStorageId"/>: the immutable ids of the sequences the table's identity columns
    /// own. The apply removes each of them from the schema with the table, on every node in log order, and
    /// the checkpoint deletes their catalog keys in the transaction that writes the purge record, which
    /// names them so the purge deletes their counters. One delta removes the table and its sequences, so no
    /// crash can leave a sequence in the schema after its owner, or a counter with nothing that names it.
    /// Null for every other drop, which removes no sequence.
    /// </summary>
    public List<string>? PurgeSequenceIds { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.RelinkTable"/>: enough to rebuild an orphaned table identically
/// under a new name — its preserved id, real schema <see cref="Version"/>, column ids, index
/// definitions, and check constraints. Distinct from <see cref="SchemaCreateTablePayload"/> because
/// the apply preserves the version and configures a lazy history loader rather than starting at
/// version 0 with a synthetic history.
/// </summary>
public sealed class SchemaRelinkTablePayload
{
    /// <summary>
    /// The relation's own key-space when it differs from its id — a refreshed materialized view. Null
    /// for every ordinary table. Carried so a relink reattaches to the storage that actually holds the
    /// retained rows rather than to an empty prefix named after the identity.
    /// </summary>
    public string? StorageId { get; set; }

    /// <summary>Whether the reattached relation is a table or a materialized view.</summary>
    public RelationKind Kind { get; set; }

    /// <summary>The defining query, so a relinked materialized view can still be refreshed.</summary>
    public ViewDefinition? ViewDefinition { get; set; }

    /// <summary>Whether the retained contents are a populated materialization.</summary>
    public bool IsPopulated { get; set; }

    /// <summary>The snapshot the retained contents are consistent as of.</summary>
    public HLCTimestamp? RefreshedAt { get; set; }

    public string? TableId { get; set; }

    public string TableName { get; set; } = "";

    /// <summary>The table's schema version at drop time, preserved so post-<c>ALTER</c> rows decode.</summary>
    public int Version { get; set; }

    public SchemaColumnPayload[] Columns { get; set; } = [];

    public TableIndexSchema[]? Indexes { get; set; }

    public CheckConstraintSchema[]? CheckConstraints { get; set; }

    /// <summary>
    /// Table storage parameters captured at drop time, preserved so a deferred-dropped table that is
    /// relinked keeps its opt-out (e.g. <c>sql_stats_automatic_collection_enabled</c>) rather than
    /// silently reverting to defaults. Null/empty when the table had no settings.
    /// </summary>
    public Dictionary<string, string>? Settings { get; set; }

    /// <summary>
    /// Table comment captured at drop time, preserved so a relinked table keeps its description
    /// rather than coming back undocumented. Null when the table had no comment.
    /// </summary>
    public string? Comment { get; set; }
}

public sealed class SchemaIndexPayload
{
    public string TableName { get; set; } = "";

    public TableIndexSchema? Index { get; set; }

    public string IndexName { get; set; } = "";
}

/// <summary>
/// Discriminator for <see cref="SchemaRenamePayload"/>: whether the rename targets a table,
/// a column, or an index.
/// </summary>
public enum SchemaRenameKind
{
    Table,
    Column,
    Index,

    /// <summary>A non-materialized view. <c>TableName</c> carries the view's current name; a
    /// materialized-view rename is a <see cref="Table"/> rename, because a materialized view is a
    /// relation.</summary>
    View,

    /// <summary>A user sequence. <c>TableName</c> carries the sequence's current name.</summary>
    Sequence,
}

/// <summary>
/// Payload for <see cref="SchemaOp.RenameTable"/>, <see cref="SchemaOp.RenameColumn"/>,
/// and <see cref="SchemaOp.RenameIndex"/>. Rename ops are single-delta, metadata-only;
/// no row or index bytes move.
/// </summary>
public sealed class SchemaRenamePayload
{
    /// <summary>
    /// Converted bodies of views that read the relation being renamed and still name their relations
    /// in text, keyed by view name, applied in the <b>same</b> delta as the rename. Null — the
    /// steady state — when every dependent already refers to its relations by immutable id and the
    /// rename is therefore metadata-only.
    /// </summary>
    /// <remarks>
    /// The conversion rides the rename rather than following it, because the gap between two deltas
    /// is not merely a window of unavailability. A body that still names the old relation does not
    /// fail during that gap — it <em>resolves</em>, and if anything has since created a new relation
    /// under the freed name it resolves to that one and returns its rows. One delta removes the gap:
    /// every node observes the complete old graph or the complete new one. It also removes the second
    /// failure mode, where a crash or leadership change between deltas left the change permanently
    /// half-applied.
    /// </remarks>
    public Dictionary<string, ViewDefinition>? DependentViewDefinitions { get; set; }

    /// <summary>Current (pre-rename) table name. Always the table being touched.</summary>
    public string TableName { get; set; } = "";

    public SchemaRenameKind Kind { get; set; }

    /// <summary>Old column or index name. Null for <see cref="SchemaRenameKind.Table"/>.</summary>
    public string? ElementName { get; set; }

    public string NewName { get; set; } = "";

    /// <summary>
    /// For a table or materialized-view rename: check at apply that no view and no sequence holds the
    /// new name. Tables, views and sequences share one namespace, and a view or a sequence can be
    /// created on another node between the proposer's check and this apply. False in entries written
    /// before the check existed, which apply unchecked so a replay reaches the answer the original
    /// apply did.
    /// </summary>
    public bool ApplyPreconditions { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.AddCheckConstraint"/> and <see cref="SchemaOp.DropCheckConstraint"/>.
/// Carries the table name, constraint name, and (for Add) the condition SQL text and referenced columns.
/// For Drop, only <see cref="TableName"/> and <see cref="ConstraintName"/> are consulted.
/// </summary>
public sealed class SchemaCheckConstraintPayload
{
    /// <summary>Table that owns the constraint.</summary>
    public string TableName { get; set; } = "";

    /// <summary>Unique name of the constraint within the table.</summary>
    public string ConstraintName { get; set; } = "";

    /// <summary>
    /// SQL text of the condition, rendered by <c>CheckConditionRenderer</c>. Empty string for
    /// Drop operations (the constraint is identified by name alone).
    /// </summary>
    public string Expression { get; set; } = "";

    /// <summary>
    /// Column identifiers referenced by the condition. Empty for Drop operations.
    /// </summary>
    public string[] ReferencedColumns { get; set; } = [];
}

/// <summary>
/// Payload for <see cref="SchemaOp.AddForeignKey"/>: one constraint, fully resolved to ids by the
/// proposer, and the child table that holds it.
/// </summary>
public sealed class SchemaAddForeignKeyPayload
{
    /// <summary>The child table, by name, as every other table delta addresses its target.</summary>
    public string TableName { get; set; } = "";

    /// <summary>
    /// The child table's immutable id. The apply refuses the delta when the table under
    /// <see cref="TableName"/> has another id, so a constraint resolved against one table never lands
    /// on a table that replaced it.
    /// </summary>
    public string TableId { get; set; } = "";

    /// <summary>The constraint, in <c>WriteOnly</c>.</summary>
    public ForeignKeySchema? ForeignKey { get; set; }

    /// <summary>
    /// The <see cref="TableIndexSchema.KvId"/> of an index the statement built for this constraint, or
    /// null when the constraint reuses an index the table already had. The apply sets that index's
    /// <see cref="TableIndexSchema.OwnerConstraintId"/> in the same delta, so the index and its owner
    /// appear together and the index goes when the constraint goes.
    /// </summary>
    public string? ClaimedIndexId { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateTrigger"/>: the table, by name and id, and the complete
/// trigger record the proposer resolved.
/// </summary>
public sealed class SchemaCreateTriggerPayload
{
    public string TableName { get; set; } = "";

    /// <summary>The apply refuses the delta when the table under <see cref="TableName"/> has another
    /// id, so a trigger created on one table never lands on a table that replaced it.</summary>
    public string TableId { get; set; } = "";

    public TriggerDefinition? Trigger { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropTrigger"/>: the table, by name and id, and the trigger name.
/// </summary>
public sealed class SchemaDropTriggerPayload
{
    public string TableName { get; set; } = "";

    public string TableId { get; set; } = "";

    public string TriggerName { get; set; } = "";
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateExtension"/> and <see cref="SchemaOp.UpdateExtension"/>: the
/// complete installed record the proposer built from its loaded build. An update carries the version
/// it replaces, so a re-delivered update is recognized by the record it left behind and an update
/// proposed against a version that is no longer installed applies as a no-op.
/// </summary>
public sealed class SchemaExtensionPayload
{
    public ExtensionDefinition? Extension { get; set; }

    /// <summary>For an update, the version installed when the statement was proposed; null for a create.</summary>
    public string? FromVersion { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropExtension"/>: the extension name and the version the proposer
/// saw installed, so a re-delivered drop cannot remove a later re-install of the same name.
/// </summary>
public sealed class SchemaDropExtensionPayload
{
    public string ExtensionName { get; set; } = "";

    public string Version { get; set; } = "";

    /// <summary>The installed record's timestamp, which tells two installs of one version apart.</summary>
    public HLCTimestamp InstalledAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateFunction"/> and <see cref="SchemaOp.ReplaceFunction"/>: the
/// complete record of the function, as the proposer built it. A replace carries the generation it
/// replaces, so a re-delivered replace is recognized by the record it left behind, and a replace
/// proposed against a generation that is no longer current applies as a no-op.
/// </summary>
public sealed class SchemaFunctionPayload
{
    public InlineFunctionDefinition? Function { get; set; }

    /// <summary>For a replace, the generation of the record when the statement was proposed; null for a create.</summary>
    public long? FromGeneration { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropFunction"/>: the function name and the creation time of the
/// record the proposer saw, so a re-delivered drop cannot remove a later function of the same name.
/// </summary>
public sealed class SchemaDropFunctionPayload
{
    public string FunctionName { get; set; } = "";

    /// <summary>The creation time of the record, which tells two functions of one name apart.</summary>
    public HLCTimestamp CreatedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetFunctionOwner"/>: the function, by name and creation time, and
/// its new owner. <see cref="UpdatedAt"/> is the time of this change; the apply stores it on the record,
/// and a re-delivered delta is recognized by it.
/// </summary>
public sealed class SchemaSetFunctionOwnerPayload
{
    public string FunctionName { get; set; } = "";

    public HLCTimestamp CreatedAt { get; set; }

    /// <summary>The name of the new owner, for display.</summary>
    public string? Owner { get; set; }

    /// <summary>The immutable id of the new owner, which the ownership check compares.</summary>
    public string? OwnerId { get; set; }

    public HLCTimestamp UpdatedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.CreateProcedure"/> and <see cref="SchemaOp.ReplaceProcedure"/>: the
/// complete record of the procedure, as the proposer built it, and for a replace the generation it
/// replaces. The same rules as <see cref="SchemaFunctionPayload"/>.
/// </summary>
public sealed class SchemaProcedurePayload
{
    public InlineProcedureDefinition? Procedure { get; set; }

    /// <summary>For a replace, the generation of the record when the statement was proposed; null for a create.</summary>
    public long? FromGeneration { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.DropProcedure"/>: the procedure name and the creation time of the
/// record the proposer saw, so a re-delivered drop cannot remove a later procedure of the same name.
/// </summary>
public sealed class SchemaDropProcedurePayload
{
    public string ProcedureName { get; set; } = "";

    /// <summary>The creation time of the record, which tells two procedures of one name apart.</summary>
    public HLCTimestamp CreatedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetProcedureOwner"/>: the procedure, by name and creation time, and its
/// new owner. <see cref="UpdatedAt"/> is the time of this change; the apply stores it on the record, and a
/// re-delivered delta is recognized by it.
/// </summary>
public sealed class SchemaSetProcedureOwnerPayload
{
    public string ProcedureName { get; set; } = "";

    public HLCTimestamp CreatedAt { get; set; }

    /// <summary>The name of the new owner, for display.</summary>
    public string? Owner { get; set; }

    /// <summary>The immutable id of the new owner, whose rights the SQL of the body runs with.</summary>
    public string? OwnerId { get; set; }

    public HLCTimestamp UpdatedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetExtensionPublicExecute"/>, <see cref="SchemaOp.SetFunctionPublicExecute"/>
/// and <see cref="SchemaOp.SetProcedurePublicExecute"/>: the routine, by name and creation time, and whether
/// every user may execute it. <see cref="UpdatedAt"/> is the time of this change; the apply stores it on the
/// record, and a re-delivered delta is recognized by it.
/// </summary>
public sealed class SchemaSetPublicExecutePayload
{
    /// <summary>The name of the extension, the function or the procedure.</summary>
    public string Name { get; set; } = "";

    /// <summary>The creation time of the record (the install time of an extension), which tells two routines of one name apart.</summary>
    public HLCTimestamp CreatedAt { get; set; }

    public bool PublicExecute { get; set; }

    public HLCTimestamp UpdatedAt { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetColumnStorage"/>: the target column and its new storage

/// strategy. The column is matched by name, case-insensitively, like every other column delta.
/// </summary>
public sealed class SchemaSetColumnStoragePayload
{
    public string TableName { get; set; } = "";

    public string ColumnName { get; set; } = "";

    /// <summary>The new strategy for the column's future writes.</summary>
    public ColumnStorageStrategy Storage { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetColumnNotNull"/>. Carries the target column name, the new
/// <c>NotNull</c> value (true = SET NOT NULL, false = DROP NOT NULL), and the optional constraint
/// name. Used both by <c>ALTER TABLE … ALTER COLUMN … SET/DROP NOT NULL</c> and by
/// <c>DROP CONSTRAINT name</c> when the name resolves to a column's NOT NULL constraint.
/// </summary>
public sealed class SchemaSetColumnNotNullPayload
{
    public string TableName { get; set; } = "";

    public string ColumnName { get; set; } = "";

    /// <summary>True = SET NOT NULL; false = DROP NOT NULL.</summary>
    public bool NotNull { get; set; }

    /// <summary>
    /// Name assigned to this NOT NULL constraint. Set by SET NOT NULL (auto-named
    /// <c>{table}_{col}_not_null</c>), or preserved from the original column declaration.
    /// Null for DROP NOT NULL (constraint is being removed).
    /// </summary>
    public string? ConstraintName { get; set; }
}

public sealed class SchemaElementStatePayload
{
    public string TableName { get; set; } = "";

    public string ElementName { get; set; } = "";

    public SchemaElementState State { get; set; } = SchemaElementState.Public;

    /// <summary>
    /// Identifies whether this transition targets a column (default) or an index.
    /// Absent in legacy log entries — deserialized as <see cref="SchemaElementKind.Column"/>.
    /// </summary>
    public SchemaElementKind ElementKind { get; set; } = SchemaElementKind.Column;
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetTableSettings"/>: table storage parameters merged into
/// <see cref="TableSchema.Settings"/> (e.g. <c>sql_stats_automatic_collection_enabled</c>, the
/// <c>ttl_*</c> family).
///
/// <para>One payload carries both directions of the change. <c>ALTER TABLE … SET</c> populates
/// <see cref="Settings"/>; <c>ALTER TABLE … RESET</c> populates <see cref="RemovedKeys"/>. Both are a
/// version-neutral rewrite of the same bag, so they share an op rather than splitting the apply path in
/// two — a second op would have to duplicate the merge, the validation, and the ordering guarantees.</para>
/// </summary>
public sealed class SchemaSetTableSettingsPayload
{
    public string TableName { get; set; } = "";

    /// <summary>Keys to set or overwrite. Empty for a pure RESET.</summary>
    public Dictionary<string, string> Settings { get; set; } = new();

    /// <summary>
    /// Keys to remove, already expanded (a <c>RESET (ttl)</c> arrives as every TTL key, never as the
    /// group name) so apply never has to know what a group means. Empty for a pure SET.
    /// </summary>
    public List<string> RemovedKeys { get; set; } = new();
}

/// <summary>
/// What a <c>COMMENT ON</c> statement targets. Shared by the command ticket and by
/// <see cref="SchemaSetCommentPayload"/>, whose value is persisted in the schema log — so members
/// must never be renumbered. <see cref="Database"/> is valid on a ticket but never reaches the
/// payload: a database comment lives on the cross-database registry entry, not in a per-database
/// schema log.
/// </summary>
public enum CommentTarget
{
    Table = 0,
    Column = 1,
    Index = 2,
    Database = 3,
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetComment"/>: attach or remove a free-text description on a
/// table, one of its columns, or one of its indexes. <see cref="Comment"/> being <c>null</c> means
/// <b>remove</b> — an empty string is a present-but-empty comment, and the two must stay distinct.
/// </summary>
public sealed class SchemaSetCommentPayload
{
    /// <summary>Table that owns the commented element (the table itself when Target is Table).</summary>
    public string TableName { get; set; } = "";

    /// <summary>Never <see cref="CommentTarget.Database"/> — that path bypasses the schema log.</summary>
    public CommentTarget Target { get; set; }

    /// <summary>Column or index name. Null (and ignored) when <see cref="Target"/> is Table.</summary>
    public string? ElementName { get; set; }

    /// <summary>The comment text, or null to remove an existing comment.</summary>
    public string? Comment { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.TruncateTable"/>: everything a node needs to move a base table
/// onto a fresh, empty key-space and to describe the key-space it stops reading.
///
/// <para>The payload is deliberately self-contained. Apply runs inside the schema partition's commit
/// pipeline, where a KV read would deadlock it, so every value the transition and the later
/// retirement need is minted by the proposer and carried here: the new storage id, the cut
/// timestamp, and the frozen list of index ids the retired generation ever owned. A node that
/// replays this entry from an older checkpoint therefore reconstructs the same retirement metadata
/// as the node that proposed it, without reading anything.</para>
///
/// <para><see cref="ExpectedStorageId"/> and <see cref="ExpectedContentsGeneration"/> make apply a
/// compare-and-swap. Without them a re-delivered entry would retire a second key-space, and an entry
/// that raced another contents change would move the table off a generation it never described.</para>
/// </summary>
public sealed class SchemaTruncateTablePayload
{
    /// <summary>The relation's immutable id. Keyed by id, not name, so a concurrent rename cannot
    /// send this delta to the wrong relation.</summary>
    public string TableId { get; set; } = "";

    /// <summary>The relation's name when the delta was proposed — for diagnostics and for the
    /// retired generation's orphan record, never for routing.</summary>
    public string TableName { get; set; } = "";

    /// <summary>The <c>EffectiveStorageId</c> the proposer observed. Apply refuses a mismatch.</summary>
    public string ExpectedStorageId { get; set; } = "";

    /// <summary>The <c>ContentsGeneration</c> the proposer observed. Apply refuses a mismatch.</summary>
    public long ExpectedContentsGeneration { get; set; }

    /// <summary>The fresh, empty key-space the relation adopts.</summary>
    public string NewStorageId { get; set; } = "";

    /// <summary>
    /// The timestamp the new generation becomes valid at, minted only after the exclusive fence over
    /// the whole old row key-space is held. See <see cref="TableSchema.ContentsValidFrom"/>.
    /// </summary>
    public HLCTimestamp ContentsValidFrom { get; set; }

    /// <summary>
    /// Every index id the retired generation ever allocated, frozen at proposal time. This is what
    /// tells reclamation which index key-spaces the retired generation owns; recomputing it later
    /// from the live schema would miss an index dropped before the truncate.
    /// </summary>
    public string[] RetiredIndexIds { get; set; } = [];

    /// <summary>
    /// The index ids the new generation starts with — the currently live ones. Carried so the new
    /// generation's keyspace catalog can be initialized without a read.
    /// </summary>
    public string[] NewIndexIds { get; set; } = [];
}

/// <summary>
/// The schema changes of one explicit transaction, carried by a <see cref="SchemaOp.PendingChangeSet"/>
/// entry. The deltas are complete schema-log entries in their framed byte form, in the order the
/// transaction's statements produced them. Their versions are those of the transaction's private
/// schema; the apply gives each one the version of the entry that applies it.
/// </summary>
public sealed class SchemaChangeSetPayload
{
    /// <summary>
    /// The id of the change set: a fresh value per transaction, never reused. It names the decision
    /// key and the pending record, and it is how a publish or an abort finds the change set.
    /// </summary>
    public string ChangeSetId { get; set; } = "";

    /// <summary>
    /// The schema version the transaction's private schema was copied from at its first schema
    /// change. The pending apply refuses the change set when the live schema is at another version,
    /// because then some other change landed after the transaction planned against the base.
    /// </summary>
    public long BaseVersion { get; set; }

    /// <summary>The deltas, each encoded by <c>SchemaChangeLogEntryCodec.Encode</c>.</summary>
    public List<byte[]> Deltas { get; set; } = [];
}

/// <summary>
/// Names the change set that a <see cref="SchemaOp.PublishChangeSet"/> or a
/// <see cref="SchemaOp.AbortChangeSet"/> entry ends.
/// </summary>
public sealed class SchemaChangeSetDecisionPayload
{
    /// <summary>The <see cref="SchemaChangeSetPayload.ChangeSetId"/> of the pending change set.</summary>
    public string ChangeSetId { get; set; } = "";

    /// <summary>
    /// For a publish: the commit timestamp of the transaction, as its three HLC parts, so that a node
    /// which applies the publish knows from which snapshot on the transaction's rows are visible
    /// (<c>DatabaseDescriptor.RaiseSchemaSnapshotFloor</c>). All zero when the proposer does not know
    /// it: the resolver decides from the decision key, which does not carry the timestamp, and an entry
    /// of a build that predates the field has none. A node then uses its own clock.
    /// </summary>
    public int CommitNode { get; set; }

    /// <summary>See <see cref="CommitNode"/>.</summary>
    public long CommitPhysical { get; set; }

    /// <summary>See <see cref="CommitNode"/>.</summary>
    public uint CommitCounter { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.BeginEdition"/>. Every value comes from the proposer, so the apply
/// gives the same record on every node.
/// </summary>
public sealed class SchemaBeginEditionPayload
{
    /// <summary>The number of the new edition: the next number when the proposer built the entry.</summary>
    public long Number { get; set; }

    public string Name { get; set; } = "";

    /// <summary>The number of the edition the new one starts from: the current edition.</summary>
    public long ParentNumber { get; set; }

    /// <summary>The time of the transaction that runs the block.</summary>
    public Kommander.Time.HLCTimestamp CreatedAt { get; set; }

    /// <summary>The absolute deadline, or zero for none.</summary>
    public Kommander.Time.HLCTimestamp Deadline { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.SetEditionState"/>. Moves the edition <see cref="Number"/> from
/// <see cref="ExpectedState"/> to <see cref="State"/>, and its parent to <see cref="ParentState"/> when
/// that is set. An edition in another state refuses the delta, so a stale or repeated proposal changes
/// nothing; a re-delivered entry finds the edition in <see cref="State"/> already and does nothing.
/// </summary>
public sealed class SchemaEditionStatePayload
{
    public long Number { get; set; }

    public Catalogs.Editions.EditionState ExpectedState { get; set; }

    public Catalogs.Editions.EditionState State { get; set; }

    /// <summary>The new state of the parent edition, or null to keep it.</summary>
    public Catalogs.Editions.EditionState? ParentState { get; set; }

    /// <summary>True for the delta that ends the block: the recording of the migration stops.</summary>
    public bool EndsBlock { get; set; }

    /// <summary>True when the migration data goes away with this step: the last step of a completion or a rollback.</summary>
    public bool ClearsMigration { get; set; }

    /// <summary>The time of the step, computed by the proposer.</summary>
    public Kommander.Time.HLCTimestamp At { get; set; }

    /// <summary>The error to record in the edition, or null to clear it.</summary>
    public string? Error { get; set; }
}

/// <summary>Payload for <see cref="SchemaOp.SetEditionDeadline"/>.</summary>
public sealed class SchemaEditionDeadlinePayload
{
    public long Number { get; set; }

    /// <summary>The absolute deadline, computed by the proposer, or zero to clear it.</summary>
    public Kommander.Time.HLCTimestamp Deadline { get; set; }
}

/// <summary>
/// Payload for <see cref="SchemaOp.ForgetEditions"/>: the finished editions that leave <c>SHOW EDITIONS</c>. Their
/// records stay, with <c>Forgotten</c> set, so their names stay reserved.
/// </summary>
public sealed class SchemaEditionForgetPayload
{
    /// <summary>The numbers of the finished editions to take out of the listing.</summary>
    public List<long> Numbers { get; set; } = [];
}

/// <summary>
/// Payload for <see cref="SchemaOp.RefusePreviousEdition"/>. Applies only while the edition <see cref="Number"/>
/// is active and its deadline is still <see cref="Deadline"/>: a new deadline, or a step of the completion or the
/// rollback, makes the proposal stale, and a stale proposal is refused the same way on every node.
/// </summary>
public sealed class SchemaEditionRefusalPayload
{
    public long Number { get; set; }

    /// <summary>The deadline that passed, as the proposer read it in the edition record.</summary>
    public Kommander.Time.HLCTimestamp Deadline { get; set; }

    /// <summary>The time of the proposer when it saw the deadline pass.</summary>
    public Kommander.Time.HLCTimestamp At { get; set; }
}
