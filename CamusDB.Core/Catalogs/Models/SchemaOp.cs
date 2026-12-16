
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// The kind of change carried by a <see cref="SchemaChangeLogEntry"/>. The numeric values
/// are persisted/serialized, so they must remain stable. <c>SchemaDeltaApplier.ApplySchemaDelta</c>
/// dispatches on this enum.
/// </summary>
public enum SchemaOp
{
    /// <summary>Create a new table (payload: <c>SchemaCreateTablePayload</c>).</summary>
    CreateTable = 0,

    /// <summary>Remove a table (payload: <c>SchemaDropTablePayload</c>).</summary>
    DropTable = 1,

    /// <summary>Add a column to a table (payload: <c>SchemaAlterColumnPayload</c>).</summary>
    AddColumn = 2,

    /// <summary>Remove a column from a table (payload: <c>SchemaAlterColumnPayload</c>).</summary>
    DropColumn = 3,

    /// <summary>
    /// Add or rebuild an index (payload: <c>SchemaIndexPayload</c>). The proposer runs the
    /// full backfill locally first (shared KV means the index data is immediately visible to
    /// all nodes), then replicates the completed <c>TableIndexSchema</c> so every node
    /// updates its in-memory <c>TableSchema.Indexes</c> and evicts its cached
    /// <c>TableDescriptor</c>. Does not bump <c>TableSchema.Version</c>.
    /// </summary>
    AddIndex = 4,

    /// <summary>
    /// Remove an index (payload: <c>SchemaIndexPayload</c>). Idempotent on apply.
    /// Does not bump <c>TableSchema.Version</c>.
    /// </summary>
    DropIndex = 5,

    /// <summary>
    /// Advance a column/index across one adjacent online-schema state
    /// (payload: <c>SchemaElementStatePayload</c>). The building block of staged
    /// add/drop sequences — see <see cref="SchemaElementState"/>.
    /// </summary>
    SetElementState = 6,

    /// <summary>Rename a table (payload: <c>SchemaRenamePayload</c>). Metadata-only; no row rewrite.</summary>
    RenameTable = 7,

    /// <summary>Rename a column (payload: <c>SchemaRenamePayload</c>). Metadata-only; bumps <c>TableSchema.Version</c>.</summary>
    RenameColumn = 8,

    /// <summary>Rename an index (payload: <c>SchemaRenamePayload</c>). Metadata-only; does not bump <c>TableSchema.Version</c>.</summary>
    RenameIndex = 9,

    /// <summary>
    /// Add a CHECK constraint (payload: <c>SchemaCheckConstraintPayload</c>). Idempotent on apply
    /// (an existing constraint with the same name is replaced). Does not bump <c>TableSchema.Version</c>
    /// because check constraints do not affect row encoding.
    /// </summary>
    AddCheckConstraint = 10,

    /// <summary>
    /// Remove a CHECK constraint (payload: <c>SchemaCheckConstraintPayload</c>). Idempotent on apply —
    /// if the constraint is already absent the operation is a no-op. Does not bump
    /// <c>TableSchema.Version</c>.
    /// </summary>
    DropCheckConstraint = 11,

    /// <summary>
    /// Set or clear the NOT NULL flag and its optional constraint name on a single column
    /// (payload: <c>SchemaSetColumnNotNullPayload</c>). Used for both SET NOT NULL and
    /// DROP NOT NULL. Does not bump <c>TableSchema.Version</c> — the NOT NULL flag is
    /// enforced at write time, not encoded in row bytes.
    /// </summary>
    SetColumnNotNull = 12,

    /// <summary>
    /// Reattach a deferred-dropped (orphaned) table to the live schema under a new name
    /// (payload: <c>SchemaRelinkTablePayload</c>). Unlike <see cref="CreateTable"/>, it preserves the
    /// table's original id, column ids, index definitions, check constraints, <b>and schema version</b>,
    /// and sets a lazy schema-history loader instead of synthesizing a version-0 history — so rows
    /// written under the table's real (post-<c>ALTER</c>) versions still decode against the retained
    /// on-disk history keys. The reattached table reads its retained rows/indexes.
    /// </summary>
    RelinkTable = 13,

    /// <summary>
    /// Set table storage parameters (payload: <c>SchemaSetTableSettingsPayload</c>), e.g.
    /// <c>sql_stats_automatic_collection_enabled</c>. Merged into <c>TableSchema.Settings</c> on apply.
    /// Does not bump <c>TableSchema.Version</c> — settings do not affect row encoding.
    /// </summary>
    SetTableSettings = 14,

    /// <summary>
    /// Attach or remove a free-text comment on a table, column, or index
    /// (payload: <c>SchemaSetCommentPayload</c>). Idempotent on apply — a replay simply overwrites
    /// with the same value, and a target that no longer exists is a no-op rather than a failure, so
    /// a re-delivered entry cannot wedge apply after a later DROP COLUMN. Does not bump
    /// <c>TableSchema.Version</c>: comments do not affect row encoding.
    /// </summary>
    SetComment = 15,

    /// <summary>
    /// Create a non-materialized view (payload: <c>SchemaViewPayload</c>). Materialized views do
    /// <b>not</b> use this op — they are relations and ride <see cref="CreateTable"/> with
    /// <c>Kind = MaterializedView</c>, which is what gives them deferred drop, relink and orphan
    /// reclaim for free.
    /// </summary>
    CreateView = 16,

    /// <summary>
    /// Replace an existing view's definition in place (payload: <c>SchemaViewPayload</c>), preserving
    /// its id so dependents keep resolving. Distinct from <see cref="CreateView"/> because apply must
    /// overwrite rather than reject an existing name.
    /// </summary>
    ReplaceView = 17,

    /// <summary>
    /// Remove a view (payload: <c>SchemaDropViewPayload</c>). Idempotent on apply — a view that is
    /// already gone is a no-op, so a re-delivered entry cannot wedge the apply pipeline.
    /// </summary>
    DropView = 18,

    /// <summary>Rename a view (payload: <c>SchemaRenamePayload</c> with
    /// <c>Kind = SchemaRenameKind.View</c>). Metadata-only; the view's id is unchanged.</summary>
    RenameView = 19,

    /// <summary>
    /// Overwrite a view's stored definition without the user having issued a
    /// <c>CREATE OR REPLACE</c> (payload: <c>SchemaSetViewDefinitionPayload</c>).
    ///
    /// <para>This exists because renaming a base table or column must rewrite every dependent view's
    /// body — CamusDB stores a view as text, so unlike PostgreSQL's OID-keyed parse tree the text
    /// would otherwise go stale and the view would stop resolving. Keeping the rewrite a distinct op
    /// makes it visible in the replicated log and idempotent on replay, rather than hiding it inside
    /// the rename's apply.</para>
    /// </summary>
    SetViewDefinition = 20,

    /// <summary>
    /// Record the outcome of a materialized-view <c>REFRESH</c>: its populated flag and the snapshot
    /// its contents are consistent as of (payload: <c>SchemaSetMatViewStatePayload</c>).
    ///
    /// <para>Must be idempotent on apply. Raft re-delivers, and a replayed completion that flipped a
    /// since-invalidated flag back to populated would leave the cluster claiming data that is not
    /// there. Does not bump <c>TableSchema.Version</c> — neither flag affects row encoding.</para>
    /// </summary>
    SetMaterializedViewState = 21,

    /// <summary>
    /// Replace a base table's physical contents generation, emptying it
    /// (payload: <c>SchemaTruncateTablePayload</c>).
    ///
    /// <para>Apply is a compare-and-swap on <c>StorageId</c> and <c>ContentsGeneration</c>, so a
    /// re-delivered entry performs one transition rather than retiring a second key-space, and an
    /// entry that lost a race against another schema change is refused rather than applied to the
    /// wrong generation. Does <b>not</b> bump <c>TableSchema.Version</c>: emptying a table does not
    /// change how a row is encoded, which is also why nothing may test "did this apply?" by looking
    /// at the version.</para>
    /// </summary>
    TruncateTable = 22,

    /// <summary>
    /// Set the storage strategy of one column (payload: <c>SchemaSetColumnStoragePayload</c>), from
    /// <c>ALTER TABLE ... ALTER COLUMN ... SET STORAGE</c>.
    ///
    /// <para>Idempotent on apply: a replay sets the same value again. Does not bump
    /// <c>TableSchema.Version</c> — a strategy decides only how future rows are written, and a reader
    /// follows the marks each stored cell carries — and it rewrites no stored row.</para>
    /// </summary>
    SetColumnStorage = 23,

    /// <summary>
    /// Create a user sequence (payload: <c>SchemaSequencePayload</c>). The delta adds the catalog
    /// record only; the proposer creates the Kahuna counter around the replication, because apply
    /// runs inside the commit pipeline and must never do storage work.
    ///
    /// <para>Idempotent on apply: a re-delivered create whose payload carries the id already in the
    /// schema is a no-op rather than a name conflict.</para>
    /// </summary>
    CreateSequence = 24,

    /// <summary>
    /// Remove a user sequence (payload: <c>SchemaDropSequencePayload</c>). Idempotent on apply — a
    /// sequence that is already gone is a no-op, so a re-delivered entry cannot wedge the pipeline.
    /// The counter is deleted by the proposer afterwards; a counter left behind by a crash is
    /// unreachable rather than harmful, since nothing in the catalog names its id any more.
    /// </summary>
    DropSequence = 25,

    /// <summary>
    /// Rename a user sequence (payload: <c>SchemaRenamePayload</c> with
    /// <c>Kind = SchemaRenameKind.Sequence</c>). Metadata-only: the counter is named after the
    /// sequence's immutable id, so it does not move, and a column default bound to that id keeps
    /// resolving.
    /// </summary>
    RenameSequence = 26,

    /// <summary>
    /// Change a sequence's parameters or ownership (payload: <c>SchemaAlterSequencePayload</c>).
    /// Carries only the fields the statement named; every other field keeps its recorded value.
    ///
    /// <para>The counter itself is moved by the proposer through Kahuna's sequence update, which is
    /// what makes <c>RESTART</c> and <c>setval</c> safe. This delta records the catalog side so
    /// every node agrees on the parameters.</para>
    /// </summary>
    AlterSequence = 27,

    /// <summary>
    /// Add a foreign key to an existing table (payload: <c>SchemaAddForeignKeyPayload</c>), from
    /// <c>ALTER TABLE ... ADD CONSTRAINT ... FOREIGN KEY</c>. The constraint arrives in
    /// <c>WriteOnly</c>: enforced on both sides from this version on, and validated against the existing
    /// rows before a <see cref="SetElementState"/> makes it <c>Public</c>.
    ///
    /// <para>There is no matching drop op. <c>DROP CONSTRAINT</c> and a failed validation remove the
    /// constraint with <see cref="SetElementState"/> to <c>Absent</c>, which also releases the index it
    /// owned in the same delta.</para>
    ///
    /// <para>The apply checks the definition again by id, and refuses a constraint that would close a
    /// cycle, so a concurrent <c>DROP TABLE</c> of the parent or another <c>ADD CONSTRAINT</c> is
    /// ordered against it in log order. Touches only the child table. Does not bump
    /// <c>TableSchema.Version</c>: a constraint is not part of the row encoding.</para>
    /// </summary>
    AddForeignKey = 28,

    /// <summary>
    /// Add a row trigger to an existing table (payload: <c>SchemaCreateTriggerPayload</c>), from
    /// <c>CREATE TRIGGER</c>. The proposer resolved the extension type and recorded its assembly hash;
    /// the apply stores metadata only and every node binds lazily at the first DML. Touches only the
    /// target table, addressed by name and checked by id. Does not bump <c>TableSchema.Version</c>: a
    /// trigger is not part of the row encoding. Fences writes planned before it, because those did
    /// not fire the trigger.
    /// </summary>
    CreateTrigger = 29,

    /// <summary>
    /// Remove a row trigger from a table (payload: <c>SchemaDropTriggerPayload</c>), from
    /// <c>DROP TRIGGER</c>. Removes a duty, so it fences nothing.
    /// </summary>
    DropTrigger = 30,

    /// <summary>
    /// Install a C# extension in the database (payload: <c>SchemaExtensionPayload</c>), from
    /// <c>CREATE EXTENSION</c>. The proposer resolved the loaded build and recorded its version, hash
    /// and members; the apply stores the record only, and each node binds it to its own loaded
    /// assemblies when a statement resolves a member. Touches no relation, so it does not bump any
    /// <c>TableSchema.Version</c> and fences no writer.
    /// </summary>
    CreateExtension = 31,

    /// <summary>
    /// Replace the installed record of an extension with another version's record (payload:
    /// <c>SchemaExtensionPayload</c>), from <c>ALTER EXTENSION ... UPDATE</c>. Every function,
    /// procedure and trigger of the extension moves to the new build in this one delta.
    /// </summary>
    UpdateExtension = 32,

    /// <summary>
    /// Remove an installed extension from the database (payload: <c>SchemaDropExtensionPayload</c>),
    /// from <c>DROP EXTENSION</c>. The proposer refused the statement while any object depended on
    /// the extension.
    /// </summary>
    DropExtension = 33,

    /// <summary>
    /// Add an inline SQL function to the database (payload: <c>SchemaFunctionPayload</c>), from
    /// <c>CREATE FUNCTION ... LANGUAGE csharp</c>. The payload carries the source text of the body and
    /// its hash, never compiled code: the proposer compiled the body to check it, and every node
    /// compiles it again at its first call. The apply stores the record only, so it never runs the
    /// compiler inside the commit pipeline. Touches no relation, so it bumps no
    /// <c>TableSchema.Version</c> and fences no writer.
    /// </summary>
    CreateFunction = 34,

    /// <summary>
    /// Replace the record of an inline function with another body or signature (payload:
    /// <c>SchemaFunctionPayload</c>), from <c>CREATE OR REPLACE FUNCTION</c>. The function keeps its
    /// creation time and its owner, and its generation goes up by one. Every object that calls the
    /// function sees the new body at its next evaluation.
    /// </summary>
    ReplaceFunction = 35,

    /// <summary>
    /// Remove an inline function from the database (payload: <c>SchemaDropFunctionPayload</c>), from
    /// <c>DROP FUNCTION</c>. The proposer refused the statement while a default, a CHECK constraint, a
    /// view or a materialized view called the function.
    /// </summary>
    DropFunction = 36,

    /// <summary>
    /// Give an inline function to another owner (payload: <c>SchemaSetFunctionOwnerPayload</c>), from
    /// <c>ALTER FUNCTION ... OWNER TO</c>. Changes who may replace and drop the function, and nothing
    /// about what it computes.
    /// </summary>
    SetFunctionOwner = 37,

    /// <summary>
    /// Create a materialized view <c>WITH DATA</c> on the storage of the staging relation its rows were
    /// loaded into (payload: <c>SchemaCreateTablePayload</c> with <c>AdoptStagingTableId</c> set). The
    /// apply is the <see cref="CreateTable"/> apply: it creates the view populated, moves the staging
    /// relation's storage, columns and indexes onto it, and removes the staging relation.
    ///
    /// <para>A separate op so a node on an older build stops at this entry with "Unknown schema
    /// operation" instead of applying it as a plain <see cref="CreateTable"/>. An older build ignores
    /// <c>AdoptStagingTableId</c>, so it would create a populated view over an empty key-space and keep
    /// the staging relation, and reach the same schema version as the other nodes with different
    /// contents. An entry written by a build that sent this as <see cref="CreateTable"/> still applies
    /// the same way.</para>
    /// </summary>
    CreatePopulatedMaterializedView = 38,

    /// <summary>
    /// Announces the schema changes of one explicit transaction before that transaction commits in KV
    /// (payload: <c>SchemaChangeSetPayload</c>). The apply makes nothing visible. It checks that the
    /// schema did not move since the transaction made its first schema change, dry-runs every delta of
    /// the change set, and records the change set as pending. While a change set is pending, the apply
    /// refuses every other schema change of the database, so the publish that follows applies onto the
    /// exact schema the dry run used.
    ///
    /// <para>A pending change set ends with exactly one <see cref="PublishChangeSet"/> or
    /// <see cref="AbortChangeSet"/>. The decision key <c>{dbId}/meta/ddlcommit:{id}</c>, which the
    /// transaction writes in its own KV commit, decides which one.</para>
    /// </summary>
    PendingChangeSet = 39,

    /// <summary>
    /// Makes a pending change set visible (payload: <c>SchemaChangeSetDecisionPayload</c>). The apply
    /// runs every delta of the change set in order, inside this one schema version. A publish for a
    /// change set that is no longer pending is a no-op, so a resolver and the committing node can both
    /// propose it.
    /// </summary>
    PublishChangeSet = 40,

    /// <summary>
    /// Removes a pending change set without applying it (payload:
    /// <c>SchemaChangeSetDecisionPayload</c>). A no-op for a change set that is no longer pending.
    /// </summary>
    AbortChangeSet = 41,

    /// <summary>
    /// Add an inline procedure to the database (payload: <c>SchemaProcedurePayload</c>), from <c>CREATE
    /// PROCEDURE ... LANGUAGE csharp</c>. As for <see cref="CreateFunction"/>, the payload carries the source
    /// text and never compiled code, and the apply stores the record only.
    ///
    /// <para>A node on an older build stops at the four procedure ops with "Unknown schema operation", so their
    /// statements are refused while a node that answers runs such a build.</para>
    /// </summary>
    CreateProcedure = 42,

    /// <summary>
    /// Replace the record of an inline procedure with another body or other parameters (payload:
    /// <c>SchemaProcedurePayload</c>), from <c>CREATE OR REPLACE PROCEDURE</c>. The procedure keeps its
    /// creation time and its owner, and its generation goes up by one.
    /// </summary>
    ReplaceProcedure = 43,

    /// <summary>
    /// Remove an inline procedure from the database (payload: <c>SchemaDropProcedurePayload</c>), from
    /// <c>DROP PROCEDURE</c>. No schema object can call a procedure, so nothing can depend on it.
    /// </summary>
    DropProcedure = 44,

    /// <summary>
    /// Give an inline procedure to another owner (payload: <c>SchemaSetProcedureOwnerPayload</c>), from
    /// <c>ALTER PROCEDURE ... OWNER TO</c>. It also changes whose rights the SQL of the body runs with.
    /// </summary>
    SetProcedureOwner = 45,

    /// <summary>
    /// Change whether every user may execute the members of an installed extension (payload:
    /// <c>SchemaSetPublicExecutePayload</c>), from <c>GRANT</c> or <c>REVOKE EXECUTE ON EXTENSION ...
    /// PUBLIC</c>. Changes who may call the extension, and nothing about what it computes.
    ///
    /// <para>A separate op, not a field of <see cref="UpdateExtension"/>: a node on an older build does not
    /// know the field, and would apply the update and go on to let every user call the function. It stops at
    /// this op with "Unknown schema operation" instead. The same holds for
    /// <see cref="SetFunctionPublicExecute"/> and <see cref="SetProcedurePublicExecute"/>.</para>
    /// </summary>
    SetExtensionPublicExecute = 46,

    /// <summary>
    /// Change whether every user may call an inline function (payload:
    /// <c>SchemaSetPublicExecutePayload</c>), from <c>GRANT</c> or <c>REVOKE EXECUTE ON FUNCTION ...
    /// PUBLIC</c>.
    /// </summary>
    SetFunctionPublicExecute = 47,

    /// <summary>
    /// Change whether every user may call an inline procedure (payload:
    /// <c>SchemaSetPublicExecutePayload</c>), from <c>GRANT</c> or <c>REVOKE EXECUTE ON PROCEDURE ...
    /// PUBLIC</c>.
    /// </summary>
    SetProcedurePublicExecute = 48,

    /// <summary>
    /// Create a schema edition (payload: <c>SchemaBeginEditionPayload</c>), from <c>BEGIN EDITION</c>. Only
    /// the first delta of a change set: the deltas after it, up to the <see cref="SetEditionState"/> that
    /// ends the block, are recorded as the migration of the new edition. Refused while another migration
    /// is live, and for a name the database used before.
    ///
    /// <para>A node on an older build stops at this op with "Unknown schema operation", so <c>BEGIN EDITION</c> is
    /// refused until every node answers that its build knows the edition ops.</para>
    /// </summary>
    BeginEdition = 49,

    /// <summary>
    /// Move editions to new states (payload: <c>SchemaEditionStatePayload</c>): the end of the block that
    /// created an edition, and each step of its completion and its rollback. Refused when an edition is not
    /// in the state the proposer expected, so a stale proposal changes nothing.
    /// </summary>
    SetEditionState = 50,

    /// <summary>
    /// Set or clear the deadline of an edition (payload: <c>SchemaEditionDeadlinePayload</c>), from
    /// <c>ALTER DATABASE … ALTER EDITION … SET (DEADLINE = …)</c>. The proposer computes the absolute time.
    /// </summary>
    SetEditionDeadline = 51,

    /// <summary>
    /// Set or clear the <c>UsingExpression</c> of one column (payload: <c>SchemaColumnUsingPayload</c>). An
    /// edition block sets it on a column that it drops with <c>DOWN USING</c>, or on the old column of
    /// <c>ALTER COLUMN … TYPE</c>; the completion and the rollback clear it. It changes how writers write the
    /// table, so it fences the open writers of the table (<c>WriteShapeDeltaRules</c>). The peer check of
    /// <c>BEGIN EDITION</c> requires each node to know this op.
    /// </summary>
    SetColumnUsing = 52,

    /// <summary>
    /// Close the previous edition of an active migration to requests, because the deadline of the new edition
    /// passed (payload: <c>SchemaEditionRefusalPayload</c>). Only the schema leader proposes it, from its own
    /// clock; every other node applies the delta and never reads a clock. It applies only while the edition is
    /// still active with the same deadline, so a proposal that a new deadline or a lifecycle step overtook
    /// changes nothing. <c>SetEditionDeadline</c> takes the refusal back.
    /// </summary>
    RefusePreviousEdition = 53,

    /// <summary>
    /// Take old finished editions out of <c>SHOW EDITIONS</c> (payload: <c>SchemaEditionForgetPayload</c>). The
    /// proposer picks the oldest <c>Retired</c> and <c>RolledBack</c> records past the history limit after a
    /// completion or a rollback. Each record stays in the catalog with <c>Forgotten</c> set, so its name stays
    /// reserved and its number is never given again. A record that is not finished is skipped, the same way on every
    /// node.
    /// </summary>
    ForgetEditions = 54
}

