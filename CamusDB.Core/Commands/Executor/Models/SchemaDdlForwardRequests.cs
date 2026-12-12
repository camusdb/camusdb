
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsExecutor.Models;

// Serialization DTOs for the /internal/schema-ddl/* HTTP forwarding endpoints.
// Separate from the core ticket structs to avoid coupling System.Text.Json
// constructor-matching constraints to the internal command model.

public sealed class ColumnInfoRequest
{
    public string Name { get; set; } = "";
    public ColumnType Type { get; set; }
    public bool NotNull { get; set; }
    public ColumnValue? Default { get; set; }
    public int? MaxLength { get; set; }

    /// <summary>The declared integer width in bits, or null for int64. Without it a forwarded CREATE TABLE would lose the range check.</summary>
    public int? IntegerBits { get; set; }

    public ColumnType? ArrayElementType { get; set; }

    /// <summary>Name of a nullary volatile function default (e.g. <c>gen_uuid_v7</c>); null when absent.</summary>
    public string? DefaultFunction { get; set; }

    /// <summary>
    /// Immutable id of the sequence this column's default draws from; null when absent. Without it
    /// a forwarded CREATE TABLE would rebuild the column on the leader with no sequence default.
    /// </summary>
    public string? DefaultSequenceId { get; set; }

    /// <summary>True for <c>GENERATED ALWAYS AS IDENTITY</c>: the leader must refuse a supplied value too.</summary>
    public bool IdentityAlways { get; set; }

    /// <summary>
    /// The identity kind the parser saw, for a forwarded statement whose owned sequence the leader
    /// has still to create. Null when the column is not an identity column.
    /// </summary>
    public ColumnIdentityKind? Identity { get; set; }

    /// <summary>
    /// The sequence name written in <c>DEFAULT nextval('…')</c>, for a forwarded statement whose
    /// default the leader has still to resolve to a sequence id. Null when the default is not a
    /// sequence. Without it the leader would build the column with no default at all.
    /// </summary>
    public string? DefaultSequenceName { get; set; }

    /// <summary>Name of a <c>CONSTRAINT name NOT NULL</c> declared on the column; null for bare NOT NULL.</summary>
    public string? NotNullConstraintName { get; set; }

    /// <summary>Inline column comment; null when none was declared. Without it a forwarded
    /// CREATE TABLE / ADD COLUMN would silently drop the comment on the leader.</summary>
    public string? Comment { get; set; }

    /// <summary>Inline column storage strategy; null when none was declared. Without it a forwarded
    /// CREATE TABLE / ADD COLUMN would silently reset the column to the default strategy.</summary>
    public ColumnStorageStrategy? Storage { get; set; }
}

/// <summary>
/// Wire form of a table-level (or desugared column-level) CHECK constraint carried on a
/// forwarded CREATE TABLE. Without this the leader would rebuild the table with no checks.
/// </summary>
public sealed class CheckConstraintInfoRequest
{
    public string Name { get; set; } = "";
    public string Expression { get; set; } = "";
    public string[] ReferencedColumns { get; set; } = [];
}

/// <summary>
/// Wire form of a foreign key carried on a forwarded CREATE TABLE. Every field of
/// <see cref="ForeignKeyInfo"/> is here, including the clauses that are refused: the leader validates
/// the ticket again, and a clause dropped on the wire would turn a refused statement into an accepted
/// one. Without this the leader would build the table with no constraint at all.
/// </summary>
public sealed class ForeignKeyInfoRequest
{
    public string Name { get; set; } = "";
    public string[] Columns { get; set; } = [];
    public string ReferencedTable { get; set; } = "";

    /// <summary>Empty means the parent's primary key.</summary>
    public string[] ReferencedColumns { get; set; } = [];

    public ForeignKeyAction OnDelete { get; set; }
    public ForeignKeyAction OnUpdate { get; set; }
    public ForeignKeyMatch Match { get; set; }
    public bool Deferrable { get; set; }
    public bool InitiallyDeferred { get; set; }
}

public sealed class ColumnIndexInfoRequest
{
    public string Name { get; set; } = "";
    public OrderType Order { get; set; }

    /// <summary>
    /// The SQL text of an expression key part (<c>ColumnIndexInfo.Expression</c>), or null for a
    /// column. Without it a forwarded expression index reaches the leader as a column named "".
    /// </summary>
    public string? Expression { get; set; }
}

public sealed class ConstraintInfoRequest
{
    public ConstraintType Type { get; set; }
    public string Name { get; set; } = "";
    public ColumnIndexInfoRequest[] Columns { get; set; } = [];

    /// <summary>Inline comment on a <c>KEY</c> / <c>UNIQUE KEY</c>; null when none was declared.</summary>
    public string? Comment { get; set; }
}

public sealed class ForwardCreateTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public ColumnInfoRequest[] Columns { get; set; } = [];
    public ConstraintInfoRequest[] Constraints { get; set; } = [];
    public CheckConstraintInfoRequest[] CheckConstraints { get; set; } = [];
    public ForeignKeyInfoRequest[] ForeignKeys { get; set; } = [];
    public bool IfNotExists { get; set; }

    /// <summary>Inline table-level comment (<c>) COMMENT '…'</c>); null when none was declared.</summary>
    public string? Comment { get; set; }
}

public sealed class ForwardAlterTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public AlterTableOperation Operation { get; set; }
    public ColumnInfoRequest Column { get; set; } = new();
    public string? NewName { get; set; }
}

public sealed class ForwardAlterIndexRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string IndexName { get; set; } = "";
    public ColumnIndexInfoRequest[] Columns { get; set; } = [];
    public AlterIndexOperation Operation { get; set; }
    public bool IfNotExists { get; set; }

    /// <summary>Carries <c>AlterIndexTicket.IfExists</c> (<c>DROP INDEX IF EXISTS</c>) to the leader.</summary>
    public bool IfExists { get; set; }

    public string? NewName { get; set; }

    /// <summary>
    /// Carries <c>AlterIndexTicket.IncludeColumns</c> to the leader. Without it a forwarded
    /// <c>CREATE INDEX … INCLUDE (…)</c> builds an index that does not cover, and nothing reports it.
    /// </summary>
    public string[] IncludeColumns { get; set; } = [];
}

public sealed class ForwardDropTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public bool IfExists { get; set; }
    public bool Force { get; set; }

    /// <summary>Carries <c>DropTableTicket.AllowMaterializedView</c> to the leader.</summary>
    public bool AllowMaterializedView { get; set; }

    /// <summary>Carries <c>DropTableTicket.ExpectedTableId</c> to the leader. Null when unset.</summary>
    public string? ExpectedTableId { get; set; }
}

public sealed class ForwardTruncateTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";

    /// <summary>
    /// Whether <c>RESTART IDENTITY</c> was written. Carried because the leader is the node that
    /// moves the counters; without it a forwarded truncate would empty the table and silently
    /// leave every identity sequence climbing.
    /// </summary>
    public bool RestartIdentity { get; set; }
}

public sealed class ForwardRelinkTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string NewTableName { get; set; } = "";
    public string OrphanTableId { get; set; } = "";
}

public sealed class ForwardAlterConstraintRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string ConstraintName { get; set; } = "";
    public string? Expression { get; set; }
    public string[]? ReferencedColumns { get; set; }
    public AlterConstraintOperation Operation { get; set; }

    /// <summary>Target column for SET/DROP NOT NULL; null for CHECK add/drop. Without it the
    /// leader cannot resolve the column and the NOT NULL alter fails.</summary>
    public string? ColumnName { get; set; }

    /// <summary>Target strategy for SET STORAGE; null for every other operation.</summary>
    public ColumnStorageStrategy? Storage { get; set; }

    /// <summary>
    /// The constraint for ADD FOREIGN KEY, by name, as the statement wrote it; null for every other
    /// operation. The leader resolves the names against its own schema.
    /// </summary>
    public ForeignKeyInfoRequest? ForeignKey { get; set; }
}

public sealed class ForwardRenameTableRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public string TableName { get; set; } = "";
    public string NewName { get; set; } = "";

    /// <summary>Carries <c>RenameTableTicket.AllowMaterializedView</c> to the leader.</summary>
    public bool AllowMaterializedView { get; set; }
}

/// <summary>
/// Wire form of a <c>COMMENT ON TABLE/COLUMN/INDEX</c> forwarded to the schema leader.
/// <see cref="Comment"/> is nullable on purpose and its null-vs-empty distinction is load-bearing:
/// null means <c>IS NULL</c> (remove the comment), <c>""</c> means <c>IS ''</c> (store an empty one).
/// <c>COMMENT ON DATABASE</c> is never forwarded through here — it is a plain registry write.
/// </summary>
public sealed class ForwardCommentRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public CommentTarget Target { get; set; }
    public string TableName { get; set; } = "";

    /// <summary>Column or index name; null when <see cref="Target"/> is Table.</summary>
    public string? ElementName { get; set; }

    public string? Comment { get; set; }
}

public sealed class SchemaDdlForwardResponse
{
    // "ok" | "not-leader" | "failed"
    public string Status { get; set; } = "";
    public bool Applied { get; set; }
    public string? Code { get; set; }
    public string? Message { get; set; }

    /// <summary>
    /// For a forwarded schema change: the schema version it was committed at, which the follower
    /// waits to apply before it answers. Null for every other forward.
    /// </summary>
    public long? Version { get; set; }
}

/// <summary>
/// A schema change a follower built and checked itself, forwarded to the schema leader; see
/// <see cref="ISchemaDdlForwarder.ForwardSchemaDeltaAsync"/>. The timestamp travels as its three parts.
/// </summary>
public sealed class ForwardSchemaDeltaRequest
{
    public string OperationId { get; set; } = "";
    public string DatabaseName { get; set; } = "";
    public int Op { get; set; }
    public byte[] Payload { get; set; } = [];
    public int TsNode { get; set; }
    public long TsPhysical { get; set; }
    public uint TsCounter { get; set; }
}

/// <summary>
/// Payload for the follower→leader schema-apply acknowledgement. A follower posts this
/// to the leader's <c>/internal/schema-ddl/schema-ack</c> endpoint after applying each
/// schema version, so the leader's <c>SchemaAckTracker</c> observes real follower progress.
/// </summary>
public sealed class SchemaAckRequest
{
    public string Database { get; set; } = "";
    public string NodeEndpoint { get; set; } = "";

    /// <summary>
    /// The highest version the node applied with no write-shape fence at or below it that still waits.
    /// A node that predates <see cref="AppliedVersion"/> sends and reads only this field, with this
    /// meaning, so it stays the conservative value.
    /// </summary>
    public long AppliedSchemaVersion { get; set; }

    /// <summary>The version the node applied. Null from a node that predates the field.</summary>
    public long? AppliedVersion { get; set; }

    /// <summary>The write-shape fences of the node that still wait for commits in flight.</summary>
    public List<SchemaWriteFenceMessage>? UnsettledFences { get; set; }
}

/// <summary>
/// One write-shape fence that still waits, as the ack and the probe answer carry it: the schema
/// version that stamped the tables, and their ids. Null <see cref="TableIds"/> means every table.
/// </summary>
public sealed class SchemaWriteFenceMessage
{
    public long Version { get; set; }
    public List<string>? TableIds { get; set; }

    /// <summary>
    /// True when every commit the fence waits for was left without an outcome and no attempt of it runs.
    /// False from a node that predates the field, and the gate then waits for the fence as before.
    /// </summary>
    public bool Stalled { get; set; }
}

/// <summary>
/// Payload of the proposer→peer pull probe. A DDL proposer posts this to a peer's
/// <c>/internal/schema-ddl/schema-applied</c> endpoint to learn which schema version of the
/// database that peer has applied, when no pushed ack from it has arrived.
/// </summary>
public sealed class SchemaAppliedProbeRequest
{
    public string Database { get; set; } = "";
}

/// <summary>
/// Answer to <see cref="SchemaAppliedProbeRequest"/>. <see cref="Open"/> is false when the answering
/// node does not hold the database open, in which case <see cref="AppliedSchemaVersion"/> is 0 and
/// meaningless. <see cref="Status"/> is <c>"ok"</c> when the node answered for itself and
/// <c>"failed"</c> when it could not (no cluster node in the process).
/// </summary>
public sealed class SchemaAppliedProbeResponse
{
    public string Status { get; set; } = "";
    public bool Open { get; set; }

    /// <summary>As <see cref="SchemaAckRequest.AppliedSchemaVersion"/>.</summary>
    public long AppliedSchemaVersion { get; set; }

    /// <summary>The version the node applied. Null from a node that predates the field.</summary>
    public long? AppliedVersion { get; set; }

    /// <summary>The write-shape fences of the node that still wait for commits in flight.</summary>
    public List<SchemaWriteFenceMessage>? UnsettledFences { get; set; }
}

/// <summary>
/// One extension build a node loaded at boot, as the extension peer probe reports it: the manifest
/// name and version, the SHA-256 of the assembly bytes, and the hash of its dependency files. A node
/// that predates the dependency hash leaves <see cref="DependenciesSha256"/> empty, and the asking node
/// then compares the assembly hash only.
/// </summary>
public sealed class LoadedExtensionProbeEntry
{
    public string Name { get; set; } = "";
    public string Version { get; set; } = "";
    public string Sha256 { get; set; } = "";
    public string DependenciesSha256 { get; set; } = "";
}

/// <summary>
/// Answer of a node's <c>/internal/schema-ddl/loaded-extensions</c> endpoint: every extension build it
/// loaded at boot. <see cref="Status"/> is <c>"ok"</c> when the node answered for itself.
/// </summary>
public sealed class LoadedExtensionsProbeResponse
{
    public string Status { get; set; } = "";
    public List<LoadedExtensionProbeEntry> Extensions { get; set; } = [];
}

/// <summary>
/// Answer of a node's <c>/internal/schema-ddl/schema-ops</c> endpoint: the highest schema op its build knows, as
/// an integer (<c>SchemaOpsPeerGate.ThisBuild</c>). <see cref="Status"/> is <c>"ok"</c> when the node answered for
/// itself. A node of a build before the endpoint answers HTTP 404, which the asking node reads as an older build.
/// </summary>
public sealed class SchemaOpsProbeResponse
{
    public string Status { get; set; } = "";
    public int HighestSchemaOp { get; set; }
}
