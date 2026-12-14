/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kommander.Time;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// One schema edition of a database, persisted under <c>{dbId}/meta/edition:{number}</c>.
///
/// <para>An instance is never changed after it is published. An edition delta builds a new record and a
/// new <see cref="SchemaEditions"/> object, so a reader that holds the old object sees one consistent
/// state. The setters exist for the JSON reader only.</para>
///
/// <para>Every time in the record comes from the proposer of the delta. The applier never reads a clock,
/// so a replay or a re-delivered entry gives the same record on every node.</para>
/// </summary>
public sealed class EditionRecord
{
    /// <summary>The number of the edition, monotonic in the database. The implicit baseline edition is 0.</summary>
    public long Number { get; set; }

    /// <summary>The name a request selects the edition with (<c>database@name</c>). Unique in the database, and never used again.</summary>
    public string Name { get; set; } = "";

    public EditionState State { get; set; }

    /// <summary>The number of the edition this one was created from, or null for the baseline edition.</summary>
    public long? ParentNumber { get; set; }

    /// <summary>The time of the transaction that created the edition. Zero for the baseline edition.</summary>
    public HLCTimestamp CreatedAt { get; set; }

    /// <summary>The time of the last change of <see cref="State"/>.</summary>
    public HLCTimestamp StateChangedAt { get; set; }

    /// <summary>
    /// The time after which the previous edition stops accepting requests, or <see cref="HLCTimestamp.Zero"/>
    /// when the edition has no deadline. Only the leader acts on it, through a delta; no node decides from
    /// its own clock.
    /// </summary>
    public HLCTimestamp Deadline { get; set; }

    /// <summary>
    /// The time at which the previous edition stopped taking requests because <see cref="Deadline"/> passed, or
    /// <see cref="HLCTimestamp.Zero"/> while it takes them. Set by the schema leader through a delta
    /// (<c>SchemaOp.RefusePreviousEdition</c>), and cleared by a new deadline. It has an effect only while the
    /// edition is <see cref="EditionState.Active"/>: a completion retires the previous edition, and a rollback
    /// gives every request to it again.
    /// </summary>
    public HLCTimestamp PreviousRefusedAt { get; set; }

    /// <summary>True while the deadline of this active edition closes the previous edition to requests.</summary>
    internal bool RefusesPrevious => State == EditionState.Active && !PreviousRefusedAt.IsNull();

    /// <summary>The error that stopped the lifecycle job of the edition, or null.</summary>
    public string? LastError { get; set; }

    /// <summary>
    /// True for a finished edition (<see cref="EditionState.Retired"/> or <see cref="EditionState.RolledBack"/>) that
    /// the history limit took out of <c>SHOW EDITIONS</c> (<c>SchemaOp.ForgetEditions</c>). The record stays, so its
    /// name stays reserved: a client that still names the edition is refused, and no new edition takes the name.
    /// </summary>
    public bool Forgotten { get; set; }

    /// <summary>
    /// What the migration of this edition changed, while the migration is live: from the block that created
    /// the edition until its completion or its rollback ends. Null on every other record. See
    /// <see cref="EditionMigration"/>.
    /// </summary>
    public EditionMigration? Migration { get; set; }

    /// <summary>True for a state in which the migration of the edition is live.</summary>
    internal bool IsMigrating => State is EditionState.Starting or EditionState.Active or EditionState.Completing or EditionState.RollingBack;

    internal EditionRecord With(
        EditionState? state = null, HLCTimestamp? stateChangedAt = null, HLCTimestamp? deadline = null,
        string? lastError = null, bool clearError = false, EditionMigration? migration = null, bool clearMigration = false,
        HLCTimestamp? previousRefusedAt = null, bool? forgotten = null) => new()
    {
        Number = Number,
        Name = Name,
        State = state ?? State,
        ParentNumber = ParentNumber,
        CreatedAt = CreatedAt,
        StateChangedAt = stateChangedAt ?? StateChangedAt,
        Deadline = deadline ?? Deadline,
        PreviousRefusedAt = previousRefusedAt ?? PreviousRefusedAt,
        LastError = clearError ? null : lastError ?? LastError,
        Migration = clearMigration ? null : migration ?? Migration,
        Forgotten = forgotten ?? Forgotten,
    };
}

/// <summary>The kind of a relation that a migration renamed, introduced or dropped.</summary>
public enum EditionRelationKind
{
    /// <summary>A table or a materialized view: both are in <c>Schema.Tables</c>.</summary>
    Table = 0,
    View = 1,
    Sequence = 2,
}

/// <summary>
/// What the migration of an edition changed. The catalog (<c>Schema.Tables</c>, <c>Views</c>,
/// <c>Sequences</c>) describes the new edition. The previous edition is the catalog plus this data:
///
/// <list type="bullet">
/// <item>a relation in <see cref="IntroducedIds"/> does not exist in the previous edition;</item>
/// <item>a relation in <see cref="RenamedRelations"/> has its previous name there;</item>
/// <item>a column in <see cref="RenamedColumns"/> has its previous name there;</item>
/// <item>a column in <see cref="IntroducedColumns"/> is hidden there;</item>
/// <item>an index in <see cref="RenamedIndexes"/> has its previous name there.</item>
/// </list>
///
/// <para>A relation that the migration dropped is renamed to a hidden name
/// (<see cref="EditionNames.RetiredName"/>) that no SQL identifier can spell, and its previous name is in
/// <see cref="RenamedRelations"/>. So it stays in the catalog maps, with its storage, its meta key and its
/// checkpoints, and the new edition cannot reach it. The completion drops it with an ordinary drop delta;
/// the rollback renames it back. A column that the migration dropped is renamed in the same way
/// (<see cref="EditionNames.RetiredColumnName"/>): its name is hidden, so the new edition cannot read it, and
/// every writer still keeps it with its default (see <c>SchemaElementStateRules.IsReadable</c>).</para>
///
/// <para>The lists are replaced, never changed in place, for the reason <see cref="EditionRecord"/> gives.</para>
/// </summary>
public sealed class EditionMigration
{
    /// <summary>
    /// True from the first delta of the block that creates the edition until its last one. While it is
    /// true, every applied delta of the block is recorded here. The two deltas are in one change set, so no
    /// delta from outside the block applies while it is true.
    /// </summary>
    public bool Recording { get; set; }

    /// <summary>The ids of the relations that the migration created.</summary>
    public List<string> IntroducedIds { get; set; } = [];

    /// <summary>The relations that the migration renamed or dropped, with their names in the previous edition.</summary>
    public List<EditionRenamedRelation> RenamedRelations { get; set; } = [];

    /// <summary>The columns that the migration renamed or dropped, with their names in the previous edition.</summary>
    public List<EditionRenamedColumn> RenamedColumns { get; set; } = [];

    /// <summary>
    /// The columns that the migration added to a table that the previous edition also uses. The previous
    /// edition holds each one under a hidden name, so its requests cannot read or name it, and its writes give
    /// it its default. A column of a table that the migration created is not listed: the whole table is new.
    /// </summary>
    public List<EditionIntroducedColumn> IntroducedColumns { get; set; } = [];

    /// <summary>
    /// The indexes that the migration renamed, with their names in the previous edition. <c>ALTER COLUMN … TYPE</c>
    /// renames the index that it replaces to a hidden name (<see cref="EditionNames.RetiredIndexName"/>) and its copy
    /// to the name of that index, so the copy is listed with its build name
    /// (<see cref="EditionNames.ReplacementIndexName"/>) as its previous name. The completion drops each listed index
    /// with a retired name, and the rollback drops each listed copy and renames the others back.
    /// </summary>
    public List<EditionRenamedIndex> RenamedIndexes { get; set; } = [];

    internal bool IsEmpty =>
        IntroducedIds.Count == 0 && RenamedRelations.Count == 0 && RenamedColumns.Count == 0 && IntroducedColumns.Count == 0
        && RenamedIndexes.Count == 0;
}

/// <summary>A relation that a migration renamed or dropped, and its name in the previous edition.</summary>
public sealed class EditionRenamedRelation
{
    public EditionRelationKind Kind { get; set; }

    public string Id { get; set; } = "";

    public string PreviousName { get; set; } = "";
}

/// <summary>A column that a migration renamed, and its name in the previous edition.</summary>
public sealed class EditionRenamedColumn
{
    public string TableId { get; set; } = "";

    public string ColumnId { get; set; } = "";

    public string PreviousName { get; set; } = "";
}

/// <summary>An index that a migration renamed, and its name in the previous edition.</summary>
public sealed class EditionRenamedIndex
{
    public string TableId { get; set; } = "";

    public string IndexId { get; set; } = "";

    public string PreviousName { get; set; } = "";
}

/// <summary>A column that a migration added to a table that the previous edition also uses.</summary>
public sealed class EditionIntroducedColumn
{
    public string TableId { get; set; } = "";

    public string ColumnId { get; set; } = "";
}
