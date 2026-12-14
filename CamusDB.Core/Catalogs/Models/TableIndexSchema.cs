/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// Definition of an index. Serves two roles:
/// <list type="bullet">
///   <item>
///     <b>Persisted</b> — stored inside <see cref="TableSchema.Indexes"/> (the replicated
///     per-table schema). Carries <see cref="Id"/> (immutable), <see cref="ColumnIds"/>
///     (immutable column IDs, rename-safe), <see cref="StartOffset"/> (backfill checkpoint),
///     and <see cref="State"/>. <see cref="Columns"/> is an empty array in this form; it is
///     resolved to column names at table-open time via <c>TableOpener</c>.
///   </item>
///   <item>
///     <b>In-memory (query/DML)</b> — stored in <c>TableDescriptor.Indexes</c>. Has
///     <see cref="Columns"/> (resolved names); <see cref="ColumnIds"/> is null for entries
///     constructed from the legacy <c>SystemSchema</c> path.
///   </item>
/// </list>
/// </summary>
public sealed class TableIndexSchema
{
    /// <summary>
    /// Immutable unique identifier of the index. Null only for entries built from legacy code
    /// paths; all new entries carry an Id.
    /// </summary>
    public string? Id { get; }

    /// <summary>
    /// The name of the index (matches the key in TableDescriptor.Indexes).
    /// </summary>
    public string Name { get; }

    /// <summary>
    /// Resolved column names, populated at table-open time. Empty when this instance is
    /// persisted inside <see cref="TableSchema.Indexes"/> (column IDs are stored in
    /// <see cref="ColumnIds"/> and resolved by <c>TableOpener</c>).
    /// </summary>
    public string[] Columns { get; }

    /// <summary>
    /// Immutable column IDs. Populated in the persisted form inside
    /// <see cref="TableSchema.Indexes"/>; null in in-memory query-time entries constructed
    /// from the legacy path.
    /// </summary>
    public string[]? ColumnIds { get; }

    /// <summary>
    /// Per-column sort direction, positionally aligned with <see cref="ColumnIds"/> in the
    /// persisted form and with <see cref="Columns"/> in the in-memory form. A <c>null</c> array
    /// means every column is <see cref="OrderType.Ascending"/> — which is how every index
    /// persisted before mixed-direction indexes existed loads, so the on-disk/replicated format
    /// stays backward-compatible. Use <see cref="DirectionAt"/> rather than indexing this
    /// directly so the null (all-ascending) case is handled uniformly.
    /// </summary>
    public OrderType[]? ColumnDirections { get; }

    /// <summary>
    /// Immutable column IDs of the index's stored/payload (INCLUDE) columns, if any. These are
    /// non-key columns materialized into every index entry's value so a covering scan can return
    /// them without a primary-row fetch. Populated in the persisted form; null when the index has
    /// no INCLUDE columns (the common, backward-compatible case). Never overlaps
    /// <see cref="ColumnIds"/>. See <see cref="IncludeColumns"/> for the resolved names.
    /// </summary>
    public string[]? IncludeColumnIds { get; }

    /// <summary>
    /// Resolved names of the stored/payload (INCLUDE) columns, positionally aligned with
    /// <see cref="IncludeColumnIds"/>. Empty in the persisted form; resolved at table-open time by
    /// <c>TableOpener</c>, exactly like <see cref="Columns"/>. Empty when the index has no INCLUDE
    /// columns.
    /// </summary>
    public string[] IncludeColumns { get; }

    /// <summary>
    /// True when this index carries stored/payload (INCLUDE) columns, i.e. its entry value holds
    /// more than the row id. Drives whether the value codec appends an include tuple and whether a
    /// covering scan can source non-key columns from the index.
    /// </summary>
    public bool HasIncludeColumns => IncludeColumns.Length > 0 || (IncludeColumnIds is { Length: > 0 });

    /// <summary>
    /// The type of index
    /// </summary>
    public IndexType Type { get; }

    /// <summary>
    /// Online schema-change state of the index.
    /// </summary>
    public SchemaElementState State { get; }

    /// <summary>
    /// Last row-id checkpoint completed by an online index backfill (mirrors
    /// <c>DatabaseIndexObject.StartOffset</c>).
    /// </summary>
    public string? StartOffset { get; }

    /// <summary>
    /// Free-text description attached via <c>COMMENT ON INDEX</c> or an inline
    /// <c>KEY … COMMENT '…'</c>. Null means no comment; an empty string is a present-but-empty
    /// comment. Carried on <b>both</b> forms of this type: <c>SHOW CREATE TABLE</c> renders from the
    /// in-memory <c>TableDescriptor.Indexes</c> projection, so a comment threaded only into the
    /// persisted form would never be visible.
    /// </summary>
    public string? Comment { get; }

    /// <summary>
    /// Id of the foreign key that the engine created this index for, or null for every index a user
    /// created. A foreign key needs an index that leads with its referencing columns; when the table
    /// has none, the engine adds one and marks it here. The mark is what lets <c>DROP CONSTRAINT</c>
    /// drop the index with its constraint while it keeps an index the user made, and lets
    /// <c>SHOW CREATE TABLE</c> leave the index out, because running the constraint again recreates it.
    /// Carried on both forms of this type, so every site that rebuilds an instance must pass it on.
    /// </summary>
    public string? OwnerConstraintId { get; }

    /// <summary>
    /// The expression key parts of an expression index, in the persisted form inside
    /// <see cref="TableSchema.Indexes"/>; null for an index whose key holds only columns, which is
    /// every index persisted before expression indexes existed. At each part's position,
    /// <see cref="ColumnIds"/> holds <see cref="IndexKeyExpression.ColumnIdMarker"/>. Carried on both
    /// forms, so every site that rebuilds an instance must pass it on.
    /// </summary>
    public IndexKeyExpression[]? KeyExpressions { get; }

    /// <summary>
    /// The bound expression key parts of the in-memory form, positionally aligned with
    /// <see cref="Columns"/>: null at a column position, and null as a whole for an index without
    /// expressions. Built by <c>TableOpener</c> from <see cref="KeyExpressions"/> against the current
    /// column names. Never persisted.
    /// </summary>
    [JsonIgnore]
    public BoundIndexExpression?[]? Expressions { get; }

    /// <summary>True when at least one key part of this index is an expression.</summary>
    [JsonIgnore]
    public bool HasExpressions => Expressions is not null || KeyExpressions is { Length: > 0 };

    /// <summary>
    /// The bound expression at key position <paramref name="position"/> of the in-memory form, or
    /// null when that position is a column.
    /// </summary>
    public BoundIndexExpression? ExpressionAt(int position)
    {
        BoundIndexExpression?[]? expressions = Expressions;
        if (expressions is null || position < 0 || position >= expressions.Length)
            return null;

        return expressions[position];
    }

    /// <summary>
    /// Stable identifier used as the Kahuna key segment for this index's data. Returns
    /// <see cref="Id"/> when set (all indexes created after the stable-ID migration carry it);
    /// falls back to <see cref="Name"/> for legacy entries that pre-date the migration.
    /// Using the immutable ID rather than the mutable name ensures that a RENAME INDEX
    /// operation does not require rewriting any stored KV data — the physical keys are stable.
    /// </summary>
    public string KvId => Id ?? Name;

    /// <summary>
    /// Sort direction of the index column at position <paramref name="position"/>, defaulting to
    /// <see cref="OrderType.Ascending"/> when <see cref="ColumnDirections"/> is null (the
    /// backward-compatible all-ascending form) or when the position is out of range.
    /// </summary>
    public OrderType DirectionAt(int position)
    {
        OrderType[]? directions = ColumnDirections;
        if (directions is null || position < 0 || position >= directions.Length)
            return OrderType.Ascending;

        return directions[position];
    }

    /// <summary>
    /// Constructs an in-memory (query/DML) entry with resolved column names.
    /// Used by <c>TableOpener</c> when building <c>TableDescriptor.Indexes</c>.
    /// The optional <paramref name="id"/> propagates the schema-assigned immutable identifier
    /// so that <see cref="KvId"/> resolves to the stable ID rather than the mutable name.
    /// <paramref name="columnDirections"/> is positionally aligned with <paramref name="columns"/>;
    /// null means all-ascending. <paramref name="expressions"/> is positionally aligned with
    /// <paramref name="columns"/> and holds the bound expression at each expression position.
    /// </summary>
    public TableIndexSchema(string name, string[] columns, IndexType type, SchemaElementState state = SchemaElementState.Public, string? id = null, OrderType[]? columnDirections = null, string[]? includeColumns = null, string? comment = null, string? ownerConstraintId = null, IndexKeyExpression[]? keyExpressions = null, BoundIndexExpression?[]? expressions = null)
    {
        KeyExpressions = keyExpressions is { Length: > 0 } ? keyExpressions : null;
        Expressions = expressions;
        Id = id;
        Name = name;
        Columns = columns;
        Type = type;
        State = state;
        ColumnDirections = columnDirections;
        IncludeColumns = includeColumns ?? [];
        Comment = comment;
        OwnerConstraintId = ownerConstraintId;
    }

    /// <summary>
    /// The same stored index under another name: the id, and with it the key space of the entries, is kept. For the
    /// persisted form only, whose column names are resolved at open time.
    /// </summary>
    internal TableIndexSchema WithName(string name) => new(
        id: Id,
        name: name,
        columnIds: ColumnIds,
        type: Type,
        state: State,
        startOffset: StartOffset,
        columnDirections: ColumnDirections,
        includeColumnIds: IncludeColumnIds,
        comment: Comment,
        ownerConstraintId: OwnerConstraintId,
        keyExpressions: KeyExpressions);

    /// <summary>
    /// Constructs a fully-populated entry for storage inside <see cref="TableSchema.Indexes"/>.
    /// Column names are absent (<see cref="Columns"/> is empty); they are resolved from
    /// <paramref name="columnIds"/> at open time. This constructor is also the JSON
    /// deserialization target so the persisted form round-trips correctly.
    /// <paramref name="columnDirections"/> is positionally aligned with <paramref name="columnIds"/>;
    /// null (the default, and the value in log entries written before mixed-direction indexes
    /// existed) means every column is ascending.
    /// </summary>
    [JsonConstructor]
    public TableIndexSchema(string? id, string name, string[]? columnIds, IndexType type, SchemaElementState state, string? startOffset = null, OrderType[]? columnDirections = null, string[]? includeColumnIds = null, string? comment = null, string? ownerConstraintId = null, IndexKeyExpression[]? keyExpressions = null)
    {
        KeyExpressions = keyExpressions is { Length: > 0 } ? keyExpressions : null;
        Id = id;
        Name = name;
        Columns = [];
        ColumnIds = columnIds;
        Type = type;
        State = state;
        StartOffset = startOffset;
        ColumnDirections = columnDirections;
        IncludeColumnIds = includeColumnIds;
        IncludeColumns = [];
        Comment = comment;
        OwnerConstraintId = ownerConstraintId;
    }
}
