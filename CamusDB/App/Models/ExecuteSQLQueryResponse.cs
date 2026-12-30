
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using Kommander.Time;

namespace CamusDB.App.Models;

/// <summary>
/// Output column descriptor included in every row-producing query response.
/// The <see cref="Type"/> integer matches the <see cref="ColumnType"/> enum value so clients
/// can decode positional row values without per-cell type information.
///
/// <para>An array column (<c>type</c> 10) also carries <see cref="ElementType"/>. The positional
/// JSON writes an array as a plain JSON array of element values — a DATE element as its ticks, a
/// BYTES element as base64, a FLOAT64 <c>0</c> as <c>0</c> — so without the element type a client
/// cannot tell what the numbers and strings inside it are.</para>
/// </summary>
public sealed class ColumnSchemaDto
{
    public string Name { get; set; } = "";
    public ColumnType Type { get; set; }

    /// <summary>
    /// The <see cref="ColumnType"/> of the elements of an array column, serialized as
    /// <c>elementType</c> with the same integer encoding as <see cref="Type"/>. Present only when
    /// <see cref="Type"/> is <see cref="ColumnType.Array"/> and the element type is known; omitted
    /// from the JSON otherwise, so a non-array column keeps its exact shape. Clients read this exact
    /// name, so it must not be renamed.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public ColumnType? ElementType { get; set; }

    /// <summary>
    /// True on a jsonb column whose cells are JSON strings that hold the text form of each document,
    /// because the request set <c>jsonbAsText</c>. Omitted otherwise, so a column keeps its exact
    /// shape for a client that did not ask. Clients read this exact name, so it must not be renamed.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public bool? JsonbAsText { get; set; }

    /// <summary>
    /// True on a string column whose cells are intervals in their ISO-8601 text (<c>P1DT2H</c>).
    /// <see cref="Type"/> is <see cref="ColumnType.String"/> for such a column, so this mark is the only
    /// way for a client to tell an interval from a string with the same text. Omitted on every other
    /// column. Clients read this exact name, so it must not be renamed.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public bool? IntervalAsText { get; set; }

    /// <summary>
    /// Builds the response column list for <paramref name="schema"/>, resolving the element type of
    /// each array column.
    ///
    /// <para>The planner's element type (<see cref="DerivedColumnSchema.ElementType"/>) is used when it
    /// has one: a table column's declared element type, known even for an empty result. Otherwise the
    /// first array cell in <paramref name="rows"/> that names an element type supplies it — every
    /// array value carries one, so a computed array (<c>ARRAY[…]</c>, a function result) is still
    /// typed whenever the result holds a non-null one. With neither, the field is omitted rather than
    /// guessed.</para>
    ///
    /// <para>The row scan runs only for an array column the planner could not type, and stops at the
    /// first typed cell, so a result with no such column costs nothing extra.</para>
    /// </summary>
    /// <param name="rows">The rows the response carries, or the rows already pulled for a stream; may be empty.</param>
    /// <param name="jsonbAsText">True when the rows carry jsonb cells in the text form; each jsonb column is then marked.</param>
    public static List<ColumnSchemaDto> FromSchema(IReadOnlyList<DerivedColumnSchema> schema, IReadOnlyList<QueryResultRow>? rows, bool jsonbAsText = false)
    {
        List<ColumnSchemaDto> dtos = new(schema.Count);

        foreach (DerivedColumnSchema col in schema)
        {
            // An interval column reaches the client as a marked string column of ISO-8601 text.
            ColumnSchemaDto dto = new() { Name = col.Name, Type = IntervalMath.ClientColumnType(col.Type) };

            if (col.Type == ColumnType.Array)
                dto.ElementType = KnownElementType(col.ElementType) ?? FirstCellElementType(col, rows);
            else if (col.Type == ColumnType.Jsonb && jsonbAsText)
                dto.JsonbAsText = true;
            else if (col.Type == ColumnType.Interval)
                dto.IntervalAsText = true;

            dtos.Add(dto);
        }

        return dtos;
    }

    /// <summary>
    /// True when <see cref="FromSchema"/> would have to read rows to type an array column — the
    /// planner left its element type open. A streaming writer uses it to decide whether to pull the
    /// first row before it writes the header.
    /// </summary>
    public static bool NeedsRowsForElementTypes(IReadOnlyList<DerivedColumnSchema> schema)
    {
        foreach (DerivedColumnSchema col in schema)
        {
            if (col.Type == ColumnType.Array && KnownElementType(col.ElementType) is null)
                return true;
        }

        return false;
    }

    // ColumnType.Null as an element type means "not known" (an empty or all-NULL array literal), not
    // a type a client could decode by.
    private static ColumnType? KnownElementType(ColumnType? type)
        => type is { } t && t != ColumnType.Null && t != ColumnType.Array ? t : null;

    private static ColumnType? FirstCellElementType(DerivedColumnSchema col, IReadOnlyList<QueryResultRow>? rows)
    {
        if (rows is null)
            return null;

        for (int i = 0; i < rows.Count; i++)
        {
            if (rows[i].Row.TryGetValue(col.RowKey, out ColumnValue? cell)
                && cell is { Type: ColumnType.Array }
                && KnownElementType(cell.ArrayElementType) is { } elementType)
                return elementType;
        }

        return null;
    }
}

public sealed class ExecuteSQLQueryResponse
{
    public string Status { get; set; }

    public int Total { get; set; }

    /// <summary>
    /// Ordered output column schema. Always present for row-producing results, even when
    /// <see cref="Rows"/> is empty. Clients use this to decode rows positionally.
    /// </summary>
    public List<ColumnSchemaDto> Columns { get; set; } = [];

    /// <summary>
    /// Positional rows: <c>Rows[r][c]</c> is the compact-raw value for <c>Columns[c]</c> in row
    /// <c>r</c>. Values are JSON-native (number/string/bool/null) for scalar types; Bytes is
    /// base64; Date/DateTime are raw <see cref="DateTime.Ticks"/>; Uuid is <c>[high, low]</c>;
    /// Array is a JSON array of element values. Serialized straight from the buffered result rows
    /// (see <see cref="PositionalRowSet"/>) — no intermediate boxed object graph.
    /// </summary>
    public PositionalRowSet Rows { get; set; } = PositionalRowSet.Empty;

    public string? Code { get; set; }

    public string? Message { get; set; }

    public HLCTimestamp? CausalToken { get; set; }

    /// <summary>
    /// Total server-side processing time for this request in milliseconds — measured from the
    /// moment the controller began handling it (request-body parse, SQL parse, execution, row
    /// materialization, and commit) until the response was built. Excludes network transit and
    /// client time, so a large gap between this and the client's observed latency isolates
    /// network/connection overhead.
    /// </summary>
    public double? ServerTimeMs { get; set; }

    /// <summary>
    /// Cache resolution for this query: <c>hit</c>, <c>miss</c>, <c>bypass</c>,
    /// <c>stale-revalidated</c>, or <c>evicted-before-publish</c>.
    /// Null when the query did not carry a cache hint.
    /// </summary>
    public string? CacheStatus { get; set; }

    /// <summary>
    /// Why the cache was bypassed or the entry was not published.
    /// Null when <see cref="CacheStatus"/> is not <c>bypass</c> or <c>evicted-before-publish</c>.
    /// </summary>
    public string? CacheBypassReason { get; set; }

    /// <summary>HLC timestamp at which the cached entry was computed. Non-null only on a hit.</summary>
    public HLCTimestamp? CachedAtHlc { get; set; }

    /// <summary>Approximate age of the cache entry in milliseconds. Non-null only on a hit.</summary>
    public long? AgeMs { get; set; }

    /// <summary>
    /// Which writes evict the served entry: <c>every-write</c>, or <c>local-writes</c> when a write of another
    /// node shows only after the TTL. Non-null only on a hit.
    /// </summary>
    public string? CacheEvictedBy { get; set; }

    /// <summary>Logical cache family name from the query hint. Non-null when the cache path was entered.</summary>
    public string? CacheName { get; set; }

    /// <summary>
    /// Advisory routing metadata. Present only when the request negotiated it
    /// (<c>routingAcceptVersion = 1</c>) and the statement produced advice; omitted from the JSON
    /// otherwise so pre-routing clients see their exact response shape.
    /// </summary>
    [System.Text.Json.Serialization.JsonIgnore(Condition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull)]
    public SqlRoutingMetadataDto? Routing { get; set; }

    public ExecuteSQLQueryResponse(string status, int total, List<ColumnSchemaDto> columns, PositionalRowSet rows)
    {
        Status = status;
        Total = total;
        Columns = columns;
        Rows = rows;
    }

    public ExecuteSQLQueryResponse(string status, string code, string message)
    {
        Status = status;
        Code = code;
        Message = message;
    }
}
