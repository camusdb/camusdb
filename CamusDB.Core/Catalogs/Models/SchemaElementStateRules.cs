/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// Central authority for what an online-schema <see cref="SchemaElementState"/> permits.
/// Every read/write/DDL path consults these helpers instead of comparing states inline, so
/// the visibility/writability rules live in exactly one place. The <c>...Index</c> overloads
/// additionally require <i>all</i> of the index's columns to satisfy the same rule, which is
/// what callers (query planner, scanners, insert/update/delete, <c>SHOW</c>) use.
/// See the architecture documentation.
/// </summary>
public static class SchemaElementStateRules
{
    /// <summary>
    /// User-facing reads may surface this column: it is <see cref="SchemaElementState.Public"/> and its name is
    /// not hidden. A schema edition hides a column by name (<see cref="Editions.EditionNames.IsHidden"/>): a
    /// column that the new edition dropped, in the shared schema, and a column that the new edition added, in
    /// the view of the previous edition. No SQL identifier can spell a hidden name. A hidden column is still
    /// writable (<see cref="IsWritable(TableColumnSchema)"/>), as a <see cref="SchemaElementState.WriteOnly"/>
    /// column is: a write gives it its default and an update keeps its value, so the other edition reads correct
    /// rows.
    /// </summary>
    public static bool IsReadable(TableColumnSchema column) =>
        column.State == SchemaElementState.Public && !Editions.EditionNames.IsHidden(column.Name);

    /// <summary>DML may write this column (<see cref="SchemaElementState.WriteOnly"/> or <see cref="SchemaElementState.Public"/>).</summary>
    public static bool IsWritable(TableColumnSchema column) =>
        column.State is SchemaElementState.WriteOnly or SchemaElementState.Public;

    /// <summary>User-facing reads/plans may use this index (only when <see cref="SchemaElementState.Public"/>).</summary>
    /// <remarks>
    /// An index with a hidden name (<see cref="Editions.EditionNames"/>) is not readable, as a column with one is not:
    /// it is the copy or the original of an index that an edition type change replaced, and each edition reads its
    /// own one under the visible name. DML still maintains it.
    /// </remarks>
    public static bool IsReadable(TableIndexSchema index) =>
        index.State == SchemaElementState.Public && !Editions.EditionNames.IsHidden(index.Name);

    /// <summary>DML must maintain this index (<see cref="SchemaElementState.WriteOnly"/> or <see cref="SchemaElementState.Public"/>).</summary>
    public static bool IsWritable(TableIndexSchema index) =>
        index.State is SchemaElementState.WriteOnly or SchemaElementState.Public;

    /// <summary>True when the index and <i>every</i> column it covers are readable.</summary>
    public static bool IsReadableIndex(TableSchema table, TableIndexSchema index) => IsReadableIndex(table.Columns, index);

    /// <summary>
    /// <see cref="IsReadableIndex(TableSchema, TableIndexSchema)"/> for a plan that runs: it passes the columns it
    /// bound, whose names the index of the plan holds. The columns of the table can have other names by then.
    /// </summary>
    internal static bool IsReadableIndex(List<TableColumnSchema>? columns, TableIndexSchema index)
    {
        if (!IsReadable(index))
            return false;

        if (columns is null)
            return false;

        // Plain loops (no LINQ): this runs inside planner and DML loops, so it must not allocate
        // closures or enumerators per call. At an expression position the key name is hidden, so the
        // columns the expression reads are checked instead.
        string[] keyNames = index.Columns;
        for (int k = 0; k < keyNames.Length; k++)
        {
            if (index.ExpressionAt(k) is { } expression)
            {
                foreach (string referenced in expression.ReferencedColumns)
                {
                    if (!HasColumn(columns, referenced, writable: false))
                        return false;
                }
            }
            else if (!HasColumn(columns, keyNames[k], writable: false))
                return false;
        }

        return true;
    }

    /// <summary>
    /// True when <paramref name="columns"/> holds a column named <paramref name="name"/> that DML may write.
    /// The comparison ignores letter case, as each name in a statement does.
    /// </summary>
    internal static bool HasWritableColumn(List<TableColumnSchema> columns, string name) => HasColumn(columns, name, writable: true);

    /// <summary>
    /// True when <paramref name="columns"/> holds a column named <paramref name="name"/> that is
    /// readable (or, with <paramref name="writable"/>, writable).
    /// </summary>
    private static bool HasColumn(List<TableColumnSchema> columns, string name, bool writable)
    {
        for (int i = 0; i < columns.Count; i++)
        {
            TableColumnSchema column = columns[i];
            if (string.Equals(column.Name, name, StringComparison.OrdinalIgnoreCase)
                && (writable ? IsWritable(column) : IsReadable(column)))
                return true;
        }

        return false;
    }

    /// <summary>True when the index and <i>every</i> column it covers are writable.</summary>
    public static bool IsWritableIndex(TableSchema table, TableIndexSchema index)
    {
        if (!IsWritable(index))
            return false;

        List<TableColumnSchema>? columns = table.Columns;
        if (columns is null)
            return false;

        // Plain loops (no LINQ): this runs inside DML per-row loops, so it must not allocate
        // closures or enumerators per call. At an expression position the columns the expression
        // reads are checked, as in IsReadableIndex.
        string[] keyNames = index.Columns;
        for (int k = 0; k < keyNames.Length; k++)
        {
            if (index.ExpressionAt(k) is { } expression)
            {
                foreach (string referenced in expression.ReferencedColumns)
                {
                    if (!HasColumn(columns, referenced, writable: true))
                        return false;
                }
            }
            else if (!HasColumn(columns, keyNames[k], writable: true))
                return false;
        }

        return true;
    }

    /// <summary>
    /// Materializes the subset of <paramref name="indexes"/> that DML must maintain (per
    /// <see cref="IsWritableIndex"/>) so per-row loops iterate a precomputed list instead of
    /// re-evaluating writability for every index of every row. Writability is a pure function of
    /// the schema's element states, which are fixed for the duration of a statement (the
    /// transaction pins the schema version) — but the result must not be cached across
    /// statements: compute it once per statement or chunk.
    /// </summary>
    public static List<TableIndexSchema> CollectWritableIndexes(TableSchema table, Dictionary<string, TableIndexSchema> indexes)
    {
        List<TableIndexSchema> result = new(indexes.Count);

        foreach (KeyValuePair<string, TableIndexSchema> kv in indexes)
        {
            if (IsWritableIndex(table, kv.Value))
                result.Add(kv.Value);
        }

        return result;
    }
}
