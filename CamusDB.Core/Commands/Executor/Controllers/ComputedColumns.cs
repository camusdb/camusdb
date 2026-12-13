/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Computes the columns that a writer can write but cannot read, from their <c>USING</c> or <c>DOWN USING</c>
/// expression (<see cref="TableColumnSchema.UsingExpression"/>). During a schema edition migration each edition
/// sees a column that the other edition does not: the new column of <c>ADD COLUMN … USING</c> or
/// <c>ALTER COLUMN … TYPE</c>, and the old column of <c>DROP COLUMN … DOWN USING</c>. A write of the edition that
/// does not see such a column gives it the value of its expression, so the other edition reads a correct value.
///
/// <para><b>Which columns.</b> A column is computed when it has an expression, is writable
/// (<see cref="SchemaElementStateRules.IsWritable(TableColumnSchema)"/>) and is not readable
/// (<see cref="SchemaElementStateRules.IsReadable(TableColumnSchema)"/>) in the schema of the writer. The schema of
/// each edition names the columns in its own way, so the expression is bound to the names of the schema that the
/// writer opened. A column in <c>DeleteOnly</c> is not computed: no writer writes it yet.</para>
///
/// <para><b>The new name of a renamed table.</b> A request with no edition finds a renamed table under its new
/// name in a table with the names of the new edition (<see cref="TableSchema.WritesAsPreviousEdition"/>), and it
/// writes there as the previous edition. Each column with an <c>UP</c> expression is computed and a value for it is
/// refused, as the previous edition cannot name it. A hidden column with a <c>DOWN</c> expression is computed, except
/// the old column of a type change: it is the source of its new column, and it keeps the value that a write of the
/// previous edition that leaves it out gives it.</para>
///
/// <para><b>When.</b> An insert computes each such column. An update computes it again only when the statement,
/// or a BEFORE trigger, changed a column that the expression reads; otherwise the column keeps its stored value.
/// Both run after the BEFORE triggers and before the type, NOT NULL, CHECK, UNIQUE and foreign key checks, so the
/// computed value goes through each check of the row. The fill of a new column computes it for each row written
/// before the column existed (<c>TableColumnAdder</c>).</para>
///
/// <para><b>Cost.</b> The plan of a column list is built once and kept with the list: every schema change makes a
/// new list. A table with no such column costs one lookup for each statement.</para>
///
/// <para>A value that the expression cannot give, or a value that breaks a rule of the column, fails the write with
/// <see cref="CamusDBErrorCodes.ComputedColumnValueInvalid"/>. A column of an edition block that did not commit yet
/// (<see cref="PendingUsingOutcome.IsPending"/>) is the exception: a caller that passes a failure list gets NULL for
/// the column and the failure in the list, and records it for the commit of the block
/// (<see cref="PendingUsingOutcome.RecordFailuresAsync"/>). The fill passes no list, so its failure fails the block
/// statement.</para>
/// </summary>
internal sealed class ComputedColumns
{
    /// <summary>
    /// One computed column: the column, its expression bound to the names of the writer's schema, the names it reads,
    /// the column of each name, in the same order, and whether the column belongs to an edition block that did not
    /// commit yet (<see cref="PendingUsingOutcome.IsPending"/>).
    /// </summary>
    internal sealed record Entry(TableColumnSchema Column, NodeAst Expression, string[] ReadColumns, TableColumnSchema?[] ReadSchemas, bool Pending);

    /// <summary>
    /// The plan of each column list, or a null plan for a list with nothing to compute. Keyed by the list instance:
    /// the schema appliers replace the list on each change and never change it in place.
    /// </summary>
    private static readonly ConditionalWeakTable<List<TableColumnSchema>, StrongBox<ComputedColumns?>> Plans = new();

    private readonly string tableName;

    // True for a write of the previous edition through a table with the names of the new edition: a value for a
    // computed column is refused.
    private readonly bool refusesValues;

    internal IReadOnlyList<Entry> Entries { get; }

    /// <summary>
    /// True when a column of the plan belongs to an edition block that did not commit yet. A write then passes a
    /// failure list to <see cref="ComputeForInsert"/> and <see cref="ComputeForUpdate"/>.
    /// </summary>
    internal bool HasPending { get; }

    private ComputedColumns(string tableName, Entry[] entries, bool refusesValues)
    {
        this.tableName = tableName;
        this.refusesValues = refusesValues;
        Entries = entries;

        foreach (Entry entry in entries)
            HasPending |= entry.Pending;
    }

    /// <summary>The columns that a writer of <paramref name="schema"/> computes, or null when there is none.</summary>
    internal static ComputedColumns? For(TableSchema schema) =>
        schema.Columns is { } columns ? For(schema, columns) : null;

    /// <summary>
    /// The columns that a writer of <paramref name="schema"/> computes, or null when there is none. A caller that
    /// read the layout version and its columns together passes those columns. Each column list belongs to one
    /// schema object, so the plan is kept with the list.
    /// </summary>
    internal static ComputedColumns? For(TableSchema schema, List<TableColumnSchema> columns)
    {
        if (Plans.TryGetValue(columns, out StrongBox<ComputedColumns?>? cached))
            return cached.Value;

        ComputedColumns? plan = Build(schema.Name ?? "", columns, schema.WritesAsPreviousEdition);

        // Two threads can build the same plan; the plans are equal, so either one is kept.
        Plans.AddOrUpdate(columns, new StrongBox<ComputedColumns?>(plan));
        return plan;
    }

    private static ComputedColumns? Build(string tableName, List<TableColumnSchema> columns, bool writesAsPreviousEdition)
    {
        List<Entry>? entries = null;
        IReadOnlyList<IndexExpressionColumn>? binderColumns = null;

        foreach (TableColumnSchema column in columns)
        {
            if (column.UsingExpression is not { } expression || !SchemaElementStateRules.IsWritable(column))
                continue;

            bool computes = writesAsPreviousEdition
                ? ComputedForPreviousEdition(column, expression, columns)
                : !SchemaElementStateRules.IsReadable(column);

            if (!computes)
                continue;

            binderColumns ??= IndexExpressionBinder.ColumnsOf(columns);
            (NodeAst bound, string[] reads) = IndexExpressionBinder.BindColumnUsing(expression, binderColumns, tableName);

            TableColumnSchema?[] readSchemas = new TableColumnSchema?[reads.Length];
            for (int i = 0; i < reads.Length; i++)
                readSchemas[i] = columns.Find(c => string.Equals(c.Name, reads[i], StringComparison.OrdinalIgnoreCase));

            (entries ??= []).Add(new Entry(column, bound, reads, readSchemas, PendingUsingOutcome.IsPending(column)));
        }

        return entries is null ? null : new ComputedColumns(tableName, [.. entries], writesAsPreviousEdition);
    }

    /// <summary>
    /// True when a write of the previous edition through a table with the names of the new edition computes
    /// <paramref name="column"/>: a column with an <c>UP</c> expression, or a hidden column with a <c>DOWN</c>
    /// expression that is not the old column of a type change.
    /// </summary>
    private static bool ComputedForPreviousEdition(TableColumnSchema column, ColumnUsingExpression expression, List<TableColumnSchema> columns)
    {
        if (expression.Direction == ColumnUsingDirection.Up)
            return true;

        if (SchemaElementStateRules.IsReadable(column))
            return false;

        foreach (TableColumnSchema other in columns)
        {
            if (other.UsingExpression is { Direction: ColumnUsingDirection.Up } up
                && string.Equals(up.ReplacesColumnId, column.Id, StringComparison.Ordinal))
                return false;
        }

        return true;
    }

    /// <summary>
    /// Refuses an update that assigns a computed column, for a write of the previous edition through a table with
    /// the names of the new edition. Another writer cannot name a computed column: it is hidden in its schema.
    /// </summary>
    internal void RequireNotAssigned(IReadOnlySet<string> assigned)
    {
        if (!refusesValues)
            return;

        foreach (Entry entry in Entries)
        {
            if (assigned.Contains(entry.Column.Name))
                throw ValueRefused(entry.Column);
        }
    }

    private CamusDBException ValueRefused(TableColumnSchema column) => new(
        CamusDBErrorCodes.ComputedColumnValueInvalid,
        $"Column '{column.Name}' of table '{tableName}' is computed from its USING expression for a request with no edition; " +
        "name the edition in the request to write it");

    /// <summary>The computed entry of the column with id <paramref name="columnId"/>, or null.</summary>
    internal Entry? Find(string columnId)
    {
        foreach (Entry entry in Entries)
        {
            if (string.Equals(entry.Column.Id, columnId, StringComparison.Ordinal))
                return entry;
        }

        return null;
    }

    /// <summary>
    /// Copies of <paramref name="rows"/> with each computed column set. The rows of a request are copied, never
    /// changed: a transport keeps them for a retry, and a retry after a schema change must not carry a column that
    /// the new schema does not have. A pending column that the expression cannot compute is NULL, and its failure goes
    /// to <paramref name="pendingFailures"/> when the caller passes a list.
    /// </summary>
    internal List<Dictionary<string, ColumnValue>> ComputeForInsert(
        List<Dictionary<string, ColumnValue>> rows, List<PendingUsingFailure>? pendingFailures)
    {
        List<Dictionary<string, ColumnValue>> computed = new(rows.Count);

        foreach (Dictionary<string, ColumnValue> row in rows)
        {
            Dictionary<string, ColumnValue> copy = new(row, row.Comparer);

            foreach (Entry entry in Entries)
            {
                if (refusesValues && copy.ContainsKey(entry.Column.Name))
                    throw ValueRefused(entry.Column);

                copy[entry.Column.Name] = ComputeOrRecord(entry, copy, pendingFailures);
            }

            computed.Add(copy);
        }

        return computed;
    }

    /// <summary>
    /// Computes again, in <paramref name="newRow"/>, each column whose expression reads a column of
    /// <paramref name="assigned"/> or of <paramref name="changedByTrigger"/>. Returns the columns computed, or
    /// null when none was. Every other computed column keeps the value of the stored row. A pending column that the
    /// expression cannot compute is NULL, and its failure goes to <paramref name="pendingFailures"/> when the caller
    /// passes a list.
    /// </summary>
    internal List<TableColumnSchema>? ComputeForUpdate(
        Dictionary<string, ColumnValue> newRow,
        IReadOnlySet<string> assigned,
        IReadOnlyList<TableColumnSchema>? changedByTrigger,
        List<PendingUsingFailure>? pendingFailures)
    {
        List<TableColumnSchema>? computed = null;

        foreach (Entry entry in Entries)
        {
            if (!ReadsAny(entry, assigned) && !ReadsAnyOf(entry, changedByTrigger))
                continue;

            newRow[entry.Column.Name] = ComputeOrRecord(entry, newRow, pendingFailures);
            (computed ??= []).Add(entry.Column);
        }

        return computed;
    }

    /// <summary>
    /// True when an update that assigns <paramref name="assigned"/> computes <paramref name="columnName"/> again in
    /// each row. The update then does not carry the stored cell of that column.
    /// </summary>
    internal bool RecomputesForAssigned(string columnName, IReadOnlySet<string> assigned)
    {
        foreach (Entry entry in Entries)
        {
            if (string.Equals(entry.Column.Name, columnName, StringComparison.OrdinalIgnoreCase))
                return ReadsAny(entry, assigned);
        }

        return false;
    }

    /// <summary>
    /// Adds the names of the columns that the expressions read, for each expression that an update that assigns
    /// <paramref name="assigned"/> computes again, so the update decodes them. The inputs of another expression
    /// are not decoded: a row that keeps its stored value of the column does not read them, and a large input
    /// stored out of line would be fetched for nothing. An update with BEFORE triggers decodes every column, so a
    /// column that a trigger changes is covered.
    /// </summary>
    internal void AddReadColumns(HashSet<string> names, IReadOnlySet<string> assigned)
    {
        foreach (Entry entry in Entries)
        {
            if (ReadsAny(entry, assigned))
                names.UnionWith(entry.ReadColumns);
        }
    }

    /// <summary>
    /// The value of <paramref name="entry"/> on <paramref name="row"/>, converted to the column type and checked
    /// against the rules of the column. A column that the row does not hold reads as NULL, as a column that an
    /// INSERT leaves out.
    ///
    /// <para>The expression reads each value as its column stores it: a value of the row is converted to the type of
    /// its column first, with the conversion that the write applies before it stores the row. A row of an UPDATE
    /// holds the SET value as the statement gave it (an integer for a FLOAT32 column), and the stored value can
    /// differ from it.</para>
    /// </summary>
    internal ColumnValue Compute(Entry entry, IReadOnlyDictionary<string, ColumnValue> row)
    {
        IReadOnlyDictionary<string, ColumnValue> source = row;
        Dictionary<string, ColumnValue>? inputs = null;

        for (int i = 0; i < entry.ReadColumns.Length; i++)
        {
            string name = entry.ReadColumns[i];
            bool present = row.TryGetValue(name, out ColumnValue? value);
            ColumnValue stored = present ? AsStored(value!, entry.ReadSchemas[i]) : ColumnValue.Null;

            if (inputs is null && present && ReferenceEquals(stored, value))
                continue;

            if (inputs is null)
            {
                inputs = new(entry.ReadColumns.Length, StringComparer.OrdinalIgnoreCase);
                for (int j = 0; j < i; j++)
                    inputs[entry.ReadColumns[j]] = row[entry.ReadColumns[j]];
                source = inputs;
            }

            inputs[name] = stored;
        }

        TableColumnSchema column = entry.Column;
        ColumnValue result;

        try
        {
            result = CastScalarFunctions.CoerceToColumnType(SqlExecutor.EvalExpr(entry.Expression, source, parameters: null), column);
        }
        catch (CamusDBException e)
        {
            throw Failed(entry, $"the expression failed: {e.Message}");
        }

        if (result.Type == ColumnType.Null)
        {
            if (column.NotNull)
                throw Failed(entry, "the expression gave NULL, and the column is NOT NULL");

            return result;
        }

        if (result.Type != column.Type)
            throw Failed(entry, $"the expression gave a value of type {result.Type}, and the column is of type {column.Type}");

        if (column.Type == ColumnType.String)
        {
            int max = column.MaxLength ?? CamusDBConstants.DefaultStringMaxLength;
            if (TextCodePoints.LengthForLimit(result.StrValue ?? "", max) > max)
                throw Failed(entry, $"the value is longer than the column allows (max {max})");
        }
        else if (column.Type == ColumnType.Bytes)
        {
            int max = column.MaxLength ?? CamusDBConstants.DefaultBytesMaxLength;
            if ((result.BytesValue?.Length ?? 0) > max)
                throw Failed(entry, $"the value is longer than the column allows (max {max} bytes)");
        }

        if (column.IntegerBits is int bits)
        {
            try
            {
                IntegerWidth.EnforceOnColumn(bits, result, column.Name);
            }
            catch (CamusDBException e)
            {
                throw Failed(entry, e.Message);
            }
        }

        return result;
    }

    /// <summary>
    /// <see cref="Compute"/>, except for a pending column when <paramref name="pendingFailures"/> is not null: a failure
    /// goes to the list and the column is NULL. The block that added the column did not commit, and its commit
    /// refuses the block for this failure, so the write of another transaction does not fail for it.
    /// </summary>
    private ColumnValue ComputeOrRecord(Entry entry, IReadOnlyDictionary<string, ColumnValue> row, List<PendingUsingFailure>? pendingFailures)
    {
        if (!entry.Pending || pendingFailures is null)
            return Compute(entry, row);

        try
        {
            return Compute(entry, row);
        }
        catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.ComputedColumnValueInvalid)
        {
            pendingFailures.Add(new PendingUsingFailure(entry.Column, e.Message));
            return ColumnValue.Null;
        }
    }

    /// <summary><paramref name="value"/> converted to the type of <paramref name="column"/>, or the same instance when it needs no conversion.</summary>
    private static ColumnValue AsStored(ColumnValue value, TableColumnSchema? column) =>
        column is null || value.Type == ColumnType.Null ? value : CastScalarFunctions.CoerceToColumnType(value, column);

    private CamusDBException Failed(Entry entry, string reason)
    {
        ColumnUsingExpression expression = entry.Column.UsingExpression!;

        return new CamusDBException(
            CamusDBErrorCodes.ComputedColumnValueInvalid,
            $"A write of edition '{expression.EditionName}' to table '{tableName}' could not compute column " +
            $"'{expression.ColumnName}' from its {expression.Clause} expression: {reason}");
    }

    private static bool ReadsAny(Entry entry, IReadOnlySet<string> names)
    {
        foreach (string read in entry.ReadColumns)
        {
            if (names.Contains(read))
                return true;
        }

        return false;
    }

    private static bool ReadsAnyOf(Entry entry, IReadOnlyList<TableColumnSchema>? columns)
    {
        if (columns is null)
            return false;

        foreach (TableColumnSchema column in columns)
        {
            foreach (string read in entry.ReadColumns)
            {
                if (string.Equals(read, column.Name, StringComparison.OrdinalIgnoreCase))
                    return true;
            }
        }

        return false;
    }
}
