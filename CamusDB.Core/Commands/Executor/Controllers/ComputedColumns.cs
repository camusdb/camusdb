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
/// A value of the other edition that the old type cannot hold exactly stays as it is through an update of another
/// column.
/// Both run after the BEFORE triggers and before the type, NOT NULL, CHECK, UNIQUE and foreign key checks, so the
/// computed value goes through each check of the row. The fill of a new column computes it for each row written
/// before the column existed (<c>TableColumnAdder</c>).</para>
///
/// <para><b>The CHECK of the other edition.</b> The old and the new column of a type change answer to one name, one in
/// each edition, and a CHECK reads that name (<see cref="Catalogs.Apply.CheckConstraintColumnRules.RenamesFor"/>). A
/// write checks the column that its edition sees. A value that the write computes for the hidden column of the pair
/// must also meet each CHECK that reads the name, because the other edition reads it under that name: the CHECK is
/// evaluated with the hidden column in place of the name (<see cref="Entry.Partner"/>). A value that breaks it fails as
/// a value that the expression cannot give. An update that keeps the stored value of the hidden column and changes
/// another column that such a CHECK reads evaluates the CHECK with the stored value, so the other edition never reads
/// a row that breaks its CHECK.</para>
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
    /// <param name="Partner">
    /// The other column of the type change pair of <paramref name="Column"/>, when the writer sees it and does not see
    /// <paramref name="Column"/>: the CHECK constraints that read the partner apply to the computed value too. Null for
    /// any other column.
    /// </param>
    internal sealed record Entry(TableColumnSchema Column, NodeAst Expression, string[] ReadColumns, TableColumnSchema?[] ReadSchemas, bool Pending, TableColumnSchema? Partner = null);

    /// <summary>
    /// The plan of each column list, or a null plan for a list with nothing to compute. Keyed by the list instance:
    /// the schema appliers replace the list on each change and never change it in place.
    /// </summary>
    private static readonly ConditionalWeakTable<List<TableColumnSchema>, StrongBox<ComputedColumns?>> Plans = new();

    private readonly string tableName;

    private readonly TableSchema schema;

    // The CHECK constraints of each entry with a partner, for the constraint list they were built from.
    private PartnerChecks? partnerChecks;

    /// <summary>
    /// One CHECK that reads the partner of an entry: <see cref="Own"/> reads the partner by its name, and
    /// <see cref="Computed"/> reads the column of the entry in its place. <see cref="Reads"/> holds the names that
    /// <see cref="Own"/> reads.
    /// </summary>
    private sealed record PartnerCheck(string Name, NodeAst Own, NodeAst Computed, string[] Reads);

    /// <summary>The CHECK constraints of the entries with a partner, built from the constraint list <see cref="Source"/>.</summary>
    private sealed record PartnerChecks(List<CheckConstraintSchema>? Source, Dictionary<string, List<PartnerCheck>> ByColumn);

    // True for a write of the previous edition through a table with the names of the new edition: a value for a
    // computed column is refused.
    private readonly bool refusesValues;

    internal IReadOnlyList<Entry> Entries { get; }

    /// <summary>
    /// True when a column of the plan belongs to an edition block that did not commit yet. A write then passes a
    /// failure list to <see cref="ComputeForInsert"/> and <see cref="ComputeForUpdate"/>.
    /// </summary>
    internal bool HasPending { get; }

    private ComputedColumns(TableSchema schema, string tableName, Entry[] entries, bool refusesValues)
    {
        this.schema = schema;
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

        ComputedColumns? plan = Build(schema, columns);

        // Two threads can build the same plan; the plans are equal, so either one is kept.
        Plans.AddOrUpdate(columns, new StrongBox<ComputedColumns?>(plan));
        return plan;
    }

    private static ComputedColumns? Build(TableSchema schema, List<TableColumnSchema> columns)
    {
        string tableName = schema.Name ?? "";
        bool writesAsPreviousEdition = schema.WritesAsPreviousEdition;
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

            (entries ??= []).Add(new Entry(column, bound, reads, readSchemas, PendingUsingOutcome.IsPending(column), VisiblePartner(column, expression, columns)));
        }

        return entries is null ? null : new ComputedColumns(schema, tableName, [.. entries], writesAsPreviousEdition);
    }

    /// <summary>
    /// The other column of the type change pair of <paramref name="column"/> when the writer sees it and does not see
    /// <paramref name="column"/>, or null. The new column names the column it replaces in its <c>UP</c> expression; the
    /// old column is named by the <c>UP</c> expression of its new column.
    /// </summary>
    private static TableColumnSchema? VisiblePartner(TableColumnSchema column, ColumnUsingExpression expression, List<TableColumnSchema> columns)
    {
        if (SchemaElementStateRules.IsReadable(column))
            return null;

        foreach (TableColumnSchema other in columns)
        {
            bool pair = expression.Direction == ColumnUsingDirection.Up
                ? string.Equals(other.Id, expression.ReplacesColumnId, StringComparison.Ordinal)
                : string.Equals(other.UsingExpression?.ReplacesColumnId, column.Id, StringComparison.Ordinal);

            if (pair)
                return SchemaElementStateRules.IsReadable(other) ? other : null;
        }

        return null;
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
    /// null when none was. Every other computed column keeps the value of the stored row; when the update changed
    /// another column that a CHECK of its partner reads, the stored value must still meet that CHECK. A pending column
    /// that the expression cannot compute is NULL, and its failure goes to <paramref name="pendingFailures"/> when the
    /// caller passes a list.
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
            {
                if (entry.Partner is not null && PartnerChecksOf(entry) is { Count: > 0 } checks
                    && (ChecksReadAny(checks, assigned) || ChecksReadAnyOf(checks, changedByTrigger)))
                    RequireStoredMeetsPartnerChecks(entry, newRow, pendingFailures);

                continue;
            }

            newRow[entry.Column.Name] = ComputeOrRecord(entry, newRow, pendingFailures);
            (computed ??= []).Add(entry.Column);
        }

        return computed;
    }

    /// <summary>
    /// Evaluates each CHECK of the partner of <paramref name="entry"/> with the value that the row stores for the
    /// column of the entry. The update decodes that value (<see cref="AddReadColumns"/>). A failure for a pending
    /// column goes to <paramref name="pendingFailures"/>, as a failure of its expression does.
    /// </summary>
    private void RequireStoredMeetsPartnerChecks(Entry entry, Dictionary<string, ColumnValue> newRow, List<PendingUsingFailure>? pendingFailures)
    {
        if (!newRow.TryGetValue(entry.Column.Name, out ColumnValue? stored))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"The update of table '{tableName}' did not decode column '{entry.Column.Name}', which a CHECK of the other edition reads");

        try
        {
            RequirePartnerChecks(entry, newRow, stored, stored: true);
        }
        catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.ComputedColumnValueInvalid && entry.Pending && pendingFailures is not null)
        {
            pendingFailures.Add(new PendingUsingFailure(entry.Column, e.Message));
        }
    }

    private static bool ChecksReadAny(List<PartnerCheck> checks, IReadOnlySet<string> names)
    {
        foreach (PartnerCheck check in checks)
        {
            foreach (string read in check.Reads)
            {
                if (names.Contains(read))
                    return true;
            }
        }

        return false;
    }

    private static bool ChecksReadAnyOf(List<PartnerCheck> checks, IReadOnlyList<TableColumnSchema>? columns)
    {
        if (columns is null)
            return false;

        foreach (TableColumnSchema column in columns)
        {
            foreach (PartnerCheck check in checks)
            {
                if (check.Reads.Contains(column.Name, StringComparer.OrdinalIgnoreCase))
                    return true;
            }
        }

        return false;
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
    /// <paramref name="assigned"/> computes again, so the update decodes them. A column that keeps its stored value
    /// is added when the update changes another column that a CHECK of its partner reads. The inputs of another expression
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
            else if (entry.Partner is not null && PartnerChecksOf(entry) is { Count: > 0 } checks && ChecksReadAny(checks, assigned))
                names.Add(entry.Column.Name);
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
        Diagnostics.ServerDiagnostics.RecordEditionComputations(
            entry.Column.UsingExpression?.Direction == ColumnUsingDirection.Down
                ? Diagnostics.ServerDiagnostics.Tags.ComputeDirection.Down
                : Diagnostics.ServerDiagnostics.Tags.ComputeDirection.Up,
            1);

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

        if (entry.Partner is not null)
            RequirePartnerChecks(entry, row, result);

        return result;
    }

    /// <summary>
    /// Evaluates each CHECK that reads the partner of <paramref name="entry"/> with the computed
    /// <paramref name="result"/> in place of the partner. A NULL result passes, as it passes a CHECK.
    /// </summary>
    private void RequirePartnerChecks(Entry entry, IReadOnlyDictionary<string, ColumnValue> row, ColumnValue result, bool stored = false)
    {
        if (PartnerChecksOf(entry) is not { Count: > 0 } checks)
            return;

        ComputedRow values = new(row, entry.Column.Name, result, schema.Columns);
        ComputedRow own = new(row, null, ColumnValue.Null, schema.Columns);

        foreach ((string name, NodeAst ownCondition, NodeAst condition, _) in checks)
        {
            bool? passes;

            try
            {
                // A value of the writer that breaks the CHECK fails as a CHECK violation of the write, which the
                // CHECK enforcement of the write reports after this step.
                Queries.OwnedExpressionTypes.TypeCheckCondition(ownCondition, schema);
                if (CheckEvaluator.Evaluate(ownCondition, own) == false)
                    continue;

                Queries.OwnedExpressionTypes.TypeCheckCondition(condition, schema);
                passes = CheckEvaluator.Evaluate(condition, values);
            }
            catch (CamusDBException e)
            {
                throw Failed(entry, $"CHECK constraint \"{name}\" of column '{entry.Partner!.Name}' does not evaluate on the value: {e.Message}");
            }

            if (passes == false)
                throw Failed(entry, stored
                    ? $"the stored value breaks CHECK constraint \"{name}\" of column '{entry.Partner!.Name}' with the new values of the row"
                    : $"the value breaks CHECK constraint \"{name}\" of column '{entry.Partner!.Name}'");
        }
    }

    /// <summary>
    /// The CHECK constraints that read the partner of <paramref name="entry"/>, each with the column of the entry in
    /// place of the partner. Built once for each constraint list of the table: an ADD or DROP CONSTRAINT replaces the
    /// list.
    /// </summary>
    private List<PartnerCheck>? PartnerChecksOf(Entry entry)
    {
        List<CheckConstraintSchema>? source = schema.CheckConstraints;

        if (Volatile.Read(ref partnerChecks) is not { } built || !ReferenceEquals(built.Source, source))
        {
            Dictionary<string, List<PartnerCheck>> byColumn = new(StringComparer.Ordinal);

            foreach (Entry candidate in Entries)
            {
                if (candidate.Partner is not { } partner || source is null)
                    continue;

                List<PartnerCheck> list = [];
                Dictionary<string, string> rename = new(1, StringComparer.OrdinalIgnoreCase) { [partner.Name] = candidate.Column.Name };

                foreach (CheckConstraintSchema check in source)
                {
                    if (check.ParsedCondition is not { } condition || !Catalogs.Apply.CheckConstraintColumnRules.Reads(check, partner.Name))
                        continue;

                    list.Add(new PartnerCheck(
                        check.Name,
                        condition,
                        Catalogs.Apply.CheckConstraintColumnRules.WithReferencesRenamed(condition, rename),
                        Catalogs.Apply.CheckConstraintColumnRules.ReferencedNames(condition)));
                }

                byColumn[candidate.Column.Id] = list;
            }

            built = new PartnerChecks(source, byColumn);
            Volatile.Write(ref partnerChecks, built);
        }

        return built.ByColumn.TryGetValue(entry.Column.Id, out List<PartnerCheck>? checks) ? checks : null;
    }

    /// <summary>
    /// A row with one more value, for the CHECK of a partner column: the computed column holds its value, and a column
    /// of the table that the row does not hold reads as NULL, as <see cref="CheckEnforcer"/> reads it.
    /// </summary>
    private sealed class ComputedRow(
        IReadOnlyDictionary<string, ColumnValue> row, string? computedName, ColumnValue computed, List<TableColumnSchema>? columns)
        : IReadOnlyDictionary<string, ColumnValue>
    {
        public bool TryGetValue(string key, [System.Diagnostics.CodeAnalysis.MaybeNullWhen(false)] out ColumnValue value)
        {
            if (computedName is not null && string.Equals(key, computedName, StringComparison.OrdinalIgnoreCase))
            {
                value = computed;
                return true;
            }

            if (row.TryGetValue(key, out value))
                return true;

            if (columns?.Exists(c => string.Equals(c.Name, key, StringComparison.OrdinalIgnoreCase)) == true)
            {
                value = ColumnValue.Null;
                return true;
            }

            return false;
        }

        public ColumnValue this[string key] => TryGetValue(key, out ColumnValue? value) ? value : throw new KeyNotFoundException(key);

        public bool ContainsKey(string key) => TryGetValue(key, out _);

        public IEnumerable<string> Keys => computedName is null ? row.Keys : row.Keys.Append(computedName);

        public IEnumerable<ColumnValue> Values => Keys.Select(key => this[key]);

        public int Count => Keys.Count();

        public IEnumerator<KeyValuePair<string, ColumnValue>> GetEnumerator() =>
            Keys.Select(key => new KeyValuePair<string, ColumnValue>(key, this[key])).GetEnumerator();

        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => GetEnumerator();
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
