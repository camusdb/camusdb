
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Linq;
using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.StateMachines;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Flux;
using CamusDB.Core.Flux.Models;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.Diagnostics;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Controllers.Queries.Spill;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.Util.ObjectIds;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Updates the rows an UPDATE statement matches, with their index entries, and checks the foreign keys
/// whose columns the statement assigns (see <see cref="ForeignKeyStatementChecker"/>).
/// </summary>
public sealed class RowUpdater
{
    private readonly ILogger<ICamusDB> logger;

    private readonly StatisticsManager? _stats;

    /// <summary>Opens the related tables a foreign-key check reads.</summary>
    private readonly TableOpener tableOpener;

    /// <summary>The engine's trigger runtime; null on a controller built without an engine.</summary>
    private readonly Extensions.TriggerRuntime? triggers;

    internal RowUpdater(ILogger<ICamusDB> logger, TableOpener tableOpener, StatisticsManager? stats = null, Extensions.TriggerRuntime? triggers = null)
    {
        ArgumentNullException.ThrowIfNull(tableOpener);

        this.logger = logger;
        this.tableOpener = tableOpener;
        _stats = stats;
        this.triggers = triggers;
    }

    private static void ValidateIfColumnExists(List<TableColumnSchema> columns, Dictionary<string, TableIndexSchema> indexes, string columnName)
    {
        bool hasColumn = false;

        for (int i = 0; i < columns.Count; i++)
        {
            TableColumnSchema column = columns[i];

            if (string.IsNullOrEmpty(columnName))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Invalid or empty column name in values list");

            if (string.Equals(column.Name, columnName, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsWritable(column))
            {
                hasColumn = true;
                break;
            }
        }

        if (!hasColumn)
            throw new CamusDBException(
                CamusDBErrorCodes.UnknownColumn,
                $"Unknown column '{columnName}' in column list"
            );

        if (indexes.TryGetValue(CamusDBConstants.PrimaryKeyInternalName, out TableIndexSchema? indexSchema))
        {
            if (indexSchema.Columns.Contains(columnName, StringComparer.OrdinalIgnoreCase))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Cannot update primary key column '{columnName}': delete the row and insert it with the new key");
        }
    }

    private static void ValidatePlainValues(List<TableColumnSchema> columns, Dictionary<string, TableIndexSchema> indexes, Dictionary<string, ColumnValue> plainValues, bool checkNotNull)
    {
        if (plainValues.Count == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Missing columns list to update");

        foreach (KeyValuePair<string, ColumnValue> columnValue in plainValues)
            ValidateIfColumnExists(columns, indexes, columnValue.Key);

        if (!checkNotNull)
            return;

        foreach (TableColumnSchema columnSchema in columns)
        {
            if (!SchemaElementStateRules.IsWritable(columnSchema))
                continue;

            if (!columnSchema.NotNull)
                continue;

            if (!plainValues.TryGetValue(columnSchema.Name, out ColumnValue? columnValue))
                continue;

            if (columnValue.Type == ColumnType.Null)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.NotNullViolation,
                    $"Column '{columnSchema.Name}' cannot be null"
                );
            }
        }
    }

    private static void ValidateExprValues(List<TableColumnSchema> columns, Dictionary<string, TableIndexSchema> indexes, Dictionary<string, NodeAst> exprValues, bool checkNotNull)
    {
        if (exprValues.Count == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Missing columns list to update");

        foreach (KeyValuePair<string, NodeAst> columnValue in exprValues)
            ValidateIfColumnExists(columns, indexes, columnValue.Key);

        if (!checkNotNull)
            return;

        foreach (TableColumnSchema columnSchema in columns)
        {
            if (!SchemaElementStateRules.IsWritable(columnSchema))
                continue;

            if (!columnSchema.NotNull)
                continue;

            if (!exprValues.TryGetValue(columnSchema.Name, out NodeAst? columnValue))
                continue;

            if (columnValue.nodeType == NodeType.Null)
                throw new CamusDBException(CamusDBErrorCodes.NotNullViolation, $"Column '{columnSchema.Name}' cannot be null");
        }
    }

    /// <param name="checkNotNull">
    /// False when the table has a BEFORE UPDATE trigger: the trigger runs before the row is validated
    /// and may replace a value the statement assigns, so the early refusal of a literal NULL or of a
    /// value of the wrong type would refuse a statement the trigger repairs. The structural checks (the
    /// column exists, the primary key is not assigned) still run here, and every written row still
    /// passes the NOT NULL and type checks after the trigger ran.
    /// </param>
    /// <returns>
    /// The types the statement check decided from the column types for the SET values and the WHERE, or
    /// null when it decided none. The caller makes it current with
    /// <see cref="StatementExpressionTypes.Enter"/> for the time the statement runs, so every row gets one
    /// type also where a NULL hides the type of a column.
    /// </returns>
    internal static StatementExpressionTypes? Validate(TableDescriptor table, UpdateTicket ticket, bool checkNotNull = true)
    {
        if (ticket.PlainValues is not null && ticket.ExprValues is not null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Cannot specify both plan and sql expr values at the same time");

        List<TableColumnSchema> columns = table.Schema.Columns!;
        Dictionary<string, TableIndexSchema> indexes = table.Indexes;

        if (ticket.PlainValues is not null)
            ValidatePlainValues(columns, indexes, ticket.PlainValues, checkNotNull);

        if (ticket.ExprValues is not null)
            ValidateExprValues(columns, indexes, ticket.ExprValues, checkNotNull);

        // The statement checks run here, so an error in the SET values or the WHERE does not depend on
        // which rows match: an unknown column or function, a known type mismatch, a value the column cannot
        // take, a non-boolean WHERE, and a CASE, COALESCE, IFNULL or IF whose inputs have no common type.
        ConditionalResultTypes.ColumnTypeLookup lookup = ConditionalResultTypes.RequiredLookupFor(table.Schema);
        StatementExpressionTypes types = new();

        if (ticket.ExprValues is not null)
            foreach ((string columnName, NodeAst value) in ticket.ExprValues)
            {
                if (checkNotNull && FindWritableColumn(columns, columnName) is { } column)
                    ConditionalResultTypes.CheckAssignment(value, column, lookup, types);
                else
                    ConditionalResultTypes.Check(value, lookup, types, allowAggregates: false);
            }

        ConditionalResultTypes.CheckCondition(ticket.Where, lookup, types, "WHERE", allowAggregates: false);

        return types.IsEmpty ? null : types;
    }

    private static TableColumnSchema? FindWritableColumn(List<TableColumnSchema> columns, string columnName)
    {
        foreach (TableColumnSchema column in columns)
        {
            if (string.Equals(column.Name, columnName, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsWritable(column))
                return column;
        }

        return null;
    }

    /// <summary>
    /// The statement's UPDATE triggers on <paramref name="table"/>, or null. For a statement that
    /// updates rows it located itself (<c>INSERT … ON CONFLICT DO UPDATE</c>) and fires the AFTER
    /// triggers once, after its last write.
    /// </summary>
    internal Extensions.StatementTriggers? CreateStatementTriggers(DatabaseDescriptor database, TableDescriptor table, KvTransaction tx) =>
        triggers?.ForStatement(database, table, tx, TriggerEventSet.Update);

    /// <summary>
    /// The foreign-key checker for a statement that assigns <paramref name="exprValues"/> to rows it
    /// located itself; see <see cref="ForeignKeyStatementChecker.ForUpdatesAsync"/>. Build it before the
    /// first write, and complete it after the last.
    /// </summary>
    internal ValueTask<ForeignKeyStatementChecker> CreateStatementCheckerAsync(
        DatabaseDescriptor database, TableDescriptor table, KvTransaction tx, Dictionary<string, NodeAst> exprValues, bool assignsEveryColumn) =>
        ForeignKeyStatementChecker.ForUpdatesAsync(database, table, tableOpener, tx, plainValues: null, exprValues, assignsEveryColumn);

    /// <summary>
    /// Updates the rows the ticket selects and returns how many it changed.
    ///
    /// <para>With <paramref name="aborts"/>, a retryable Kahuna abort of the locate scan's row read or
    /// of the write phase's lock, read or write is recorded there instead of thrown, the statement stops
    /// where it was, and the count returned is meaningless: the caller tests
    /// <see cref="RetryableAbortSink.HasAbort"/> first. See <see cref="RetryableAbortSink"/>.</para>
    ///
    /// <para>With <paramref name="returning"/>, each written chunk hands the new image of its rows to
    /// the collector after the chunk's batch write succeeded. The write phase then also decodes the
    /// columns the RETURNING list reads; see <see cref="UpdateLocatedRowsAsync"/>.</para>
    ///
    /// <para>With <paramref name="statementTimestamp"/>, the locate scan reads at that timestamp in the
    /// statement read mode (<see cref="UpdateFluxState.StatementTimestamp"/>). Null reads the latest
    /// committed value.</para>
    /// </summary>
    internal async Task<int> Update(
        QueryExecutor queryExecutor,
        DatabaseDescriptor database,
        TableDescriptor table,
        UpdateTicket ticket,
        RetryableAbortSink? aborts = null,
        DML.WriteReturningPlan.ReturningRowCollector? returning = null,
        Kommander.Time.HLCTimestamp? statementTimestamp = null)
    {
        MaterializedViewAccessGuard.RequireWritable(table);

        // Bound before the first write, so a trigger that cannot bind on this node refuses the
        // statement before it changes anything. Bound before validation and the foreign-key checker,
        // too: a BEFORE trigger can repair a NULL and can change any column, which widens the checks
        // the checker must prepare.
        Extensions.StatementTriggers? rowTriggers = triggers?.ForStatement(database, table, ticket.TxnState, TriggerEventSet.Update);

        StatementExpressionTypes? expressionTypes = Validate(table, ticket, checkNotNull: rowTriggers is not { HasBefore: true });

        // Current until the statement returns: the locate scan, the re-check of each locked row, the SET
        // values and the AFTER triggers all run inside it.
        using StatementExpressionTypes.Scope expressionTypesScope = StatementExpressionTypes.Enter(expressionTypes);

        // Decided from the assigned columns before any row is read, and built before the first write:
        // it opens and pins the related tables, which may throw SchemaCatchingUp.
        ForeignKeyStatementChecker foreignKeys = await ForeignKeyStatementChecker.ForUpdatesAsync(
            database, table, tableOpener, ticket.TxnState, ticket.PlainValues, ticket.ExprValues,
            assignsEveryColumn: rowTriggers is { HasBefore: true }).ConfigureAwait(false);

        UpdateFluxState state = new(
            database: database,
            table: table,
            ticket: ticket,
            queryExecutor: queryExecutor,
            retryableAborts: aborts
        )
        {
            ForeignKeys = foreignKeys,
            Returning = returning,
            Triggers = rowTriggers,
            StatementTimestamp = statementTimestamp
        };

        FluxMachine<UpdateFluxSteps, UpdateFluxState> machine = new(state);

        int updated = await UpdateInternal(machine, state).ConfigureAwait(false);

        // After the statement's last write, never before: see ForeignKeyStatementChecker. A statement
        // that recorded a retryable abort did not complete, and is not checked.
        if (updated > 0 && foreignKeys.HasWork && aborts is not { HasAbort: true })
            await foreignKeys.CompleteAsync(ticket.TxnState).ConfigureAwait(false);

        // After the last write and the constraint checks; never for a statement that did not complete.
        if (rowTriggers is not null && aborts is not { HasAbort: true })
            await rowTriggers.FireAfterAsync().ConfigureAwait(false);

        return updated;
    }

    private static CompositeColumnValue GetColumnValue(Dictionary<string, ColumnValue> rowValues, string[] columnNames, ColumnValue? extraUniqueValue = null)
    {
        ColumnValue[] columnValues = new ColumnValue[extraUniqueValue is null ? columnNames.Length : columnNames.Length + 1];

        for (int i = 0; i < columnNames.Length; i++)
        {
            string name = columnNames[i];

            if (!rowValues.TryGetValue(name, out ColumnValue? columnValue))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "A null value was found for unique key field '" + name + "'"
                );

            columnValues[i] = columnValue;
        }

        if (extraUniqueValue is not null)
            columnValues[^1] = extraUniqueValue;

        return new(columnValues);
    }

    /// <summary>
    /// Walks a unique index's key columns once and reports, for the old and the new image of a row,
    /// whether the row qualifies for an entry (no absent and no NULL indexed column — NULLs are
    /// distinct, so such a row carries no unique entry) and whether the key values are identical.
    /// <para>
    /// This reads the indexed cells directly, so an update that leaves the index untouched — the
    /// common case — never builds a <see cref="CompositeColumnValue"/> for either image.
    /// </para>
    /// <para>
    /// The qualification pass completes before any value is compared, and the comparison runs only
    /// when both images qualify — the same order the two composite keys imposed when they were built
    /// first and compared afterwards. It walks the columns in order and stops at the first difference,
    /// which is what <see cref="CompositeColumnValue.CompareTo"/> does over the same values, so a
    /// later pair that would fail to compare is reached in exactly the same cases as before.
    /// <paramref name="keyUnchanged"/> is only meaningful when both images qualify.
    /// </para>
    /// </summary>
    private static void CompareUniqueKeyColumns(
        Dictionary<string, ColumnValue> oldRow,
        Dictionary<string, ColumnValue> newRow,
        string[] columnNames,
        out bool oldHasKey,
        out bool newHasKey,
        out bool keyUnchanged)
    {
        bool oldQualifies = true;
        bool newQualifies = true;

        for (int i = 0; i < columnNames.Length; i++)
        {
            string name = columnNames[i];

            if (!oldRow.TryGetValue(name, out ColumnValue? oldValue) || oldValue.Type == ColumnType.Null)
                oldQualifies = false;

            if (!newRow.TryGetValue(name, out ColumnValue? newValue) || newValue.Type == ColumnType.Null)
                newQualifies = false;
        }

        oldHasKey = oldQualifies;
        newHasKey = newQualifies;
        keyUnchanged = true;

        if (!oldQualifies || !newQualifies)
            return;

        // Both images qualify, so every indexed column is present and non-NULL in both.
        for (int i = 0; i < columnNames.Length; i++)
        {
            if (oldRow[columnNames[i]].CompareTo(newRow[columnNames[i]]) != 0)
            {
                keyUnchanged = false;
                return;
            }
        }
    }

    /// <summary>
    /// Walks a non-unique index's key columns once and reports whether the old and the new image of a
    /// row hold identical key values. The row id tie-breaker appended to a non-unique key is the same
    /// value on both sides, so it can never change the outcome and is not compared here.
    /// <para>
    /// A key column absent from either row is an internal error, as it is when the composite key is
    /// built. Both images are checked in full — the old one first, then the new one — before any value
    /// is compared, so the failure names the same column, in the same order, that building the two
    /// keys up front reported.
    /// </para>
    /// </summary>
    private static bool MultiKeyColumnsUnchanged(
        Dictionary<string, ColumnValue> oldRow,
        Dictionary<string, ColumnValue> newRow,
        string[] columnNames)
    {
        RequireKeyColumns(oldRow, columnNames);
        RequireKeyColumns(newRow, columnNames);

        for (int i = 0; i < columnNames.Length; i++)
        {
            if (oldRow[columnNames[i]].CompareTo(newRow[columnNames[i]]) != 0)
                return false;
        }

        return true;
    }

    /// <summary>
    /// Throws when any of the index's key columns is absent from the row, with the same error and the
    /// same message the composite-key builder raises for the first missing column.
    /// </summary>
    private static void RequireKeyColumns(Dictionary<string, ColumnValue> rowValues, string[] columnNames)
    {
        for (int i = 0; i < columnNames.Length; i++)
        {
            if (!rowValues.ContainsKey(columnNames[i]))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "A null value was found for unique key field '" + columnNames[i] + "'"
                );
        }
    }

    /// <summary>
    /// Materializes the stored/payload (INCLUDE) tuple for a covering index, or <see langword="null"/>
    /// for a plain index. Called lazily, only from a branch that emits an index entry, so an update
    /// whose entry is skipped (key and included values unchanged) never serializes or byte-checks a
    /// payload it would discard.
    /// </summary>
    private static byte[]? BuildIncludeTuple(TableIndexSchema index, Dictionary<string, ColumnValue> newRow, CamusDBOptions options)
        => index.HasIncludeColumns
            ? IndexIncludeValueCodec.EncodeTupleChecked(index.IncludeColumns, newRow, index.Name, options)
            : null;

    private async Task<FluxAction> LocateTuplesToUpdate(UpdateFluxState state)
    {
        UpdateTicket ticket = state.Ticket;

        // Restrict scan-time decode to the columns the WHERE filter needs. The SET expressions are
        // evaluated in the write phase, on the row it reads after it locks the row, so their columns
        // are not needed here. Returns null when the WHERE contains subquery nodes — fall back to
        // full decode. A correlated subquery of a SET value runs here, so it decodes every column too.
        bool setSubqueries = HasCorrelatedSetValues(ticket);
        IReadOnlySet<string>? locateColumns = setSubqueries
            ? null
            : RequiredColumnAnalyzer.ComputeForLocate(ticket.Where, ticket.Filters, exprValues: null);

        QueryTicket queryTicket = new(
            txnState: ticket.TxnState,
            databaseName: ticket.DatabaseName,
            tableName: ticket.TableName,
            index: null,
            projection: null,
            filters: ticket.Filters,
            where: ticket.Where,
            orderBy: null,
            limit: ticket.Limit,
            offset: null,
            parameters: ticket.Parameters,
            locateColumns: locateColumns,
            exclusivePredicateLocks: true,
            probe: ticket.Probe,
            retryableAborts: state.RetryableAborts,
            existsSubqueries: ticket.ExistsSubqueries
        ) { WritesLocatedRows = true };

        // The locate scan reads at the statement timestamp, and the snapshot closes before the write
        // phase: the lock-then-read there must see the latest value. See UpdateFluxState.StatementTimestamp.
        using StatementSnapshotScope locateSnapshot = StatementSnapshotScope.Open(ticket.TxnState, state.StatementTimestamp);

        // Test-only interleaving point; see TestBeforeLocateHook. Read once so a concurrent clear cannot fault it.
        if (TestBeforeLocateHook is { } beforeLocateHook)
            await beforeLocateHook().ConfigureAwait(false);

        state.LocateTicket = queryTicket;

        // An update by primary key whose row id the store remembers has nothing to locate: the write
        // phase reads that row under its lock and re-checks the predicate there. The plan is built
        // once, and it runs only when it is not such a lookup.
        QueryPlan? plan = null;

        if (!setSubqueries && RememberedRowLocate.StatementQualifies(ticket.TxnState, state.StatementTimestamp, ticket.Where, ticket.Limit, ticket.ExistsSubqueries))
        {
            plan = state.QueryExecutor.PlanQuery(state.Database, state.Table, queryTicket);

            if (RememberedRowLocate.TryFrom(plan, out RememberedRowLocate? remembered))
            {
                SpillableRowList rememberedList = new(QueryExecutionContext.For(state.Database, queryTicket));
                state.RowsToUpdate = rememberedList;

                await rememberedList.AddAsync(new(remembered!.RowId, QueryResultRow.EmptyRow)).ConfigureAwait(false);
                await rememberedList.SealAsync().ConfigureAwait(false);

                state.RememberedRow = remembered;

                return FluxAction.Continue;
            }
        }

        return await LocateByQueryAsync(state, queryTicket, plan, setSubqueries).ConfigureAwait(false);
    }

    /// <summary>
    /// Runs the locate query and buffers the id of every row it matches in
    /// <see cref="UpdateFluxState.RowsToUpdate"/>. <paramref name="plan"/> is the query's plan when the
    /// caller already built it, and must not have been executed; null plans it here.
    /// </summary>
    private static async Task<FluxAction> LocateByQueryAsync(UpdateFluxState state, QueryTicket queryTicket, QueryPlan? plan, bool setSubqueries)
    {
        UpdateTicket ticket = state.Ticket;

        IAsyncEnumerable<QueryResultRow> cursor = plan is null
            ? state.QueryExecutor.Query(state.Database, state.Table, queryTicket)
            : state.QueryExecutor.ExecuteQueryPlan(plan);

        // The buffer keeps row-id-only records. The write phase never reads the located row's values:
        // it locks each row, reads it again, re-checks the predicate and evaluates every SET expression
        // against that locked read (see FlushUpdateChunk). Retaining the scanned row would pin, per
        // match, the decoded values (and for a borrowed-backed row its full KV bytes) for the life of
        // the buffer, and would spill those values when the buffer overflows to disk. The scan still
        // runs to completion and the list still seals before the first mutation, so the full match set
        // is fixed up front (Halloween barrier).
        SpillableRowList rowList = new(QueryExecutionContext.For(state.Database, queryTicket));

        // Handed to the state before the scan, so UpdateInternal disposes it on every path: after
        // an abort, and when the scan or a spill write throws (a conflict, a cancellation, a spill
        // limit). Either way the spill files the list wrote must be deleted.
        state.RowsToUpdate = rowList;

        // A correlated subquery of a SET value runs here, for the row as the statement found it, so it reads
        // at the statement timestamp and before the first write, as a subquery of the WHERE does: a row this
        // statement changes is still as it was for the subquery of a later row. The buffer keeps only the
        // values of those subqueries, which the write phase reads (see GetNewUpdatedRow).
        await foreach (QueryResultRow row in cursor.ConfigureAwait(false))
        {
            IReadOnlyDictionary<string, ColumnValue> cells = setSubqueries
                ? await SetSubqueryCellsAsync(ticket, row.Row, queryTicket, state.Database).ConfigureAwait(false)
                : QueryResultRow.EmptyRow;

            await rowList.AddAsync(new(row.RowId, cells)).ConfigureAwait(false);
        }

        // A scan that recorded an abort ended early: what it located is not the match set.
        if (state.RetryableAborts is { HasAbort: true })
            return FluxAction.Abort;

        await rowList.SealAsync().ConfigureAwait(false);

        return FluxAction.Continue;
    }

    /// <summary>
    /// Refuses a NULL in a NOT NULL column of the merged row, and a value past a column's length
    /// bound. The merged row is the stored row with the statement's assignments applied, so a NULL
    /// there is either one the statement assigned (a literal, or an expression that evaluated to NULL
    /// for this row) or one the row inherited.
    ///
    /// <para><b>A column that is not yet readable is judged only on a value the statement assigns.</b>
    /// While a column is <c>WriteOnly</c> during <c>ADD COLUMN</c>, the row inherits a value the
    /// statement never saw: the decoder's injected default for a row older than the column, which is
    /// NULL for a function or sequence default (every identity column), or the NULL placeholder of a
    /// row written while the column was <c>DeleteOnly</c>. The column's fill replaces both before the
    /// column becomes <c>Public</c>, so refusing them here turned a schema change into
    /// <see cref="CamusDBErrorCodes.NotNullViolation"/> errors for every UPDATE of an older row, for a
    /// column the statement could not read. A statement can still assign a staged column, and a NULL it
    /// assigns is refused as for any other column, so no NULL of a user's reaches the fill. Once the
    /// column is <c>Public</c> every row holds a value and the check applies in full.</para>
    /// </summary>
    private static void CheckForNotNulls(TableDescriptor table, Dictionary<string, ColumnValue> rowValues, IReadOnlySet<string> assignedColumns)
    {
        List<TableColumnSchema> columns = table.Schema.Columns!;

        foreach (TableColumnSchema columnSchema in columns)
        {
            if (!SchemaElementStateRules.IsWritable(columnSchema))
                continue;

            if (!columnSchema.NotNull)
                continue;

            if (!SchemaElementStateRules.IsReadable(columnSchema) && !assignedColumns.Contains(columnSchema.Name))
                continue;

            if (!rowValues.TryGetValue(columnSchema.Name, out ColumnValue? columnValue))
                continue;

            if (columnValue.Type == ColumnType.Null)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.NotNullViolation,
                    $"Column '{columnSchema.Name}' cannot be null"
                );
            }
        }

        foreach (TableColumnSchema columnSchema in columns)
        {
            if (!SchemaElementStateRules.IsWritable(columnSchema))
                continue;

            if (columnSchema.Type != ColumnType.String && columnSchema.Type != ColumnType.Bytes && columnSchema.IntegerBits is null)
                continue;

            if (!rowValues.TryGetValue(columnSchema.Name, out ColumnValue? columnValue))
                continue;

            if (columnValue.Type == ColumnType.Null)
                continue;

            if (columnSchema.IntegerBits is int bits)
                IntegerWidth.EnforceOnColumn(bits, columnValue, columnSchema.Name);
            else
                EnforceLengthBound(columnSchema, columnValue);
        }
    }

    private static void CoerceRowValues(TableDescriptor table, Dictionary<string, ColumnValue> rowValues)
    {
        foreach (TableColumnSchema column in table.Schema.Columns!)
        {
            if (!rowValues.TryGetValue(column.Name, out ColumnValue? val))
                continue;

            ColumnValue coerced = CastScalarFunctions.CoerceToColumnType(val, column);
            if (!ReferenceEquals(coerced, val))
                rowValues[column.Name] = coerced;
        }
    }

    private static void EnforceLengthBound(TableColumnSchema column, ColumnValue value)
    {
        if (column.Type == ColumnType.String)
        {
            int max = column.MaxLength ?? CamusDBConstants.DefaultStringMaxLength;
            int length = TextCodePoints.LengthForLimit(value.StrValue ?? "", max);
            if (length > max)
                throw new CamusDBException(
                    CamusDBErrorCodes.ValueTooLong,
                    $"value too long for column '{column.Name}' (max {max}, got {length})");
        }
        else if (column.Type == ColumnType.Bytes)
        {
            byte[] b = value.BytesValue ?? [];
            int max = column.MaxLength ?? CamusDBConstants.DefaultBytesMaxLength;
            if (b.Length > max)
                throw new CamusDBException(
                    CamusDBErrorCodes.ValueTooLong,
                    $"value too long for column '{column.Name}' (max {max}, got {b.Length})");
        }
    }

    /// <summary>True when a SET value of <paramref name="ticket"/> holds a correlated subquery.</summary>
    private static bool HasCorrelatedSetValues(UpdateTicket ticket)
    {
        if (ticket.ExistsSubqueries is null || ticket.ExprValues is null)
            return false;

        foreach (NodeAst value in ticket.ExprValues.Values)
        {
            if (CorrelatedSubqueryValues.Contains(value))
                return true;
        }

        return false;
    }

    /// <summary>The value of each correlated subquery of the SET values for one located row, as buffer cells.</summary>
    private static async ValueTask<IReadOnlyDictionary<string, ColumnValue>> SetSubqueryCellsAsync(
        UpdateTicket ticket,
        IReadOnlyDictionary<string, ColumnValue> row,
        QueryTicket locateTicket,
        DatabaseDescriptor database)
    {
        Dictionary<string, ColumnValue> parameters = CorrelatedSubqueryValues.NewRowParameters(locateTicket);

        foreach (NodeAst value in ticket.ExprValues!.Values)
        {
            if (CorrelatedSubqueryValues.Contains(value))
                await CorrelatedSubqueryValues.AddForRowAsync(value, row, locateTicket, database, parameters).ConfigureAwait(false);
        }

        return CorrelatedSubqueryValues.ToStoredCells(parameters);
    }

    /// <summary>
    /// Builds the new image of a row. Every SET expression is evaluated against
    /// <paramref name="currentRow"/>, the row the write phase read after it locked the row, and never
    /// against the row the locate scan returned. The locate read holds no lock at Read Committed, so a
    /// transaction that committed between the two reads would otherwise be overwritten by a value
    /// computed from the older row: <c>SET v = concat(v, 'x')</c> would drop the other append.
    /// Expressions read the old image only, so <c>SET a = b, b = a</c> swaps the two values.
    ///
    /// <para>A correlated subquery of a SET value is the one exception: it ran in the locate scan, for the
    /// row as the statement found it, and <paramref name="subqueryCells"/> holds its value. It reads the
    /// statement's snapshot, as in PostgreSQL. When a concurrent commit changes the row between the two
    /// reads, the subquery keeps the value it computed from the older row, as the check of a WHERE subquery
    /// keeps its answer (see <see cref="MutationRowRecheck"/>).</para>
    /// </summary>
    private static Dictionary<string, ColumnValue> GetNewUpdatedRow(
        Dictionary<string, ColumnValue> currentRow,
        UpdateTicket ticket,
        IReadOnlyDictionary<string, ColumnValue>? subqueryCells = null
    )
    {
        // Keyed case-insensitively so a SET clause written in a different case than the schema
        // (SET UserName = ... for a column stored as "username") overwrites the existing slot
        // rather than adding a second, case-variant key that the re-encode would ignore.
        // The copy constructor takes the BCL's bulk-copy path when the source dictionary uses the
        // same comparer (which the decode paths guarantee), skipping a per-column rehash per row.
        Dictionary<string, ColumnValue> rowValues = new(currentRow, StringComparer.OrdinalIgnoreCase);

        if (ticket.PlainValues is not null)
        {
            foreach (KeyValuePair<string, ColumnValue> keyValuePair in ticket.PlainValues)
                rowValues[keyValuePair.Key] = keyValuePair.Value;

            return rowValues;
        }

        if (ticket.ExprValues is not null)
        {
            Dictionary<string, ColumnValue>? parameters = ticket.Parameters;

            if (subqueryCells is { Count: > 0 })
            {
                parameters = ticket.Parameters is { } statement
                    ? new Dictionary<string, ColumnValue>(statement, statement.Comparer)
                    : new Dictionary<string, ColumnValue>();

                CorrelatedSubqueryValues.AddStoredCells(subqueryCells, parameters);
            }

            foreach (KeyValuePair<string, NodeAst> keyValuePair in ticket.ExprValues)
                rowValues[keyValuePair.Key] = SqlExecutor.EvalExpr(keyValuePair.Value, currentRow, parameters);

            return rowValues;
        }

        throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Invalid values in update ticket");
    }

    /// <summary>
    /// Test-only interleaving hook, awaited after the locate scan has chosen a chunk's rows and before the write phase
    /// locks and reads them again. Lets a test commit a competing update inside that window, which no external caller can
    /// time deterministically. Null (zero-cost) in production.
    /// </summary>
    internal Func<Task>? TestBeforeWriteHook;

    /// <summary>
    /// Test-only interleaving hook, awaited after the statement started (and minted its timestamp) and before the locate
    /// scan reads its first row. Lets a test commit a change that the locate scan must not see when it reads at the
    /// statement timestamp. Null (zero-cost) in production.
    /// </summary>
    internal Func<Task>? TestBeforeLocateHook;

    private async Task<FluxAction> UpdateRowsAndIndexes(UpdateFluxState state)
    {
        if (state.RowsToUpdate is null || state.LocateTicket is null)
        {
            logger.LogWarning("Invalid rows to update");
            return FluxAction.Abort;
        }

        TableDescriptor table = state.Table;
        UpdateTicket ticket = state.Ticket;
        KvTransaction tx = ticket.TxnState;

        // The predicate and every SET expression are evaluated against the locked read, so the columns
        // they reference must be decoded even on a row that carries its untouched large values.
        MutationRowRecheck recheck = MutationRowRecheck.Build(table.Schema, ticket.Where, ticket.Filters);
        IReadOnlySet<string>? evaluatedColumns = AddReturnedColumns(CollectEvaluatedColumns(table.Schema, ticket, recheck), state.Returning);

        // A trigger reads all of OLD, so a row decodes every column (a carried cell is still carried).
        if (state.Triggers is not null)
            evaluatedColumns = null;

        // One description of the write step for the whole statement: the statement's predicate is
        // re-checked on each locked read, and every SET expression is evaluated against it.
        QueryTicket locateTicket = state.LocateTicket;

        // The values of the correlated subqueries of the SET values, aligned with the row ids of a chunk.
        List<IReadOnlyDictionary<string, ColumnValue>>? chunkCells = HasCorrelatedSetValues(ticket) ? [] : null;

        LocatedRowUpdate update = new()
        {
            Database = state.Database,
            Table = table,
            Transaction = tx,
            AssignedColumns = CollectAssignedColumns(ticket),
            EvaluatedColumns = evaluatedColumns,
            ForeignKeys = state.ForeignKeys,
            Triggers = state.Triggers,
            RetryableAborts = state.RetryableAborts,
            ComputeNewRow = async (position, oldRow) =>
            {
                // A concurrent commit changed the row after the locate scan chose it, and it no longer
                // matches the statement's predicate.
                if (!recheck.IsEmpty && !await recheck.MatchesAsync(state.QueryExecutor, state.Database, locateTicket, oldRow).ConfigureAwait(false))
                    return null;

                return GetNewUpdatedRow(oldRow, ticket, chunkCells?[position]);
            }
        };

        if (await WriteLocatedRowsAsync(state, update, chunkCells).ConfigureAwait(false) == FluxAction.Abort)
            return FluxAction.Abort;

        if (state.RememberedRow is not { } remembered)
            return FluxAction.Continue;

        // The one row came from the row-id cache. A row that was there is the statement's answer,
        // whether or not it passed the re-check.
        state.RememberedRow = null;
        remembered.Settle(ticket.Probe);

        if (!remembered.RowGone)
            return FluxAction.Continue;

        // The remembered row is gone, and nothing was written. Its key may be absent, or live under a
        // new row id: the locate query answers that through the index, as it would have without the
        // remembered id.
        await state.RowsToUpdate.DisposeAsync().ConfigureAwait(false);
        state.RowsToUpdate = null;

        if (await LocateByQueryAsync(state, locateTicket, remembered.Plan, setSubqueries: false).ConfigureAwait(false) == FluxAction.Abort)
            return FluxAction.Abort;

        return await WriteLocatedRowsAsync(state, update, chunkCells).ConfigureAwait(false);
    }

    /// <summary>
    /// Drains <see cref="UpdateFluxState.RowsToUpdate"/> and rewrites its rows chunk by chunk.
    /// <paramref name="chunkCells"/> collects, per chunk, the correlated-subquery values of the SET
    /// list that <see cref="LocatedRowUpdate.ComputeNewRow"/> reads by position, or is null.
    /// </summary>
    private async Task<FluxAction> WriteLocatedRowsAsync(
        UpdateFluxState state,
        LocatedRowUpdate update,
        List<IReadOnlyDictionary<string, ColumnValue>>? chunkCells)
    {
        // Drain the matched-row buffer in bounded chunks so the heap retains at most chunkSize
        // writable rows and their index mutation sets simultaneously. Mirrors the delete path.
        int chunkSize = state.Database.Options.SpillEffectiveThreshold;
        List<ObjectIdValue> chunkRowIds = new(Math.Min(chunkSize, 64));

        // A write checks its time limit itself, at each row (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        await foreach (QueryResultRow queryRow in state.RowsToUpdate!.EnumerateAsync().ConfigureAwait(false))
        {
            statementDeadline?.ThrowIfExpired();

            // Drain-time retention check: the buffer holds row-id-only records, so a drained record
            // with columns means the locate phase retained scanned values it must not. Reading Count
            // on a lazy row is a layout lookup — it materializes nothing.
            if (_stats is not null && queryRow.Row.Count > _stats.DmlLocateBufferMaxColumnsSeen)
                _stats.DmlLocateBufferMaxColumnsSeen = queryRow.Row.Count;

            chunkRowIds.Add(queryRow.RowId);
            chunkCells?.Add(queryRow.Row);

            if (chunkRowIds.Count >= chunkSize)
            {
                await FlushUpdateChunk(update, chunkRowIds, state).ConfigureAwait(false);
                if (state.RetryableAborts is { HasAbort: true })
                    return FluxAction.Abort;

                chunkRowIds.Clear();
                chunkCells?.Clear();
            }
        }

        if (chunkRowIds.Count > 0)
        {
            await FlushUpdateChunk(update, chunkRowIds, state).ConfigureAwait(false);
            if (state.RetryableAborts is { HasAbort: true })
                return FluxAction.Abort;
        }

        return FluxAction.Continue;
    }

    /// <summary>
    /// Writes one chunk of located rows through <see cref="UpdateLocatedRowsAsync"/>, then hands the
    /// written rows' new images to the RETURNING collector in chunk order.
    /// </summary>
    private async Task FlushUpdateChunk(LocatedRowUpdate update, List<ObjectIdValue> rowIds, UpdateFluxState state)
    {
        Dictionary<string, ColumnValue>?[]? newImages = state.Returning is not null ? new Dictionary<string, ColumnValue>?[rowIds.Count] : null;

        // A row id taken from the row-id cache may name a row that is gone; the caller acts on that.
        bool[]? missing = state.RememberedRow is not null ? new bool[rowIds.Count] : null;

        // Such a row was also not read by the locate step, so the write phase may read it more than once.
        int written = await UpdateLocatedRowsAsync(update, rowIds, newImages, missing, rowsNotRead: state.RememberedRow is not null).ConfigureAwait(false);
        if (state.RetryableAborts is { HasAbort: true })
            return;

        if (missing is [true] && state.RememberedRow is { } remembered)
            remembered.RowGone = true;

        state.ModifiedRows += written;

        if (newImages is null)
            return;

        List<QueryResultRow> returnedRows = new(written);

        for (int i = 0; i < newImages.Length; i++)
        {
            if (newImages[i] is { } newRow)
                returnedRows.Add(new QueryResultRow(rowIds[i], newRow));
        }

        await state.Returning!.AddChunkAsync(returnedRows).ConfigureAwait(false);
    }

    /// <summary>The columns an UPDATE ticket assigns (its SET list), compared case-insensitively.</summary>
    internal static IReadOnlySet<string> CollectAssignedColumns(UpdateTicket ticket)
    {
        HashSet<string> assigned = new(StringComparer.OrdinalIgnoreCase);

        if (ticket.PlainValues is not null)
            assigned.UnionWith(ticket.PlainValues.Keys);
        if (ticket.ExprValues is not null)
            assigned.UnionWith(ticket.ExprValues.Keys);

        return assigned;
    }

    /// <summary>
    /// The schema-cased columns that the write phase evaluates on the locked read: the re-checked
    /// predicate's columns and the columns every SET expression reads. Null means every column, which
    /// is the answer whenever one of them cannot be named exactly (a subquery left in a SET expression,
    /// a name that is not a column of the current schema).
    /// </summary>
    private static IReadOnlySet<string>? CollectEvaluatedColumns(TableSchema schema, UpdateTicket ticket, MutationRowRecheck recheck)
    {
        if (recheck.Columns is null)
            return null;

        HashSet<string> referenced = new(recheck.Columns, StringComparer.OrdinalIgnoreCase);

        if (ticket.ExprValues is not null)
        {
            foreach (KeyValuePair<string, NodeAst> entry in ticket.ExprValues)
            {
                if (RequiredColumnAnalyzer.ContainsSubqueryNode(entry.Value))
                    return null;

                QueryExpressionWalker.CollectColumnReferences(entry.Value, referenced);
            }
        }

        return MutationRowRecheck.ToSchemaColumns(schema, referenced);
    }

    /// <summary>
    /// Adds the columns a RETURNING list reads to the columns the write phase decodes. A row that
    /// carries its untouched large values decodes only the columns it needs, and a column the RETURNING
    /// list reads but the update does not decode would reach the projection as NULL, with no error.
    /// Decoding a carried column does not write its large value again: the stored cell is still
    /// carried. Null (every column) when either side asks for every column.
    /// </summary>
    private static IReadOnlySet<string>? AddReturnedColumns(IReadOnlySet<string>? evaluatedColumns, DML.WriteReturningPlan.ReturningRowCollector? returning)
    {
        if (returning is null)
            return evaluatedColumns;

        if (evaluatedColumns is null || returning.RequiredColumns is not { } returned)
            return null;

        HashSet<string> combined = new(evaluatedColumns, StringComparer.OrdinalIgnoreCase);
        combined.UnionWith(returned);
        return combined;
    }

    /// <summary>
    /// What <see cref="UpdateLocatedRowsAsync"/> needs to rewrite a set of rows whose ids the caller
    /// already found: an UPDATE's locate scan, or the conflict set of an <c>INSERT … ON CONFLICT DO
    /// UPDATE</c>. Built once per statement and reused for every chunk.
    /// </summary>
    internal sealed class LocatedRowUpdate
    {
        public required DatabaseDescriptor Database { get; init; }

        public required TableDescriptor Table { get; init; }

        public required KvTransaction Transaction { get; init; }

        /// <summary>
        /// The columns the statement assigns, compared case-insensitively. Every other large column is
        /// carried from the stored row, and the NOT NULL check of a staged column judges only these
        /// (see <see cref="CheckForNotNulls"/>).
        /// </summary>
        public required IReadOnlySet<string> AssignedColumns { get; init; }

        /// <summary>
        /// The columns <see cref="ComputeNewRow"/> reads on the locked read, in schema case. Null means
        /// every column. With triggers, pass null: a trigger reads all of OLD.
        /// </summary>
        public IReadOnlySet<string>? EvaluatedColumns { get; init; }

        public ForeignKeyStatementChecker ForeignKeys { get; init; } = ForeignKeyStatementChecker.None;

        public Extensions.StatementTriggers? Triggers { get; init; }

        public RetryableAbortSink? RetryableAborts { get; init; }

        /// <summary>
        /// Builds the new image of the row at the given chunk position from its locked read, or returns
        /// null to leave the row unchanged and uncounted. The returned dictionary must be a new one,
        /// keyed case-insensitively; the old row must not be changed. It runs before the BEFORE UPDATE
        /// trigger, coercion and validation.
        /// </summary>
        public required Func<int, Dictionary<string, ColumnValue>, ValueTask<Dictionary<string, ColumnValue>?>> ComputeNewRow { get; init; }
    }

    /// <summary>
    /// Rewrites the rows <paramref name="rowIds"/> names, with their index entries, and returns how many
    /// it wrote. The order is the fix for a lost update at Read Committed, and it must be kept:
    /// <b>lock, then read, then re-check, then compute, then write</b>.
    ///
    /// <para>The caller found the rows without a lock. If this step computed <c>SET v = f(v)</c> from a
    /// row it read before it held the row's exclusive lock, a transaction that committed in between
    /// would be overwritten by a value computed from the older row, and both transactions would commit.
    /// <see cref="KvTableStore.LockAndReadRowsForMutationAsync"/> takes the exclusive row locks before
    /// the read, so the read returns the latest committed row and no other writer can change it until
    /// this transaction ends. <see cref="LocatedRowUpdate.ComputeNewRow"/> then decides on that row: an
    /// UPDATE re-checks its predicate there (<see cref="MutationRowRecheck"/>), so a row that a
    /// concurrent commit moved out of the WHERE is skipped and not counted. The old index entries also
    /// come from that read, so a concurrent change of an indexed column cannot leave a stale entry
    /// behind.</para>
    ///
    /// <para>A row that a concurrent transaction deleted before the lock has no read. It is skipped,
    /// and <paramref name="missing"/> (when given) records it, so a caller that expected the row can act
    /// on the absence.</para>
    ///
    /// <para><paramref name="newImages"/> (when given, aligned with <paramref name="rowIds"/>) receives
    /// the stored new image of each written row, only after the batch write succeeded. A skipped row
    /// keeps a null entry, so the images are exactly the counted rows, and each one shows the value
    /// computed from the locked read. AFTER UPDATE triggers are queued at the same point.</para>
    ///
    /// <para><b>A row that waits is read again.</b> With <paramref name="rowsNotRead"/> true, the caller says
    /// that the statement did not read the row before: its id came from the row-id cache. For one such row
    /// of an optimistic transaction there is no lock to take first, and a registered read would hold the
    /// transaction to the row from before a wait. The step then reads the row with no registration and writes
    /// it only if it did not change, and repeats both when it did
    /// (<see cref="KvTableStore.TryUpdateComparedRowAsync"/>). The order above is kept in effect, because the
    /// write proves the read. A statement with row triggers or a foreign-key check does not take this way:
    /// a second run of a BEFORE trigger, or a key recorded twice, would be visible. A row that turns out not
    /// to be written, because it is gone or fails the re-check, goes through the registered read, so the
    /// commit proves the decision.</para>
    ///
    /// <para>On a retryable abort recorded in <see cref="LocatedRowUpdate.RetryableAborts"/>, the step
    /// stops and returns 0; the caller tests the sink.</para>
    /// </summary>
    internal async Task<int> UpdateLocatedRowsAsync(
        LocatedRowUpdate update,
        List<ObjectIdValue> rowIds,
        Dictionary<string, ColumnValue>?[]? newImages = null,
        bool[]? missing = null,
        bool rowsNotRead = false)
    {
        TableDescriptor table = update.Table;
        KvTransaction tx = update.Transaction;

        // A nested statement run by an enclosing BEFORE trigger must not change a row that statement
        // still holds an image of; see TriggerReentrancyGuard.
        Extensions.TriggerReentrancyGuard.ThrowIfProtected(table.Id, rowIds);

        // Test-only interleaving point; see TestBeforeWriteHook. Read once so a concurrent clear cannot fault it.
        if (TestBeforeWriteHook is { } beforeWriteHook)
            await beforeWriteHook().ConfigureAwait(false);

        if (rowsNotRead && rowIds.Count == 1 && update.Triggers is null && !update.ForeignKeys.HasWork)
        {
            UpdateChunk compared = default;

            bool settled = await table.Store.TryUpdateComparedRowAsync(tx, rowIds[0], async rawRow =>
            {
                compared = await ComputeUpdateChunkAsync(update, rowIds, [rawRow], collectImages: newImages is not null, missing: null).ConfigureAwait(false);

                // A failed USING expression is recorded before the row is written, so it takes the path that
                // computes the row once.
                return compared is { Batch: [var row], PendingFailures: null or { Count: 0 } } ? row : null;
            }, update.RetryableAborts).ConfigureAwait(false);

            if (update.RetryableAborts is { HasAbort: true })
                return 0;

            if (settled)
                return CompleteUpdateChunk(update, compared, newImages);
        }

        // Lock the chunk's row keys, then batch-load their bytes in one Kahuna round trip. The bytes are
        // read raw: which large values to fetch is decided per row below.
        ReadOnlyMemory<byte>?[] rawRows = await table.Store.LockAndReadRowsForMutationAsync(tx, rowIds, default, LargeValueFetch.Raw, update.RetryableAborts).ConfigureAwait(false);
        if (update.RetryableAborts is { HasAbort: true })
            return 0;

        UpdateChunk chunk = await ComputeUpdateChunkAsync(update, rowIds, rawRows, collectImages: newImages is not null, missing).ConfigureAwait(false);

        // A failure for a column of an edition block that did not commit is recorded for that block, before the rows.
        if (chunk.PendingFailures is { Count: > 0 })
            await PendingUsingOutcome.RecordFailuresAsync(update.Database, table, tx, chunk.PendingFailures).ConfigureAwait(false);

        await table.Store.UpdateRowsBatch(tx, chunk.Batch, default, update.RetryableAborts).ConfigureAwait(false);
        if (update.RetryableAborts is { HasAbort: true })
            return 0;

        return CompleteUpdateChunk(update, chunk, newImages);
    }

    /// <summary>
    /// What <see cref="ComputeUpdateChunkAsync"/> computed from the rows of one chunk. Nothing of it took
    /// effect yet: the caller writes <see cref="Batch"/> and then calls <see cref="CompleteUpdateChunk"/>.
    /// </summary>
    /// <param name="Batch">The rows to write; a row that is gone or fails the re-check is not in it.</param>
    /// <param name="Images">The new image of each row of the batch with its chunk position, or null when no caller asked.</param>
    /// <param name="TriggeredRows">The old and new images for the AFTER triggers, or null without them.</param>
    /// <param name="PendingFailures">The failed USING expressions to record before the write, or null.</param>
    private readonly record struct UpdateChunk(
        List<KvTableStore.RowUpdate> Batch,
        List<(int Position, Dictionary<string, ColumnValue> Row)>? Images,
        List<(Dictionary<string, ColumnValue> Old, Dictionary<string, ColumnValue> New)>? TriggeredRows,
        List<PendingUsingFailure>? PendingFailures);

    /// <summary>
    /// Computes the update of each row of a chunk from <paramref name="rawRows"/>, the stored bytes aligned
    /// with <paramref name="rowIds"/>: the decode, the re-check, the SET values, the BEFORE triggers, the
    /// constraints, the encoded row and its index entries. It writes nothing. The BEFORE triggers and the
    /// foreign-key keys it records take effect at once, so a statement that has either must call it only once
    /// per chunk; see <see cref="UpdateLocatedRowsAsync"/>.
    /// </summary>
    private async Task<UpdateChunk> ComputeUpdateChunkAsync(
        LocatedRowUpdate update,
        List<ObjectIdValue> rowIds,
        ReadOnlyMemory<byte>?[] rawRows,
        bool collectImages,
        bool[]? missing)
    {
        TableDescriptor table = update.Table;
        KvTransaction tx = update.Transaction;

        // The rewritten row is stored under the current schema version, so its positional layout is
        // fixed for the whole chunk. Compiled once here rather than per row. The version and its
        // columns are read together, once: a schema change that lands while the chunk runs must not
        // give it the codec of one layout and the columns of another.
        (int schemaVersion, List<TableColumnSchema>? layoutColumns) = table.Schema.ReadLayout();
        List<TableColumnSchema> schemaColumns = layoutColumns!;
        CompiledRowCodec codec = await table.GetRowCodecAsync(tx.TransactionId, schemaVersion).ConfigureAwait(false);
        LargeValuePolicy largeValuePolicy = LargeValuePolicy.For(schemaColumns, update.Database.Options);

        // Index writability is fixed for the statement (the transaction pins the schema version),
        // so filter once per chunk instead of re-evaluating per index per row.
        List<TableIndexSchema> writableIndexes = SchemaElementStateRules.CollectWritableIndexes(table.Schema, table.AllIndexes);

        // The columns that this edition writes but cannot read, from the same column list as the layout.
        ComputedColumns? computed = ComputedColumns.For(table.Schema, schemaColumns);
        computed?.RequireNotAssigned(update.AssignedColumns);
        List<PendingUsingFailure>? pendingFailures = computed is { HasPending: true } ? [] : null;

        // With triggers, the evaluated columns are null, so a carried row still decodes every column. A
        // row whose BEFORE trigger changes a carried column stops carrying below.
        UpdateCarryPlan carry = UpdateCarryPlan.Build(table, schemaColumns, update.AssignedColumns, writableIndexes, update.EvaluatedColumns, update.ForeignKeys, computed);

        (ReadOnlyMemory<byte>?[] oldRows, ReadOnlyMemory<byte>?[] storedRows, List<int>?[] oldOutOfLine, bool[] carried) =
            await ResolveRowsForUpdateAsync(table, schemaVersion, tx, rowIds, rawRows, carry).ConfigureAwait(false);

        List<KvTableStore.RowUpdate> batch = new(rowIds.Count);
        List<(int Position, Dictionary<string, ColumnValue> Row)>? writtenImages = collectImages ? new(rowIds.Count) : null;
        List<(Dictionary<string, ColumnValue> Old, Dictionary<string, ColumnValue> New)>? triggeredRows =
            update.Triggers is { HasAfter: true } ? new(rowIds.Count) : null;

        // Per-chunk decode-plan caches: every row at the same stored schema version shares one resolved
        // plan instead of re-running schema-history lookups and visibility resolution per row. A row that
        // carries its untouched large values decodes a narrower column set, so it has its own cache.
        RowEncoder.DictionaryDecodeState decodeState = new();
        RowEncoder.DictionaryDecodeState carryDecodeState = new();

        // While this chunk's BEFORE triggers run, their SQL must not change a row this chunk read.
        object? reentrancy = update.Triggers is { HasBefore: true }
            ? Extensions.TriggerReentrancyGuard.Protect(table.Id, rowIds)
            : null;

        for (int i = 0; i < rowIds.Count; i++)
        {
            ObjectIdValue rowId = rowIds[i];
            ReadOnlyMemory<byte>? rawData = oldRows[i];

            // A concurrent transaction deleted the row and committed after the caller found it. There
            // is nothing left to update, which is what the statement would have seen had it started
            // later.
            if (rawData is null || rawData.Value.Length == 0)
            {
                if (missing is not null)
                    missing[i] = true;

                continue;
            }

            Dictionary<string, ColumnValue> oldRow = await RowEncoder.DecodeWritableAsync(
                table.Schema, tx.TransactionId, rowId, rawData.Value,
                requiredColumns: carried[i] ? carry.DecodedColumns : null,
                visibilitySchemaVersion: schemaVersion,
                decodeState: carried[i] ? carryDecodeState : decodeState
            ).ConfigureAwait(false);

            if (await update.ComputeNewRow(i, oldRow).ConfigureAwait(false) is not { } newRow)
                continue;

            // Before coercion and validation, so what a BEFORE trigger writes must still pass them. A
            // trigger that changed a carried column turns carrying off for this row only: its stored cell
            // no longer holds the value to write, so the row is encoded from NEW in full. Every other row
            // keeps copying its untouched large values.
            bool carryRow = carried[i];
            IReadOnlyList<TableColumnSchema>? changedByTrigger = null;

            if (update.Triggers is { HasBefore: true } beforeTriggers)
            {
                changedByTrigger = await beforeTriggers.FireBeforeAsync(oldRow, newRow).ConfigureAwait(false);

                if (changedByTrigger is not null && carryRow && carry.CarriesAny(schemaColumns, changedByTrigger))
                    carryRow = false;
            }

            CoerceRowValues(table, newRow);

            // A column that this edition writes but cannot read is computed again when the statement or a trigger
            // changed a column that its expression reads. After the coercion, so the expression reads the values
            // that the row stores. Without triggers the carry plan never carries such a column; with triggers every
            // column is decoded, so carrying can stop for this row only.
            if (computed?.ComputeForUpdate(newRow, carry.AssignedColumns, changedByTrigger, pendingFailures) is { } recomputed
                && carryRow && carry.CarriesAny(schemaColumns, recomputed))
                carryRow = false;
            CheckForNotNulls(table, newRow, carry.AssignedColumns);
            CheckEnforcer.EnforceOnRow(table, newRow);
            update.ForeignKeys.AddUpdatedRow(oldRow, newRow);

            // A carried cell is copied from the row as stored, never from the resolved row: resolution
            // clears the marks of a cell the update decodes, and copying that plain cell would write the
            // large value inline again instead of keeping its pointer.
            EncodedRow encoded = carryRow
                ? codec.EncodeStorageValue(RowSlotAdapter.FromRow(schemaColumns, newRow), largeValuePolicy, storedRows[i]!.Value.Span, carry.CarryMask)
                : codec.EncodeStorageValue(RowSlotAdapter.FromRow(schemaColumns, newRow), largeValuePolicy);

            (IReadOnlyList<KvTableStore.IndexDelete>? oldIndexEntries,
             IReadOnlyList<KvTableStore.IndexWrite>? newIndexEntries) =
                CollectIndexUpdates(writableIndexes, rowId, oldRow, newRow, update.Database.Options);

            batch.Add(new()
            {
                RowId = rowId,
                NewRowData = encoded.StorageValue,
                OldIndexEntries = oldIndexEntries,
                NewIndexEntries = newIndexEntries,
                LargeValues = encoded.OutOfLine,
                LargeValueDeletes = UnreferencedLargeValues(oldOutOfLine[i], encoded, carryRow ? carry.CarriedVariableOrdinals : null),
            });

            // The coerced new row is the value the encoder stored, so RETURNING reports the stored value.
            writtenImages?.Add((i, newRow));
            triggeredRows?.Add((oldRow, newRow));
        }

        if (update.Triggers is { HasBefore: true })
            Extensions.TriggerReentrancyGuard.Release(reentrancy);

        return new UpdateChunk(batch, writtenImages, triggeredRows, pendingFailures);
    }

    /// <summary>
    /// The steps that follow the batch write of a chunk: it hands out the new images, queues the AFTER
    /// triggers and logs the rows. Returns how many rows were written.
    /// </summary>
    private int CompleteUpdateChunk(LocatedRowUpdate update, UpdateChunk chunk, Dictionary<string, ColumnValue>?[]? newImages)
    {
        if (chunk.Images is not null)
        {
            foreach ((int position, Dictionary<string, ColumnValue> row) in chunk.Images)
                newImages![position] = row;
        }

        // Queued only once the batch is written: the AFTER triggers see exactly the counted rows.
        if (chunk.TriggeredRows is not null)
        {
            foreach ((Dictionary<string, ColumnValue> oldImage, Dictionary<string, ColumnValue> newImage) in chunk.TriggeredRows)
                update.Triggers!.QueueAfter(oldImage, newImage);
        }

        foreach (KvTableStore.RowUpdate row in chunk.Batch)
            Log.LogRowUpdated(logger, row.RowId);

        return chunk.Batch.Count;
    }

    /// <summary>
    /// Which columns of the current schema an update carries from the old row, and which columns it
    /// decodes. Two separate questions:
    /// <list type="bullet">
    ///   <item><b>Carry</b> (copy the stored cell, marks included, and write no large value): every
    ///   <c>string</c>, <c>bytes</c> or array column the statement does not assign. Its value cannot
    ///   change, so its stored form stays valid.</item>
    ///   <item><b>Decode</b>: every column that is not carried, plus a carried column that a writable
    ///   index uses as a key or INCLUDE column, that a CHECK constraint reads, or that the re-checked
    ///   predicate or a SET expression reads. The update compares, re-validates or evaluates those
    ///   values, so they are resolved, but the stored cell is still carried.</item>
    /// </list>
    /// A column that must be decoded is not a reason to write its large value again: a CHECK on a large
    /// column would otherwise make every small update rewrite the large value.
    /// </summary>
    private sealed class UpdateCarryPlan
    {
        /// <summary>Per stored ordinal of the current schema version: true when the column is carried.</summary>
        public required bool[] CarryMask { get; init; }

        /// <summary>Variable ordinals of the carried columns, in the current layout.</summary>
        public required HashSet<int> CarriedVariableOrdinals { get; init; }

        /// <summary>
        /// The names decoded from a row that carries: every column that is not carried, and each carried
        /// column that an index or a CHECK constraint reads.
        /// </summary>
        public required IReadOnlySet<string> DecodedColumns { get; init; }

        /// <summary>
        /// The columns the statement assigns (its SET list), compared case-insensitively. Every other
        /// column of the new row holds a value the row inherited from its stored form or from the
        /// decoder, which the NOT NULL check of a staged column must not judge (see
        /// <see cref="CheckForNotNulls"/>).
        /// </summary>
        public required IReadOnlySet<string> AssignedColumns { get; init; }

        public bool IsEmpty => CarriedVariableOrdinals.Count == 0;

        /// <summary>
        /// True when any of <paramref name="changed"/> is a carried column: a BEFORE trigger set it, so
        /// the row's stored cell no longer holds the value to write. <paramref name="columns"/> is the
        /// current schema's column list, whose positions the mask follows.
        /// </summary>
        public bool CarriesAny(List<TableColumnSchema> columns, IReadOnlyList<TableColumnSchema> changed)
        {
            for (int i = 0; i < columns.Count; i++)
            {
                if (!CarryMask[i])
                    continue;

                foreach (TableColumnSchema column in changed)
                {
                    if (string.Equals(columns[i].Name, column.Name, StringComparison.OrdinalIgnoreCase))
                        return true;
                }
            }

            return false;
        }

        /// <param name="evaluatedColumns">
        /// The columns the write phase evaluates on the locked read (predicate re-check and SET
        /// expressions), in schema case; null means every column.
        /// </param>
        /// <param name="foreignKeys">
        /// The statement's foreign-key checker. The columns it compares between the old and the new row
        /// are decoded even when carried.
        /// </param>
        /// <param name="assigned">The columns the statement assigns, compared case-insensitively.</param>
        /// <param name="computed">
        /// The columns that the writer computes (<see cref="ComputedColumns"/>), or null. The columns that the
        /// expressions of the assigned columns read are decoded, and a computed column that the statement computes
        /// again in each row is not carried.
        /// </param>
        public static UpdateCarryPlan Build(TableDescriptor table, List<TableColumnSchema> columns, IReadOnlySet<string> assigned, List<TableIndexSchema> writableIndexes, IReadOnlySet<string>? evaluatedColumns, ForeignKeyStatementChecker foreignKeys, ComputedColumns? computed)
        {
            HashSet<string> validated = new(StringComparer.OrdinalIgnoreCase);

            computed?.AddReadColumns(validated, assigned);

            foreach (TableIndexSchema index in writableIndexes)
            {
                // The columns an expression reads, not its hidden key name.
                IndexKeyRows.AddReadColumns(index, validated);
                validated.UnionWith(index.IncludeColumns);
            }

            if (table.Schema.CheckConstraints is { } checks)
            {
                foreach (CheckConstraintSchema check in checks)
                    validated.UnionWith(check.ReferencedColumns);
            }

            // Index key columns already cover these; named explicitly so that a later narrowing of the
            // decode cannot drop a column the foreign-key check compares.
            foreignKeys.CollectCheckedColumns(validated);

            if (evaluatedColumns is null)
            {
                foreach (TableColumnSchema column in columns)
                    validated.Add(column.Name);
            }
            else
            {
                validated.UnionWith(evaluatedColumns);
            }

            bool[] mask = new bool[columns.Count];
            HashSet<int> carriedOrdinals = [];
            HashSet<string> decoded = new(StringComparer.Ordinal);
            int variableOrdinal = 0;

            for (int i = 0; i < columns.Count; i++)
            {
                TableColumnSchema column = columns[i];
                bool variable = TableColumnSchema.SupportsStorageStrategy(column.Type);

                if (variable && SchemaElementStateRules.IsWritable(column) && !assigned.Contains(column.Name)
                    && computed?.RecomputesForAssigned(column.Name, assigned) != true)
                {
                    mask[i] = true;
                    carriedOrdinals.Add(variableOrdinal);

                    if (validated.Contains(column.Name))
                        decoded.Add(column.Name);
                }
                else
                {
                    decoded.Add(column.Name);
                }

                if (variable)
                    variableOrdinal++;
            }

            return new UpdateCarryPlan { CarryMask = mask, CarriedVariableOrdinals = carriedOrdinals, DecodedColumns = decoded, AssignedColumns = assigned };
        }
    }

    /// <summary>
    /// Decides, per row, whether the update carries untouched large values, and resolves exactly the
    /// cells the update then reads.
    ///
    /// <para>A row carries only when it has marked cells and was written under the current schema
    /// version: a carried cell is copied verbatim into the new row, and its out-of-line key is derived
    /// from the cell's variable ordinal, which is stable only within one layout. Such a row resolves only
    /// the columns <see cref="UpdateCarryPlan.DecodedColumns"/> names, so an update of a small column
    /// never rewrites a large value, and fetches one only when an index or a CHECK constraint reads it.
    /// A marked row of an older layout resolves everything and is rewritten in the new form. An unmarked
    /// row needs no resolution.</para>
    ///
    /// <para>Returns the resolved rows for decoding and, aligned with them, the rows as stored. A carried
    /// cell must be copied from the stored row, because resolution replaces a decoded cell with its plain
    /// value. The out-of-line ordinals of each old row are read from its pointers before resolution, so
    /// the caller can name the old keys the new row no longer points at.</para>
    /// </summary>
    private static async Task<(ReadOnlyMemory<byte>?[] rows, ReadOnlyMemory<byte>?[] storedRows, List<int>?[] outOfLine, bool[] carried)> ResolveRowsForUpdateAsync(
        TableDescriptor table,
        int schemaVersion,
        KvTransaction tx,
        List<ObjectIdValue> rowIds,
        ReadOnlyMemory<byte>?[] rawRows,
        UpdateCarryPlan carry)
    {
        List<int>?[] outOfLine = new List<int>?[rawRows.Length];
        bool[] carried = new bool[rawRows.Length];
        ReadOnlyMemory<byte>?[] storedRows = (ReadOnlyMemory<byte>?[])rawRows.Clone();

        List<ObjectIdValue>? carryIds = null, fullIds = null;
        List<int>? carryPositions = null, fullPositions = null;

        for (int i = 0; i < rawRows.Length; i++)
        {
            if (rawRows[i] is not { } row || !RowStorageForms.HasTrailer(row.Span))
                continue;

            outOfLine[i] = RowStorageForms.OutOfLineOrdinals(row.Span);

            int storedVersion = RowStorageForms.StoredVersion(System.Buffers.Binary.BinaryPrimitives.ReadUInt32LittleEndian(row.Span));
            if (!carry.IsEmpty && storedVersion == schemaVersion)
            {
                carried[i] = true;
                (carryIds ??= []).Add(rowIds[i]);
                (carryPositions ??= []).Add(i);
            }
            else
            {
                (fullIds ??= []).Add(rowIds[i]);
                (fullPositions ??= []).Add(i);
            }
        }

        if (carryIds is not null)
            await ResolveSubsetAsync(table, tx, rawRows, carryIds, carryPositions!, LargeValueFetch.Columns(table.Schema, carry.DecodedColumns, schemaVersion)).ConfigureAwait(false);

        if (fullIds is not null)
            await ResolveSubsetAsync(table, tx, rawRows, fullIds, fullPositions!, null).ConfigureAwait(false);

        return (rawRows, storedRows, outOfLine, carried);
    }

    private static async Task ResolveSubsetAsync(
        TableDescriptor table,
        KvTransaction tx,
        ReadOnlyMemory<byte>?[] rows,
        List<ObjectIdValue> ids,
        List<int> positions,
        LargeValueFetch? fetch)
    {
        ReadOnlyMemory<byte>?[] subset = new ReadOnlyMemory<byte>?[positions.Count];
        for (int i = 0; i < positions.Count; i++)
            subset[i] = rows[positions[i]];

        await table.Store.ResolveLargeValuesAsync(tx, ids, subset, fetch, latest: true).ConfigureAwait(false);

        for (int i = 0; i < positions.Count; i++)
            rows[positions[i]] = subset[i];
    }

    /// <summary>
    /// The old out-of-line ordinals the new row no longer points at: every old pointer ordinal, minus the
    /// ordinals the new row carries (their key is left untouched) and minus the ordinals the new row
    /// writes again (their key is overwritten in place). Null when nothing is left to delete.
    /// </summary>
    private static List<int>? UnreferencedLargeValues(List<int>? oldOrdinals, EncodedRow encoded, HashSet<int>? carriedOrdinals)
    {
        if (oldOrdinals is null)
            return null;

        List<int>? deletes = null;
        foreach (int ordinal in oldOrdinals)
        {
            if (carriedOrdinals is not null && carriedOrdinals.Contains(ordinal))
                continue;

            bool rewritten = false;
            if (encoded.OutOfLine is { } writes)
            {
                for (int w = 0; w < writes.Count; w++)
                {
                    if (writes[w].VariableOrdinal == ordinal)
                    {
                        rewritten = true;
                        break;
                    }
                }
            }

            if (!rewritten)
                (deletes ??= []).Add(ordinal);
        }

        return deletes;
    }

    /// <summary>
    /// Collects the old (to remove) and new (to put) secondary-index entries for a row, including only
    /// entries whose indexed columns actually changed. Either list is <see langword="null"/> when it has
    /// no entries, and each is built only once its first entry exists — so an unchanged-index update (the
    /// common case) allocates no per-row index lists.
    /// </summary>
    private static (IReadOnlyList<KvTableStore.IndexDelete>? Old, IReadOnlyList<KvTableStore.IndexWrite>? New)
        CollectIndexUpdates(
            IReadOnlyList<TableIndexSchema> writableIndexes,
            ObjectIdValue rowId,
            Dictionary<string, ColumnValue> oldRow,
            Dictionary<string, ColumnValue> newRow,
            CamusDBOptions options)
    {
        List<KvTableStore.IndexDelete>? oldEntries = null;
        List<KvTableStore.IndexWrite>? newEntries = null;

        // The row id tie-breaker appended to every non-unique key is the same value for every index of
        // this row, and ColumnValue is immutable, so one instance is built on first use and shared.
        ColumnValue? rowIdValue = null;

        for (int idx = 0; idx < writableIndexes.Count; idx++)
        {
            TableIndexSchema index = writableIndexes[idx];

            // Stored/payload (INCLUDE) columns live in the entry value, not the key. So an update that
            // leaves the key identical but changes an included value must still rewrite the entry value
            // (in place, on the same key) or a covering read would return stale payload. Computing
            // `includeChanged` only compares values (no serialization); the tuple is serialized lazily,
            // in the branches that actually emit an entry, so an update of an unrelated column pays
            // nothing for a covering index whose entry is skipped.
            bool includeChanged = index.HasIncludeColumns && IncludeColumnsChanged(index, oldRow, newRow);

            // An expression index reads its key through hidden key names. When no column the key
            // reads changed, the key is the same and the expressions are not evaluated; otherwise the
            // key rows carry their values, and the comparisons below decide whether the key moved
            // (lower(email) stays the same when only the case of email changes).
            Dictionary<string, ColumnValue> oldKeyRow = oldRow;
            Dictionary<string, ColumnValue> newKeyRow = newRow;
            if (index.Expressions is not null)
            {
                if (!includeChanged && !IndexKeyRows.InputsChanged(index, oldRow, newRow))
                    continue;

                oldKeyRow = IndexKeyRows.For(index, oldRow);
                newKeyRow = IndexKeyRows.For(index, newRow);
            }

            if (index.Type == IndexType.Unique)
            {
                // NULLs are distinct: a row with a NULL (or absent) value in any indexed column has no
                // unique index entry. So only delete the old entry if the old row had one, and only put
                // the new entry if the new row qualifies (value->NULL removes it, NULL->value adds it).
                // NULL qualification and key equality come from one pass over the indexed columns, so an
                // update that leaves this index alone builds no composite key at all.
                CompareUniqueKeyColumns(oldKeyRow, newKeyRow, index.Columns, out bool oldHasKey, out bool newHasKey, out bool keyUnchanged);

                // When the indexed columns are unchanged, skip the delete+insert cycle. On a root this
                // avoids a needless round-trip; on a branch it is required for correctness: the delete
                // writes a tombstone and a subsequent SetIfNotExists on the same key would hit that
                // tombstone and incorrectly throw DuplicateUniqueKeyValue (tombstone-replace for
                // in-place unique updates is not yet supported). The inherited index entry already
                // points to the correct rowId, and the row fetch returns the branch-local value via
                // the branch-aware read path.
                if (oldHasKey && newHasKey && keyUnchanged)
                {
                    // Key identical. Only work to do is refreshing the covered payload: overwrite the
                    // existing entry value in place (same key, this row's rowId) — no delete, and Set
                    // rather than SetIfNotExists (which would no-op on the already-present key).
                    if (includeChanged)
                        (newEntries ??= new()).Add(new KvTableStore.IndexWrite(index.KvId, GetColumnValue(newKeyRow, index.Columns), Unique: true, IncludeTuple: BuildIncludeTuple(index, newRow, options), Overwrite: true));
                    continue;
                }

                if (oldHasKey)
                    (oldEntries ??= new()).Add(new KvTableStore.IndexDelete(index.KvId, GetColumnValue(oldKeyRow, index.Columns), rowId, Unique: true));

                if (newHasKey)
                    (newEntries ??= new()).Add(new KvTableStore.IndexWrite(index.KvId, GetColumnValue(newKeyRow, index.Columns), Unique: true, IncludeTuple: BuildIncludeTuple(index, newRow, options)));
            }
            else if (index.Type == IndexType.Multi)
            {
                // Skip unchanged entries — same correctness requirement as the unique index case above.
                // The comparison reads the indexed cells directly, so an untouched index builds neither
                // composite key and does not even need the row id tie-breaker value.
                if (MultiKeyColumnsUnchanged(oldKeyRow, newKeyRow, index.Columns))
                {
                    // Key (incl. rowId tie-breaker) identical: overwrite the entry value in place to
                    // refresh the covered payload; no delete needed.
                    if (includeChanged)
                    {
                        rowIdValue ??= new(ColumnType.Id, rowId.ToString());

                        (newEntries ??= new()).Add(new KvTableStore.IndexWrite(index.KvId, GetColumnValue(newKeyRow, index.Columns, rowIdValue), Unique: false, IncludeTuple: BuildIncludeTuple(index, newRow, options), Overwrite: true));
                    }

                    continue;
                }

                rowIdValue ??= new(ColumnType.Id, rowId.ToString());

                (oldEntries ??= new()).Add(new KvTableStore.IndexDelete(index.KvId, GetColumnValue(oldKeyRow, index.Columns, rowIdValue), rowId, Unique: false));
                (newEntries ??= new()).Add(new KvTableStore.IndexWrite(index.KvId, GetColumnValue(newKeyRow, index.Columns, rowIdValue), Unique: false, IncludeTuple: BuildIncludeTuple(index, newRow, options)));
            }
            else if (index.Type == IndexType.Inverted)
            {
                // Only the difference: an entry both documents have stays, so an update that leaves
                // the document alone writes nothing, and one that changes a leaf writes two keys.
                if (MultiKeyColumnsUnchanged(oldRow, newRow, index.Columns))
                    continue;

                HashSet<string>? before = JsonbGinIndexKeys.EntriesOf(index, oldRow);
                HashSet<string>? after = JsonbGinIndexKeys.EntriesOf(index, newRow);
                rowIdValue ??= new(ColumnType.Id, rowId.ToString());

                if (before is not null)
                    foreach (string entry in before)
                        if (after is null || !after.Contains(entry))
                            (oldEntries ??= new()).Add(new KvTableStore.IndexDelete(index.KvId, JsonbGinIndexKeys.Key(entry, rowIdValue), rowId, Unique: false));

                if (after is not null)
                {
                    int added = 0;
                    foreach (string entry in after)
                    {
                        if (before is null || !before.Contains(entry))
                        {
                            (newEntries ??= new()).Add(new KvTableStore.IndexWrite(index.KvId, JsonbGinIndexKeys.Key(entry, rowIdValue), Unique: false));
                            added++;
                        }
                    }

                    JsonbGinIndexKeys.CheckEntryWrites(index, added, options.MaxMutationsPerTransaction);
                }
            }
        }

        return (oldEntries, newEntries);
    }

    /// <summary>
    /// True when any of the index's stored/payload (INCLUDE) column values differs between the old and
    /// new row (a missing/absent value compares as NULL). Drives the in-place value rewrite for an
    /// update that leaves the key unchanged but changes covered payload. A covering read returns the
    /// stored value as it is, so the test is <see cref="IndexKeyRows.Identical"/> and not SQL equality:
    /// an update from <c>0.0</c> to <c>-0.0</c>, or from the jsonb <c>1</c> to <c>1.0</c>, must reach
    /// the entry.
    /// </summary>
    private static bool IncludeColumnsChanged(TableIndexSchema index, Dictionary<string, ColumnValue> oldRow, Dictionary<string, ColumnValue> newRow)
    {
        foreach (string includeColumn in index.IncludeColumns)
        {
            ColumnValue oldValue = oldRow.TryGetValue(includeColumn, out ColumnValue? o) ? o : ColumnValue.Null;
            ColumnValue newValue = newRow.TryGetValue(includeColumn, out ColumnValue? n) ? n : ColumnValue.Null;

            if (!IndexKeyRows.Identical(oldValue, newValue))
                return true;
        }

        return false;
    }

    private async Task<int> UpdateInternal(FluxMachine<UpdateFluxSteps, UpdateFluxState> machine, UpdateFluxState state)
    {
        ValueStopwatch timer = ValueStopwatch.StartNew();

        machine.When(UpdateFluxSteps.LocateTupleToUpdate, LocateTuplesToUpdate);
        machine.When(UpdateFluxSteps.UpdateRowsAndIndexes, UpdateRowsAndIndexes);

        try
        {
            while (!machine.IsAborted)
                await machine.RunStep(machine.NextStep()).ConfigureAwait(false);
        }
        finally
        {
            if (state.RowsToUpdate is not null)
                await state.RowsToUpdate.DisposeAsync().ConfigureAwait(false);
        }

        if (state.RetryableAborts is { HasAbort: true })
            return 0;

        TimeSpan timeTaken = timer.GetElapsedTime();

        Log.LogRowsUpdated(logger, state.ModifiedRows, timeTaken);

        return state.ModifiedRows;
    }
}
