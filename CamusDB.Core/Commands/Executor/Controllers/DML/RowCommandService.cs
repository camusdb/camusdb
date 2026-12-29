
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

/// <summary>
/// The ticket-based row operations — insert, update, delete, scan, and point read — for callers that
/// build a typed ticket instead of sending SQL.
///
/// <para>Every one follows the same four steps in the same order, and the order is what keeps them
/// correct: validate the ticket, mark the transaction as having executed a statement, resolve the
/// database and table, then <b>pin the table's schema version into the transaction</b> before any
/// row is touched. The pin is what makes a statement read and write one schema: without it a
/// concurrent DDL could change the layout underneath a multi-step operation, and rows written before
/// and after the change would disagree about what they mean.</para>
///
/// <para>The two read paths additionally refuse a materialized view that is mid-refresh, because its
/// contents are a partially rebuilt relation rather than a queryable snapshot.</para>
///
/// <para><c>QueryById</c> is deliberately the one operation that does <em>not</em> mark a statement
/// executed: it is a point read used by transaction plumbing, not a user statement.</para>
/// </summary>
internal sealed class RowCommandService
{
    private readonly ExecutorContext context;

    private readonly RowInserter rowInserter;

    private readonly RowUpdater rowUpdater;

    private readonly RowDeleter rowDeleter;

    private readonly QueryExecutor queryExecutor;

    /// <summary>
    /// Reserves the values a row insert draws for its omitted sequence-backed columns, the same way
    /// SQL <c>INSERT</c> reserves them.
    /// </summary>
    private readonly Functions.SequenceStatementBinder sequenceBinder;

    internal RowCommandService(
        ExecutorContext context,
        RowInserter rowInserter,
        RowUpdater rowUpdater,
        RowDeleter rowDeleter,
        QueryExecutor queryExecutor,
        Functions.SequenceStatementBinder sequenceBinder
    )
    {
        // Captured at construction; a binder built later in the composing constructor would be
        // captured as null and fail only when a row insert first reaches a sequence default.
        ArgumentNullException.ThrowIfNull(sequenceBinder);

        this.context = context;
        this.rowInserter = rowInserter;
        this.rowUpdater = rowUpdater;
        this.rowDeleter = rowDeleter;
        this.queryExecutor = queryExecutor;
        this.sequenceBinder = sequenceBinder;
    }

    /// <summary>
    /// Inserts the ticket's rows. Guards the statement boundary as the SQL dispatcher does, under
    /// PostgreSQL's rule: a ticket on an aborted transaction is refused, and a ticket that fails (a
    /// later row's key conflict, a foreign-key check, a validation error) aborts the transaction, so
    /// the caller cannot commit the rows it was told were refused, nor run anything else on them. See
    /// <see cref="Transactions.KvTransaction.MarkRollbackOnly(string)"/>. A read-only transaction is
    /// refused before anything is read or locked (<see cref="Transactions.KvTransaction.RequireWritable"/>),
    /// and so are <see cref="Update"/> and <see cref="Delete"/>.
    /// </summary>
    internal async Task<InsertResult> Insert(InsertTicket ticket)
    {
        ticket.TxnState.ThrowIfRollbackOnly();

        try
        {
            ticket.TxnState.RequireWritable("INSERT");
            context.Validator.Validate(ticket);
            return await InsertCore(ticket).ConfigureAwait(false);
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(ticket.TxnState, miss))
        {
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(ticket.TxnState, miss);
        }
        catch (CamusDBException failure) when (Transactions.KvTransaction.IsFailureOfMovedSchema(ticket.TxnState, failure, out CamusDBException? conflict))
        {
            ticket.TxnState.MarkRollbackOnly(conflict);
            throw conflict;
        }
        catch (Exception ex)
        {
            ticket.TxnState.MarkRollbackOnly(ex);
            throw;
        }
    }

    private async Task<InsertResult> InsertCore(InsertTicket ticket)
    {
        DDL.EditionLifecycleService.RequireNoRowWriteInBlock(ticket.TxnState, "INSERT");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        // Before the mark, as a SQL statement does: the first statement binds the transaction to its edition.
        Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);
        ticket.TxnState.MarkStatementExecuted();

        // Captured before the table is opened; see WriteShapeClock for why the order matters.
        long writeShapeEpoch = database.WriteShape.Current;

        TableDescriptor table = await context.TableOpener.Open(database, ticket.TableName).ConfigureAwait(false);
        SelectStatementExecutor.PinForWrite(database, table, ticket.TxnState, writeShapeEpoch);

        InsertTicket prepared = await PrepareRowsAsync(database, table, ticket).ConfigureAwait(false);

        int inserted = await rowInserter.Insert(database, table, prepared).ConfigureAwait(false);
        context.Statistics.TrackInsert(database, table, inserted, prepared.Values);
        return new(database, table, inserted);
    }

    /// <summary>
    /// Gives the rows of a typed insert the form that every later step reads: the names of the schema, in
    /// a dictionary that ignores letter case, with values of the column types and with the defaults of the
    /// omitted columns.
    ///
    /// <para><b>The caller's rows are never modified.</b> Each prepared row is a new dictionary. The
    /// transports keep the request's row and hand it to every serializable retry; a row that had
    /// absorbed the first attempt's defaults would replay them as supplied values — a stale sequence
    /// value, and a refusal for an ALWAYS identity column the caller never named.</para>
    /// </summary>
    private async Task<InsertTicket> PrepareRowsAsync(DatabaseDescriptor database, TableDescriptor table, InsertTicket ticket)
    {
        List<TableColumnSchema> columns = table.Schema.Columns!;
        List<Dictionary<string, ColumnValue>> rows = ToSchemaRows(columns, ticket.Values);

        if (HasDefaultingColumn(columns))
            await ApplyColumnDefaultsAsync(database, table, ticket, rows).ConfigureAwait(false);

        return new InsertTicket(ticket.TxnState, ticket.DatabaseName, ticket.TableName, rows);
    }

    /// <summary>
    /// Copies each row into a dictionary that ignores letter case, like a row SQL INSERT builds, with
    /// each value under the schema's spelling of its column. An unknown name is kept as written; the
    /// insert validation refuses it by name. Two keys that name one column in different case are
    /// refused rather than resolved by whichever came last.
    ///
    /// <para>Each value is converted to the type of its column with the implicit conversions of SQL INSERT,
    /// so an integer is accepted for a <c>float64</c> column and a string for a <c>date</c> column. This
    /// runs before the defaults are drawn, so a row with a value that does not convert uses no value of a
    /// sequence. A pair of types with no conversion passes unchanged, and the row encoder refuses it.</para>
    ///
    /// <para>A row is copied also when its keys already have the schema's spelling. The transports send
    /// a case-sensitive dictionary, and some readers of the row use another spelling: a CHECK condition
    /// names its columns as the DDL wrote them. <c>CHECK (V &gt; 0)</c> on column <c>v</c> does not find
    /// the value in a case-sensitive row, reads NULL, and accepts a row that violates it.</para>
    /// </summary>
    private static List<Dictionary<string, ColumnValue>> ToSchemaRows(List<TableColumnSchema> columns, List<Dictionary<string, ColumnValue>> supplied)
    {
        Dictionary<string, TableColumnSchema> columnsByName = new(columns.Count, StringComparer.OrdinalIgnoreCase);
        foreach (TableColumnSchema column in columns)
            columnsByName.TryAdd(column.Name, column);

        List<Dictionary<string, ColumnValue>> rows = new(supplied.Count);

        foreach (Dictionary<string, ColumnValue> values in supplied)
        {
            Dictionary<string, ColumnValue> row = new(columns.Count, StringComparer.OrdinalIgnoreCase);

            foreach (KeyValuePair<string, ColumnValue> cell in values)
            {
                (string name, ColumnValue value) = columnsByName.TryGetValue(cell.Key, out TableColumnSchema? column)
                    ? (column.Name, Functions.CastScalarFunctions.CoerceToColumnType(cell.Value, column))
                    : (cell.Key, cell.Value);

                if (!row.TryAdd(name, value))
                    throw AssignmentTargets.RepeatedInsertColumn(name, "the inserted row");
            }

            rows.Add(row);
        }

        return rows;
    }

    /// <summary>
    /// Gives each row of a typed insert the defaults SQL <c>INSERT</c> gives a column its column list
    /// leaves out: a constant default, a function default evaluated per row (<c>gen_id()</c>,
    /// <c>gen_uuid_v7()</c>, <c>now()</c>), a <c>nextval</c> default, and an identity column's next
    /// value. A <c>GENERATED ALWAYS AS IDENTITY</c> column the row supplies is refused, as INSERT
    /// refuses it.
    ///
    /// <para>A row's keys are its column list, so a column is "omitted" exactly when the row has no
    /// key for it. A key present with a NULL value is a supplied NULL and is written as one, as an
    /// explicit <c>NULL</c> in a VALUES list is.</para>
    ///
    /// <para>The defaults are applied by <see cref="InsertRowShaper.ApplyOmittedDefaults"/> and the
    /// sequence values are reserved by <see cref="Functions.SequenceStatementBinder.BindAsync"/> —
    /// the code INSERT runs — so the two paths cannot disagree about what a default is. Every value
    /// a statement draws is reserved in one call per sequence before the first row is defaulted.</para>
    ///
    /// <para>Changes <paramref name="rows"/>, which must be the copies that <see cref="ToSchemaRows"/>
    /// made and never the rows of the caller.</para>
    /// </summary>
    private async Task ApplyColumnDefaultsAsync(DatabaseDescriptor database, TableDescriptor table, InsertTicket ticket, List<Dictionary<string, ColumnValue>> rows)
    {
        InsertRowShaper[] shapers = new InsertRowShaper[rows.Count];
        List<string> sequenceDemand = [];
        bool defaultsReadStatementClock = false;

        InsertRowShaper? previous = null;

        for (int i = 0; i < rows.Count; i++)
        {
            List<string> fields = new(rows[i].Keys);

            Functions.SequenceDefaults.RequireNoValueForAlwaysIdentity(table.Schema, fields);

            // Consecutive rows usually name the same columns, so they share one shaper.
            InsertRowShaper shaper = previous is not null && previous.Fields.SequenceEqual(fields, StringComparer.Ordinal)
                ? previous
                : InsertRowShaper.Create(table.Schema, fields);

            previous = shaper;
            shapers[i] = shaper;
            sequenceDemand.AddRange(shaper.DefaultSequenceIds);
            defaultsReadStatementClock |= shaper.DefaultsReadStatementClock;
        }

        ExecuteSQLTicket bound = await sequenceBinder.BindAsync(
            database,
            new ExecuteSQLTicket(ticket.TxnState, ticket.DatabaseName, sql: "", parameters: null),
            statementAst: null,
            allowedRegion: null,
            // Rows may name different columns, so the demand is listed per row instead of being one
            // per-row list multiplied by the row count: each entry is one value of that sequence.
            rowCount: 1,
            defaultSequenceIds: sequenceDemand,
            statementKind: "INSERT",
            CancellationToken.None).ConfigureAwait(false);

        // A clock default (DEFAULT now()) reads the transaction time from the parameters, so every row
        // of the batch takes one time.
        if (defaultsReadStatementClock)
            bound = Functions.ClockScalarFunctions.AttachStatementClock(bound);

        for (int i = 0; i < rows.Count; i++)
            shapers[i].ApplyOmittedDefaults(rows[i], bound.Parameters);

        Functions.SequenceStatementBinder.RecordDrawnValues(bound.Parameters, ticket.TxnState);
    }

    /// <summary>True when some writable column of the table gives an omitted value a default.</summary>
    private static bool HasDefaultingColumn(List<TableColumnSchema> columns)
    {
        foreach (TableColumnSchema column in columns)
        {
            if (column.DefaultValue is not null || column.DefaultFunction is not null || column.DefaultSequenceId is not null)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Updates the rows the ticket's filters select. Guarded at the statement boundary like
    /// <see cref="Insert"/>: refused on an aborted transaction, and a failure aborts the transaction.
    /// </summary>
    internal async Task<UpdateResult> Update(UpdateTicket ticket)
    {
        ticket.TxnState.ThrowIfRollbackOnly();

        try
        {
            ticket.TxnState.RequireWritable("UPDATE");
            context.Validator.Validate(ticket);
            return await UpdateCore(ticket).ConfigureAwait(false);
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(ticket.TxnState, miss))
        {
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(ticket.TxnState, miss);
        }
        catch (CamusDBException failure) when (Transactions.KvTransaction.IsFailureOfMovedSchema(ticket.TxnState, failure, out CamusDBException? conflict))
        {
            ticket.TxnState.MarkRollbackOnly(conflict);
            throw conflict;
        }
        catch (Exception ex)
        {
            ticket.TxnState.MarkRollbackOnly(ex);
            throw;
        }
    }

    private async Task<UpdateResult> UpdateCore(UpdateTicket ticket)
    {
        DDL.EditionLifecycleService.RequireNoRowWriteInBlock(ticket.TxnState, "UPDATE");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        // Before the mark, as a SQL statement does: the first statement binds the transaction to its edition.
        Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);
        ticket.TxnState.MarkStatementExecuted();

        // Captured before the table is opened; see WriteShapeClock for why the order matters.
        long writeShapeEpoch = database.WriteShape.Current;

        TableDescriptor table = await context.TableOpener.Open(database, ticket.TableName).ConfigureAwait(false);
        SelectStatementExecutor.PinForWrite(database, table, ticket.TxnState, writeShapeEpoch);

        // The locate scan reads at one statement timestamp, as on the SQL path.
        Kommander.Time.HLCTimestamp? statementTimestamp = database.Transactions.TryMintStatementTimestamp(
            ticket.TxnState, out Kommander.Time.HLCTimestamp timestamp) ? timestamp : null;

        int updated = await rowUpdater.Update(queryExecutor, database, table, ticket, statementTimestamp: statementTimestamp).ConfigureAwait(false);

        // The statistics look a column up by the schema's spelling, and the keys of the request can have
        // another letter case.
        Dictionary<string, ColumnValue>? assigned = ticket.PlainValues is null ? null : new(ticket.PlainValues, StringComparer.OrdinalIgnoreCase);
        context.Statistics.TrackUpdate(database, table, updated, assigned);
        return new(database, table, updated);
    }

    /// <summary>
    /// Deletes the rows the ticket's filters select. Guarded at the statement boundary like
    /// <see cref="Insert"/>: refused on an aborted transaction, and a failure (a foreign-key check runs
    /// after the row deletes) aborts the transaction.
    /// </summary>
    /// <returns>The number of deleted rows</returns>
    internal async Task<DeleteResult> Delete(DeleteTicket ticket)
    {
        ticket.TxnState.ThrowIfRollbackOnly();

        try
        {
            ticket.TxnState.RequireWritable("DELETE");
            context.Validator.Validate(ticket);
            return await DeleteCore(ticket).ConfigureAwait(false);
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(ticket.TxnState, miss))
        {
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(ticket.TxnState, miss);
        }
        catch (CamusDBException failure) when (Transactions.KvTransaction.IsFailureOfMovedSchema(ticket.TxnState, failure, out CamusDBException? conflict))
        {
            ticket.TxnState.MarkRollbackOnly(conflict);
            throw conflict;
        }
        catch (Exception ex)
        {
            ticket.TxnState.MarkRollbackOnly(ex);
            throw;
        }
    }

    private async Task<DeleteResult> DeleteCore(DeleteTicket ticket)
    {
        DDL.EditionLifecycleService.RequireNoRowWriteInBlock(ticket.TxnState, "DELETE");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        // Before the mark, as a SQL statement does: the first statement binds the transaction to its edition.
        Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);
        ticket.TxnState.MarkStatementExecuted();

        // Captured before the table is opened; see WriteShapeClock for why the order matters.
        long writeShapeEpoch = database.WriteShape.Current;

        TableDescriptor table = await context.TableOpener.Open(database, ticket.TableName).ConfigureAwait(false);
        SelectStatementExecutor.PinForWrite(database, table, ticket.TxnState, writeShapeEpoch);

        // The locate scan reads at one statement timestamp, as on the SQL path.
        Kommander.Time.HLCTimestamp? statementTimestamp = database.Transactions.TryMintStatementTimestamp(
            ticket.TxnState, out Kommander.Time.HLCTimestamp timestamp) ? timestamp : null;

        int deleted = await rowDeleter.Delete(queryExecutor, database, table, ticket, statementTimestamp: statementTimestamp).ConfigureAwait(false);
        context.Statistics.TrackDelete(database, table, deleted);
        return new(database, table, deleted);
    }

    /// <summary>
    /// Queries table data specifying filters and sorts
    /// </summary>
    /// <param name="ticket"></param>
    /// <returns></returns>
    internal async Task<(DatabaseDescriptor, IAsyncEnumerable<QueryResultRow>)> Query(QueryTicket ticket)
    {
        // A read on an aborted transaction is refused, and a read that fails aborts the transaction, as
        // every statement does (see Insert).
        ticket.TxnState.ThrowIfRollbackOnly();

        try
        {
            context.Validator.Validate(ticket);

            DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);

            Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);
            ticket.TxnState.MarkStatementExecuted();

            TableDescriptor table = await context.TableOpener.Open(database, ticket.TableName).ConfigureAwait(false);
            MaterializedViewAccessGuard.RequireReadable(table);
            SelectStatementExecutor.PinSchemaVersion(database, table, ticket.TxnState);
            RequireOrderColumns(table, ticket.OrderBy);

            return (database, ticket.TxnState.AbortOnFailure(queryExecutor.Query(database, table, ticket)));
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(ticket.TxnState, miss))
        {
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(ticket.TxnState, miss);
        }
        catch (Exception ex)
        {
            ticket.TxnState.MarkRollbackOnly(ex);
            throw;
        }
    }

    /// <summary>
    /// Refuses an ORDER BY key on a column that <paramref name="table"/> does not have. SQL binds its
    /// names before it makes a ticket, and a row request has no such step. Without this check the sort
    /// finds the problem when it compares two rows: it reports an internal error, and a result of zero
    /// or one row hides the problem.
    ///
    /// <para>A name matches as the sort resolves it: without regard to case, and by the part after the
    /// last dot when the whole name is not a column.</para>
    /// </summary>
    private static void RequireOrderColumns(TableDescriptor table, List<QueryOrderBy>? orderBy)
    {
        if (orderBy is null)
            return;

        foreach (QueryOrderBy key in orderBy)
        {
            if (key.IsExpression || HasReadableColumn(table, key.ColumnName))
                continue;

            int dot = key.ColumnName.LastIndexOf('.');
            if (dot >= 0 && HasReadableColumn(table, key.ColumnName[(dot + 1)..]))
                continue;

            throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, $"Unknown column: {key.ColumnName}");
        }
    }

    private static bool HasReadableColumn(TableDescriptor table, string name)
    {
        foreach (TableColumnSchema column in table.Schema.Columns ?? [])
        {
            if (string.Equals(column.Name, name, StringComparison.OrdinalIgnoreCase) && SchemaElementStateRules.IsReadable(column))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Queries a table by the row's id. Guarded like <see cref="Query"/>.
    /// </summary>
    /// <param name="ticket"></param>
    /// <returns></returns>
    internal async Task<IAsyncEnumerable<Dictionary<string, ColumnValue>>> QueryById(QueryByIdTicket ticket)
    {
        ticket.TxnState.ThrowIfRollbackOnly();

        try
        {
            context.Validator.Validate(ticket);

            DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
            Catalogs.Editions.EditionScope.BindAtFirstStatement(database, ticket.TxnState);

            TableDescriptor table = await context.TableOpener.Open(database, ticket.TableName).ConfigureAwait(false);
            MaterializedViewAccessGuard.RequireReadable(table);
            SelectStatementExecutor.PinSchemaVersion(database, table, ticket.TxnState);

            return ticket.TxnState.AbortOnFailure(queryExecutor.QueryById(database, table, ticket));
        }
        catch (CamusDBException miss) when (Catalogs.Editions.EditionScope.IsMissAcrossMigrationStart(ticket.TxnState, miss))
        {
            throw Catalogs.Editions.EditionScope.RetryAfterMigrationStart(ticket.TxnState, miss);
        }
        catch (Exception ex)
        {
            ticket.TxnState.MarkRollbackOnly(ex);
            throw;
        }
    }}
