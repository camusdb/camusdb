
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.StateMachines;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Flux;
using CamusDB.Core.Flux.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.Diagnostics;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

public sealed class TableColumnDropper
{
    private readonly ILogger<ICamusDB> logger;

    public TableColumnDropper(ILogger<ICamusDB> logger)
    {
        this.logger = logger;
    }

    private static void Validate(DatabaseDescriptor database, TableDescriptor table, AlterColumnTicket ticket)
    {
        // Before the index check, which would also refuse the column (a foreign-key column is always an
        // index key column) but with a message that hides the real dependency.
        Catalogs.Apply.ForeignKeyDependencyRules.RequireColumnNotInForeignKey(database.Schema, table.Schema, ticket.Column.Name);

        // A CHECK names its columns in SQL text, so a drop would leave a condition over a missing
        // column that passes every row and no longer replays. Refused, as for an index column.
        Catalogs.Apply.CheckConstraintColumnRules.RequireColumnNotInCheck(table.Schema, ticket.Column.Name);

        foreach (KeyValuePair<string, TableIndexSchema> index in table.AllIndexes)
        {
            if (index.Value.Columns.Contains(ticket.Column.Name))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "Column cannot be dropped because it is part of an index"
                );

            // An expression index reads the column through its expression, so dropping the column would
            // leave a key that no row can compute. Refused, as for a key column; drop the index first.
            if (index.Value.HasExpressions && IndexKeyRows.KeyReads(index.Value, ticket.Column.Name))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column cannot be dropped because the expression index '{index.Value.Name}' reads it"
                );

            // A covering index materializes its included columns into every entry value, so dropping
            // one would orphan payload the index still encodes. Reject (drop/recreate the index first).
            if (index.Value.IncludeColumns.Contains(ticket.Column.Name))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column cannot be dropped because it is an INCLUDE column of index '{index.Value.Name}'"
                );
        }

        bool hasColumn = false;

        foreach (TableColumnSchema column in table.Schema.Columns!)
        {
            if (string.Equals(column.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase))
            {
                hasColumn = true;
                break;
            }
        }

        if (!hasColumn)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Column " + ticket.Column.Name + " does not exist in table " + table.Name
            );
    }

    internal async Task<int> DropColumn(CatalogsManager catalogs, KvTransaction tx, QueryExecutor queryExecutor, DatabaseDescriptor database, TableDescriptor table, AlterColumnTicket ticket)
    {
        Validate(database, table, ticket);

        if (!RewritesRows(database, table, ticket))
        {
            await catalogs.AlterTable(database, ticket, tx).ConfigureAwait(false);
            return 0;
        }

        AlterColumnFluxState state = new(
            catalogs: catalogs,
            tx: tx,
            database: database,
            table: table,
            ticket: ticket,
            queryExecutor: queryExecutor,
            indexes: new AlterColumnFluxIndexState()
        );

        FluxMachine<AlterColumnFluxSteps, AlterColumnFluxState> machine = new(state);

        return await AlterColumnInternal(machine, state);
    }

    /// <summary>
    /// False for a drop inside a transaction with a private schema: there the drop changes only the schema,
    /// as in PostgreSQL, so it neither counts every row against the transaction's write limit nor locks
    /// every row until COMMIT. No reader sees the dropped value: each stored row decodes with the layout it
    /// was written under, and its cells match the current columns by column id. The value leaves the disk
    /// when the row is next updated, because an UPDATE encodes an older-layout row again and removes the
    /// out-of-line values it does not write, or when the row is deleted.
    ///
    /// <para>A column with no id, from before column ids existed, matches by name, so a later column with
    /// the same name would read the old value. Its rows are still rewritten.</para>
    /// </summary>
    private static bool RewritesRows(DatabaseDescriptor database, TableDescriptor table, AlterColumnTicket ticket)
    {
        if (CamusDB.Core.Catalogs.Transactional.TransactionSchemaScope.OverlayFor(database) is null)
            return true;

        foreach (TableColumnSchema column in table.Schema.Columns!)
        {
            if (string.Equals(column.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase))
                return string.IsNullOrEmpty(column.Id);
        }

        return true;
    }

    private async Task<FluxAction> AlterSchema(AlterColumnFluxState state)
    {
        await state.Catalogs.AlterTable(state.Database, state.Ticket, state.Tx);

        return FluxAction.Continue;
    }

    private Task<FluxAction> LocateTuplesToAlterColumn(AlterColumnFluxState state)
    {
        AlterColumnTicket ticket = state.Ticket;

        QueryTicket queryTicket = new(
            txnState: state.Tx,
            databaseName: ticket.DatabaseName,
            tableName: ticket.TableName,
            index: null,
            projection: null,
            filters: null,
            where: null,
            orderBy: null,
            limit: null,
            offset: null,
            parameters: null
        );

        state.DataCursor = state.QueryExecutor.Query(state.Database, state.Table, queryTicket);

        return Task.FromResult(FluxAction.Continue);
    }

    private Task<FluxAction> AlterColumnUniqueIndexes(AlterColumnFluxState state)
    {
        return Task.FromResult(FluxAction.Continue);
    }

    private Task<FluxAction> AlterColumnMultiIndexes(AlterColumnFluxState state)
    {
        return Task.FromResult(FluxAction.Continue);
    }

    private async Task<FluxAction> AlterColumnRowsFromDisk(AlterColumnFluxState state)
    {
        if (state.DataCursor is null)
        {
            logger.LogWarning("Invalid rows to AlterColumn");
            return FluxAction.Abort;
        }

        TableDescriptor table = state.Table;
        KvTransaction tx = state.Tx;

        List<(ObjectIdValue, IReadOnlyDictionary<string, ColumnValue>)> pending = new(StoredRowRewriter.BatchRows);

        await foreach (QueryResultRow row in state.DataCursor)
        {
            pending.Add((row.RowId, row.Row));
            state.ModifiedRows++;

            if (pending.Count >= StoredRowRewriter.BatchRows)
            {
                await StoredRowRewriter.RewriteAsync(state.Database, table, tx, pending).ConfigureAwait(false);
                pending.Clear();
            }
        }

        await StoredRowRewriter.RewriteAsync(state.Database, table, tx, pending).ConfigureAwait(false);

        return FluxAction.Continue;
    }

    private async Task<int> AlterColumnInternal(FluxMachine<AlterColumnFluxSteps, AlterColumnFluxState> machine, AlterColumnFluxState state)
    {
        ValueStopwatch timer = ValueStopwatch.StartNew();

        machine.When(AlterColumnFluxSteps.AlterSchema, AlterSchema);
        machine.When(AlterColumnFluxSteps.LocateTupleToAlterColumn, LocateTuplesToAlterColumn);
        machine.When(AlterColumnFluxSteps.UpdateUniqueIndexes, AlterColumnUniqueIndexes);
        machine.When(AlterColumnFluxSteps.UpdateMultiIndexes, AlterColumnMultiIndexes);
        machine.When(AlterColumnFluxSteps.AlterColumnRow, AlterColumnRowsFromDisk);

        while (!machine.IsAborted)
            await machine.RunStep(machine.NextStep());

        TimeSpan timeTaken = timer.GetElapsedTime();

        Log.LogColumnDropped(logger, state.ModifiedRows, timeTaken);

        return state.ModifiedRows;
    }
}
