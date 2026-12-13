
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Transactions;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers;

internal sealed class TableColumnAlterer
{
    private readonly CatalogsManager catalogs;

    private readonly TableColumnAdder tableColumnAdder;

    private readonly TableColumnDropper tableColumnDropper;

    public TableColumnAlterer(CatalogsManager catalogsManager, ILogger<ICamusDB> logger, Functions.SequenceStatementBinder sequenceBinder)
    {
        catalogs = catalogsManager;

        tableColumnAdder = new(logger, sequenceBinder);
        tableColumnDropper = new(logger);
    }

    public async Task<bool> Alter(QueryExecutor queryExecutor, DatabaseDescriptor database, TableDescriptor table, AlterTableTicket ticket, KvTransaction tx)
    {
        RejectDropOfTtlColumn(table, ticket);

        return ticket.Operation switch
        {
            // ADD COLUMN is staged by the schema-change coordinator (SchemaDdlService.AddColumnAsync) and
            // never runs inside one DDL transaction.
            AlterTableOperation.AddColumn => throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation, "ADD COLUMN does not run through the column alterer"),
            AlterTableOperation.DropColumn => await DropColumn(queryExecutor, database, table, ticket, tx).ConfigureAwait(false),
            AlterTableOperation.RenameColumn => await RenameColumn(database, table, ticket, tx).ConfigureAwait(false),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid alter table operation"),
        };
    }

    /// <summary>
    /// Refuses to drop the column a table's row-level TTL expires on.
    ///
    /// <para>Dropping it would leave <c>ttl_expiration_expression</c> pointing at nothing. Nothing would
    /// fail at drop time — the failure would surface later, inside a background sweep, as a table that
    /// silently stops expiring anything. A configuration error must be reported where it is made, so the
    /// user is told to <c>RESET (ttl)</c> first and the intent stays explicit.</para>
    ///
    /// <para>Renaming, by contrast, is allowed: the setting is rewritten to follow the new name (see
    /// <c>CatalogsManager</c>'s rename path), because the user's intent there is unambiguous.</para>
    /// </summary>
    private static void RejectDropOfTtlColumn(TableDescriptor table, AlterTableTicket ticket)
    {
        if (ticket.Operation != AlterTableOperation.DropColumn)
            return;

        if (table.Schema.Settings is null ||
            !table.Schema.Settings.TryGetValue(Catalogs.Models.TableSettings.TtlExpirationExpressionKey, out string? ttlColumn))
            return;

        if (!string.Equals(ttlColumn, ticket.Column.Name, StringComparison.OrdinalIgnoreCase))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Column '{ticket.Column.Name}' cannot be dropped while it is the row-level TTL expiration " +
            $"column of table '{table.Name}'; run ALTER TABLE {table.Name} RESET (ttl) first");
    }

    /// <summary>Test-only: see <see cref="TableColumnAdder.TestInterceptBeforeBatchLock"/>.</summary>
    internal Func<Task>? TestInterceptBeforeFillBatchLock
    {
        get => tableColumnAdder.TestInterceptBeforeBatchLock;
        set => tableColumnAdder.TestInterceptBeforeBatchLock = value;
    }

    /// <summary>
    /// Fills a newly added column at its <c>WriteOnly</c> step. See
    /// <see cref="TableColumnAdder.FillAddedColumnAsync"/>.
    /// </summary>
    internal Task<int> FillAddedColumnAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        string columnName,
        CancellationToken cancellationToken = default
    ) => tableColumnAdder.FillAddedColumnAsync(database, table, columnName, cancellationToken);

    /// <summary>
    /// Fills a newly added column in the rows of a table that the transaction created. See
    /// <see cref="TableColumnAdder.FillOwnRowsAsync"/>.
    /// </summary>
    internal Task<int> FillOwnRowsAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        string columnName,
        KvTransaction tx,
        IAsyncEnumerable<QueryResultRow> rows
    ) => tableColumnAdder.FillOwnRowsAsync(database, table, columnName, tx, rows);

    private async Task<bool> RenameColumn(DatabaseDescriptor database, TableDescriptor table, AlterTableTicket ticket, KvTransaction tx)
    {
        AlterColumnTicket alterColumnTicket = new(
            databaseName: database.Name,
            tableName: table.Name,
            column: ticket.Column,
            operation: AlterTableOperation.RenameColumn,
            newName: ticket.NewName
        );

        await catalogs.AlterTable(database, alterColumnTicket, tx).ConfigureAwait(false);

        return true;
    }

    private async Task<bool> DropColumn(QueryExecutor queryExecutor, DatabaseDescriptor database, TableDescriptor table, AlterTableTicket ticket, KvTransaction tx)
    {
        AlterColumnTicket alterColumnTicket = new(
            databaseName: database.Name,
            tableName: table.Name,
            column: ticket.Column,
            operation: ticket.Operation
        )
        {
            KeepsStoredRows = ticket.KeepsStoredRows,
        };

        await tableColumnDropper.DropColumn(catalogs, tx, queryExecutor, database, table, alterColumnTicket).ConfigureAwait(false);

        return true;
    }
}

