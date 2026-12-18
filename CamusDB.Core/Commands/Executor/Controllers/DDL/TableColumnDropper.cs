
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.Diagnostics;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// <c>ALTER TABLE … DROP COLUMN</c>: the checks of a drop, and the drop itself, outside a transaction, inside a
/// transaction with a private schema, and at the completion or rollback of a schema edition.
///
/// <para><b>A column with an id changes the schema only, and rewrites no row.</b> The drop takes no row lock, so a
/// transaction that holds a row lock on the table does not stop it, and a transaction does not count every row
/// against its write limit. No reader sees the dropped value: a stored row decodes with the layout it was written
/// under and matches its cells to the current columns by column id, and a later column with the same name gets a
/// new id. The value stays on disk, out-of-line values included, until the row is next written: an UPDATE encodes
/// the row under the current layout and removes the out-of-line values it does not write, and a DELETE removes the
/// row.</para>
///
/// <para><b>Nothing that can fail runs after the schema change.</b> <see cref="CatalogsManager.AlterTable"/>
/// publishes the change when it returns, before the statement's KV transaction commits, and a rollback of that
/// transaction does not take it back. A step after it that fails, such as a row write that meets another
/// transaction's row lock, would report a retryable failure for a change that is already in place, and the retry
/// would then fail because the column is gone.</para>
///
/// <para><b>A column with no id</b>, from a table stored before column ids existed, matches a stored cell by name,
/// so a later column with the same name would read the old value. Its rows are written again with NULL in the
/// column before the schema change, in the statement's transaction (<see cref="ClearColumnInStoredRowsAsync"/>).
/// A row lock fails the statement with the column still in place. A row that another transaction writes between
/// the rewrite and the schema change keeps its value.</para>
/// </summary>
public sealed class TableColumnDropper
{
    private readonly ILogger<ICamusDB> logger;

    public TableColumnDropper(ILogger<ICamusDB> logger)
    {
        this.logger = logger;
    }

    /// <summary>
    /// The refusals of a column drop: a column of a foreign key, of a CHECK, of an index (key, expression or
    /// INCLUDE column), or a column that does not exist. A schema edition runs the same checks before it hides
    /// a column that its block drops, so the completion can drop that column later.
    /// </summary>
    internal static void Validate(DatabaseDescriptor database, TableDescriptor table, AlterColumnTicket ticket)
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

        // During a schema edition migration a write computes a column from its USING expression; the
        // expression must still find each column that it reads. The completion and the rollback clear every
        // expression before they drop a column.
        if (hasColumn && table.Schema.Columns!.Find(c => string.Equals(c.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase)) is { } dropped)
        {
            foreach (TableColumnSchema column in table.Schema.Columns!)
            {
                if (column.UsingExpression is { } expression && !ReferenceEquals(column, dropped)
                    && Array.IndexOf(expression.ColumnIds, dropped.Id) >= 0)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Column '{dropped.Name}' cannot be dropped because the {expression.Clause} expression of column " +
                        $"'{expression.ColumnName}' reads it. Complete or roll back the edition first");
            }
        }

        if (!hasColumn)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Column " + ticket.Column.Name + " does not exist in table " + table.Name
            );
    }

    /// <summary>
    /// Drops the column of <paramref name="ticket"/> from <paramref name="table"/> and returns the number of rows
    /// rewritten, which is zero for a column with an id (see the class summary).
    /// </summary>
    internal async Task<int> DropColumn(CatalogsManager catalogs, KvTransaction tx, QueryExecutor queryExecutor, DatabaseDescriptor database, TableDescriptor table, AlterColumnTicket ticket)
    {
        Validate(database, table, ticket);

        TableColumnSchema dropped = table.Schema.Columns!.Find(
            c => string.Equals(c.Name, ticket.Column.Name, StringComparison.OrdinalIgnoreCase))!;

        if (!string.IsNullOrEmpty(dropped.Id))
        {
            await catalogs.AlterTable(database, ticket, tx).ConfigureAwait(false);
            return 0;
        }

        ValueStopwatch timer = ValueStopwatch.StartNew();

        int rewritten = await ClearColumnInStoredRowsAsync(queryExecutor, database, table, tx, ticket, dropped).ConfigureAwait(false);

        await catalogs.AlterTable(database, ticket, tx).ConfigureAwait(false);

        Log.LogColumnDropped(logger, rewritten, timer.GetElapsedTime());

        return rewritten;
    }

    /// <summary>
    /// Writes each stored row of <paramref name="table"/> again, under the current layout, with NULL in
    /// <paramref name="dropped"/>, and returns the number of rows written. Runs before the schema change, so a row
    /// lock that another transaction holds fails the statement while the column is still in place. The writes hold
    /// their row locks until <paramref name="tx"/> commits, after the schema change.
    /// </summary>
    private static async Task<int> ClearColumnInStoredRowsAsync(
        QueryExecutor queryExecutor,
        DatabaseDescriptor database,
        TableDescriptor table,
        KvTransaction tx,
        AlterColumnTicket ticket,
        TableColumnSchema dropped)
    {
        QueryTicket queryTicket = new(
            txnState: tx,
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

        List<ObjectIdValue> pending = new(StoredRowRewriter.BatchRows);
        int rewritten = 0;

        await foreach (QueryResultRow row in queryExecutor.Query(database, table, queryTicket).ConfigureAwait(false))
        {
            pending.Add(row.RowId);

            if (pending.Count >= StoredRowRewriter.BatchRows)
            {
                rewritten += await RewriteBatchAsync(database, table, tx, pending, dropped).ConfigureAwait(false);
                pending.Clear();
            }
        }

        rewritten += await RewriteBatchAsync(database, table, tx, pending, dropped).ConfigureAwait(false);

        return rewritten;
    }

    /// <summary>
    /// Reads the rows <paramref name="rowIds"/> again with every writable column of the current schema and writes
    /// them back with NULL in <paramref name="dropped"/>. Returns the number of rows written. The query that found the
    /// rows reads the columns of a <c>SELECT *</c>, which leave out a column with a hidden name: a column that a schema
    /// edition retired, or that its rollback moves. A rewrite from the query rows would lose the values of that column.
    /// </summary>
    private static async Task<int> RewriteBatchAsync(
        DatabaseDescriptor database, TableDescriptor table, KvTransaction tx, List<ObjectIdValue> rowIds, TableColumnSchema dropped)
    {
        if (rowIds.Count == 0)
            return 0;

        ReadOnlyMemory<byte>?[] stored = await table.Store.GetRowsBatch(tx, rowIds).ConfigureAwait(false);

        RowEncoder.DictionaryDecodeState decodeState = new();
        List<(ObjectIdValue, IReadOnlyDictionary<string, ColumnValue>)> rows = new(rowIds.Count);

        for (int i = 0; i < rowIds.Count; i++)
        {
            if (stored[i] is not { } data)
                continue;

            Dictionary<string, ColumnValue> values = await RowEncoder.DecodeWritableAsync(
                table.Schema, tx.TransactionId, rowIds[i], data,
                visibilitySchemaVersion: table.Schema.Version,
                decodeState: decodeState).ConfigureAwait(false);

            // A value the row does not hold is encoded as NULL.
            values.Remove(dropped.Name);
            rows.Add((rowIds[i], values));
        }

        await StoredRowRewriter.RewriteAsync(database, table, tx, rows).ConfigureAwait(false);

        return rows.Count;
    }
}
