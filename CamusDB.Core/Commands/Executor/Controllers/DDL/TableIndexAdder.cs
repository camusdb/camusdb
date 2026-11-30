
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using CamusDB.Core;
using CamusDB.Core.Flux;
using CamusDB.Core.Flux.Models;
using CamusDB.Core.CommandsExecutor.Models.StateMachines;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Util.ObjectIds;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.Util.Diagnostics;
using CamusDB.Core.Transactions;
using Kahuna.Shared.KeyValue;
using CamusDB.Core.Storage.Kv;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// The checks every index add makes (<see cref="Validate"/>, <see cref="ResolveKey"/>), and the build of an
/// index on a table that the statement's own transaction created, under its private schema
/// (<see cref="AddIndex"/>). Only that transaction can see such a table before its commit, so the build runs
/// in the transaction, with no batch, lock pass or fence. An index on any other table is staged by the
/// schema-change coordinator (<see cref="SchemaDdlService.ExecuteStagedAddIndexAsync"/>).
/// </summary>
internal sealed class TableIndexAdder
{
    private readonly ILogger<ICamusDB> logger;

    public TableIndexAdder(ILogger<ICamusDB> logger)
    {
        this.logger = logger;
    }

    /// <summary>
    /// Checks an index add against <paramref name="table"/>: the name is free, the table stays below
    /// <see cref="CamusDBOptions.MaxIndexesPerTable"/>, and each key and INCLUDE column exists and has a
    /// type that the index can hold. Every form of the statement calls it (the staged build, the staged
    /// build of an explicit transaction and the build over a transaction's own rows), so the rules and the
    /// messages are the same in all of them.
    /// </summary>
    internal static void Validate(TableDescriptor table, AlterIndexTicket ticket, CamusDBOptions options)
    {
        if (ticket.Operation == AlterIndexOperation.AddPrimaryKey && table.AllIndexes.ContainsKey(ticket.IndexName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Primary key already exists on table '{table.Name}'"
            );

        if (table.AllIndexes.ContainsKey(ticket.IndexName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Index '{ticket.IndexName}' already exists on table '{table.Name}'"
            );

        // Index count cap — only for user-visible secondary indexes (not PK or ~-prefixed internals).
        if (ticket.Operation is AlterIndexOperation.AddIndex or AlterIndexOperation.AddUniqueIndex or AlterIndexOperation.AddInvertedIndex)
        {
            int maxIdx = options.MaxIndexesPerTable;
            if (maxIdx > 0)
            {
                int userIndexCount = 0;
                foreach (string key in table.AllIndexes.Keys)
                {
                    if (!key.StartsWith('~'))
                        userIndexCount++;
                }
                if (userIndexCount + 1 > maxIdx)
                    throw new CamusDBException(
                        CamusDBErrorCodes.SchemaLimitExceeded,
                        $"Table '{table.Name}' would exceed the maximum of {maxIdx} indexes per table");
            }
        }

        IndexColumnOrder.RejectDescendingOnUnsupportedType(
            ticket.Columns,
            ticket.IndexName,
            name => table.Schema.Columns!.Find(c => string.Equals(c.Name, name, StringComparison.OrdinalIgnoreCase))?.Type);

        foreach (ColumnIndexInfo indexColumn in ticket.Columns)
        {
            // An expression part is validated by the binder (ResolveKey), with its own error code.
            if (indexColumn.IsExpression)
                continue;

            TableColumnSchema? tableColumn = null;

            foreach (TableColumnSchema column in table.Schema.Columns!)
            {
                if (string.Equals(column.Name, indexColumn.Name, StringComparison.OrdinalIgnoreCase))
                {
                    tableColumn = column;
                    break;
                }
            }

            if (tableColumn is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{indexColumn.Name}' does not exist on table '{table.Name}'"
                );

            if (!SchemaElementStateRules.IsReadable(tableColumn) || !SchemaElementStateRules.IsWritable(tableColumn))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{indexColumn.Name}' is not public on table '{table.Name}'"
                );
        }

        RejectUnorderedKeyColumns(table, ticket);
        ValidateIncludeColumns(table, ticket, options);
    }

    /// <summary>
    /// Resolves the key of the index <paramref name="ticket"/> adds against the table: column ids,
    /// the names the write paths read, and each expression in its stored and bound form. Refuses an
    /// expression the index cannot hold (<see cref="CamusDBErrorCodes.InvalidIndexExpression"/>), an
    /// expression in a GIN index, and DESC on an expression whose type has no descending encoding.
    /// Shared by every add path.
    /// </summary>
    internal static ResolvedIndexKey ResolveKey(TableDescriptor table, AlterIndexTicket ticket)
    {
        ResolvedIndexKey key = IndexExpressionBinder.Resolve(
            table.Name,
            ticket.IndexName,
            ticket.Columns,
            IndexExpressionBinder.ColumnsOf(table.Schema.Columns));

        if (key.Expressions is { } expressions)
        {
            if (ticket.Operation is AlterIndexOperation.AddInvertedIndex or AlterIndexOperation.AddPrimaryKey)
                throw IndexExpressionBinder.Refused(ticket.IndexName, "only an ordered secondary index can have an expression key");

            RejectDescendingExpressions(ticket.IndexName, ticket.Columns, expressions);
        }

        return key;
    }

    /// <summary>
    /// The DESC rule of <see cref="IndexColumnOrder.RejectDescendingOnUnsupportedType"/> for the
    /// expression positions, whose type is the expression's result type.
    /// </summary>
    internal static void RejectDescendingExpressions(string indexName, ReadOnlySpan<ColumnIndexInfo> columns, BoundIndexExpression?[] expressions)
    {
        for (int i = 0; i < columns.Length && i < expressions.Length; i++)
        {
            if (columns[i].Order != OrderType.Descending || expressions[i] is not { } expression)
                continue;

            if (!IndexColumnOrder.SupportsDescending(expression.Type))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Descending index columns are not supported for type {expression.Type} (expression ({expression.Sql}) in index '{indexName}')");
        }
    }

    /// <summary>
    /// Validates the optional INCLUDE (stored/payload) column list: the combined key+include column
    /// count must be within <see cref="CamusDBOptions.MaxIndexColumns"/>, and each included column must
    /// exist and be public, must not duplicate another include column, and must not also be a key
    /// column of the same index (it would be stored twice with an ambiguous covered slot). Key-column
    /// existence/public checks already ran in <see cref="Validate"/>. Included columns are unordered
    /// payload, so no direction/type-ordering restriction applies here. Runs on every add path.
    /// </summary>
    /// <summary>
    /// Enforces the combined key+include column ceiling (<see cref="CamusDBOptions.MaxIndexColumns"/>)
    /// for a single index. A covering index duplicates each included value into every entry, so an
    /// unbounded column count is a storage/replication amplification hazard. Disabled when the config
    /// value is <c>&lt;= 0</c>. Shared by the add paths and the inline <c>CREATE TABLE</c> constraint
    /// builder.
    /// </summary>
    internal static void ValidateIndexColumnCount(string indexName, int keyColumnCount, int includeColumnCount, CamusDBOptions options)
    {
        int max = options.MaxIndexColumns;
        if (max <= 0)
            return;

        int total = keyColumnCount + includeColumnCount;
        if (total > max)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"Index '{indexName}' spans {total} columns ({keyColumnCount} key + {includeColumnCount} INCLUDE), exceeding the maximum of {max}");
    }

    /// <summary>
    /// Checks the key column types against the index kind before anything is staged. An ordered or
    /// unique index and a primary key refuse a jsonb column and an array column, because
    /// <see cref="KeyEncoder"/> has no key form for either. A GIN index takes exactly one jsonb column.
    /// Runs on every add path: single-node, cluster, and inside a transaction.
    /// <para>
    /// The check reads the declared column type, never the stored values. The backfill cannot be the
    /// check: for a jsonb value it fails with the index half-built, and a NULL array encodes, so an
    /// empty or all-NULL column passes the backfill. Every later write of a non-NULL array to that column
    /// then fails, and so does a read that seeks the index.
    /// </para>
    /// </summary>
    internal static void RejectUnorderedKeyColumns(TableDescriptor table, AlterIndexTicket ticket)
    {
        bool inverted = ticket.Operation == AlterIndexOperation.AddInvertedIndex;

        foreach (ColumnIndexInfo indexColumn in ticket.Columns)
        {
            TableColumnSchema? column = table.Schema.Columns!.Find(c => string.Equals(c.Name, indexColumn.Name, StringComparison.OrdinalIgnoreCase));
            if (column is null)
                continue;

            if (inverted && column.Type != ColumnType.Jsonb)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    $"A GIN index needs a jsonb column; column '{column.Name}' has type {column.Type}");

            if (!inverted && column.Type == ColumnType.Jsonb)
                throw KeyEncoder.JsonbKeyColumn(column.Name);

            if (!inverted && column.Type == ColumnType.Array)
                throw KeyEncoder.ArrayKeyColumn(column.Name);
        }
    }

    internal static void ValidateIncludeColumns(TableDescriptor table, AlterIndexTicket ticket, CamusDBOptions options)
    {
        ValidateIndexColumnCount(ticket.IndexName, ticket.Columns.Length, ticket.IncludeColumns.Length, options);

        if (ticket.IncludeColumns.Length == 0)
            return;

        HashSet<string> keyColumns = new(StringComparer.Ordinal);
        foreach (ColumnIndexInfo keyColumn in ticket.Columns)
            keyColumns.Add(keyColumn.Name);

        HashSet<string> seenIncludes = new(StringComparer.Ordinal);

        foreach (string includeName in ticket.IncludeColumns)
        {
            if (!seenIncludes.Add(includeName))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Duplicate INCLUDE column '{includeName}' on index '{ticket.IndexName}'");

            if (keyColumns.Contains(includeName))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{includeName}' is already indexed as a key column of index '{ticket.IndexName}'");

            TableColumnSchema? tableColumn = table.Schema.Columns!.Find(c => string.Equals(c.Name, includeName, StringComparison.OrdinalIgnoreCase));

            if (tableColumn is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"INCLUDE column '{includeName}' does not exist on table '{table.Name}'");

            if (!SchemaElementStateRules.IsReadable(tableColumn) || !SchemaElementStateRules.IsWritable(tableColumn))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"INCLUDE column '{includeName}' is not public on table '{table.Name}'");
        }
    }

    /// <summary>
    /// Adds the index of <paramref name="ticket"/> to <paramref name="table"/>, which the transaction of the
    /// statement created under its private schema, and builds it over the transaction's own rows. The
    /// caller records the delta in the transaction's change set afterwards, so a ROLLBACK removes the index
    /// with the rows.
    /// </summary>
    internal async Task<int> AddIndex(
        CatalogsManager catalogs,
        KvTransaction tx,
        QueryExecutor queryExecutor,
        DatabaseDescriptor database,
        TableDescriptor table,
        AlterIndexTicket ticket
    )
    {
        if (TransactionSchemaScope.OverlayFor(database) is not { } overlay || !overlay.CreatedTable(table.Id))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"Index '{ticket.IndexName}' of table '{table.Name}' cannot be built in the statement's transaction, which did not create the table");

        Validate(table, ticket, database.Options);
        ResolvedIndexKey key = ResolveKey(table, ticket);

        AddIndexFluxState state = new(
            catalogs: catalogs,
            tx: tx,
            database: database,
            table: table,
            ticket: ticket,
            queryExecutor: queryExecutor
        )
        {
            Key = key
        };

        FluxMachine<AddIndexFluxSteps, AddIndexFluxState> machine = new(state);

        return await AlterIndexInternal(machine, state).ConfigureAwait(false);
    }

    private async Task<FluxAction> AddWriteOnlySystemObject(AddIndexFluxState state)
    {
        AlterIndexTicket ticket = state.Ticket;
        TableDescriptor table = state.Table;
        DatabaseDescriptor database = state.Database;
        IndexType indexType = ticket.Operation switch
        {
            AlterIndexOperation.AddUniqueIndex or AlterIndexOperation.AddPrimaryKey => IndexType.Unique,
            AlterIndexOperation.AddInvertedIndex => IndexType.Inverted,
            _ => IndexType.Multi,
        };

        string indexId = ObjectIdGenerator.Generate().ToString();
        ResolvedIndexKey key = state.Key ?? ResolveKey(table, ticket);
        string[] columnIds = key.Expressions is null ? GetColumnIds(table, ticket.Columns) : key.ColumnIds;
        OrderType[]? columnDirections = IndexColumnOrder.Extract(ticket.Columns);
        string[]? includeColumnIds = ticket.IncludeColumns.Length > 0
            ? GetColumnIdsByName(table, ticket.IncludeColumns)
            : null;

        TableIndexSchema schemaEntry = new(
            indexId,
            ticket.IndexName,
            columnIds,
            indexType,
            SchemaElementState.WriteOnly,
            startOffset: null,
            columnDirections: columnDirections,
            includeColumnIds: includeColumnIds,
            keyExpressions: key.KeyExpressions
        );

        // Kahuna must see a key space registered before the first write to it. The build below writes the
        // entries of the transaction's rows, so the space is registered here, while it is still empty. Left
        // to the next table open, the registration would change the routing of a space whose entries and
        // write intents were placed by hash routing. The rule is the one TableOpener applies.
        if (database.Options.KeyRangeShardingEnabled && table.Schema.Columns is { Count: > 0 } columns)
        {
            Dictionary<string, ColumnType> columnTypeById = columns.ToDictionary(c => c.Id, c => c.Type);
            if (TableOpener.IsIndexRangeable(schemaEntry, columnTypeById))
                await database.Kahuna.Kahuna.RegisterKeyRangeAsync(table.Store.IndexKeySpace(indexId)).ConfigureAwait(false);
        }

        try
        {
            await database.SystemSchemaSemaphore.WaitAsync().ConfigureAwait(false);

            table.Schema.Indexes ??= [];
            table.Schema.Indexes.Add(schemaEntry);
        }
        finally
        {
            database.SystemSchemaSemaphore.Release();
        }

        table.MutateIndexes(indexes => indexes.Add(
            ticket.IndexName,
            new TableIndexSchema(ticket.IndexName, key.Expressions is null ? ticket.Columns.Select(x => x.Name).ToArray() : key.ColumnNames, indexType, SchemaElementState.WriteOnly, id: indexId, columnDirections: columnDirections, includeColumns: ticket.IncludeColumns.Length > 0 ? ticket.IncludeColumns : null, keyExpressions: key.KeyExpressions, expressions: key.Expressions)
        ));
        table.Store.RegisterIndexName(indexId, ticket.IndexName);
        table.Store.RegisterIndexDirections(indexId, columnDirections);

        state.IndexId = indexId;

        return FluxAction.Continue;
    }

    /// <summary>
    /// Builds the index over the rows of the transaction: the rows are read through it, and the entries are
    /// written in it (<see cref="IndexBackfiller.BuildInTransactionAsync"/>). No fence runs, because no other
    /// transaction writes the table.
    /// </summary>
    private async Task<FluxAction> BackfillIndex(AddIndexFluxState state)
    {
        AlterIndexTicket ticket = state.Ticket;
        TableDescriptor table = state.Table;

        string indexId = state.IndexId
            ?? table.Schema.Indexes?.FirstOrDefault(ix => string.Equals(ix.Name, ticket.IndexName, StringComparison.OrdinalIgnoreCase))?.Id
            ?? throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Index '{ticket.IndexName}' was not found in schema");

        // At an expression position the key name is the hidden one the write paths read.
        ResolvedIndexKey key = state.Key ?? ResolveKey(table, ticket);
        string[] keyColumns = new string[ticket.Columns.Length];
        for (int i = 0; i < ticket.Columns.Length; i++)
            keyColumns[i] = key.Expressions?[i] is { } expression ? expression.KeyName : ticket.Columns[i].Name;

        IndexBackfiller.Target target = new(
            indexId,
            ticket.IndexName,
            Unique: ticket.Operation is AlterIndexOperation.AddPrimaryKey or AlterIndexOperation.AddUniqueIndex,
            keyColumns,
            ticket.IncludeColumns.Length > 0 ? ticket.IncludeColumns : null,
            Inverted: ticket.Operation == AlterIndexOperation.AddInvertedIndex,
            Expressions: key.Expressions);

        QueryTicket rows = new(
            txnState: state.Tx,
            databaseName: ticket.DatabaseName,
            tableName: table.Name,
            index: null,
            projection: null,
            filters: null,
            where: null,
            orderBy: null,
            limit: null,
            offset: null,
            parameters: null
        );

        state.ModifiedRows = await IndexBackfiller.BuildInTransactionAsync(
            state.Tx, table, target,
            state.QueryExecutor.Query(state.Database, table, rows),
            state.Database.Options,
            CancellationToken.None).ConfigureAwait(false);

        Log.LogIndexRowsAdded(logger, state.ModifiedRows, ticket.IndexName);

        return FluxAction.Continue;
    }

    private async Task<FluxAction> PublishIndex(AddIndexFluxState state)
    {
        AlterIndexTicket ticket = state.Ticket;
        TableDescriptor table = state.Table;
        DatabaseDescriptor database = state.Database;
        string indexId = state.IndexId
            ?? table.Schema.Indexes?.FirstOrDefault(ix => string.Equals(ix.Name, ticket.IndexName, StringComparison.OrdinalIgnoreCase))?.Id
            ?? throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Index '{ticket.IndexName}' was not found in schema");
        try
        {
            await database.SystemSchemaSemaphore.WaitAsync().ConfigureAwait(false);

            if (table.Schema.Indexes is not null)
            {
                for (int i = 0; i < table.Schema.Indexes.Count; i++)
                {
                    if (table.Schema.Indexes[i].Id != indexId)
                        continue;

                    TableIndexSchema old = table.Schema.Indexes[i];
                    table.Schema.Indexes[i] = new TableIndexSchema(
                        old.Id!,
                        old.Name,
                        old.ColumnIds,
                        old.Type,
                        SchemaElementState.Public,
                        startOffset: "",
                        columnDirections: old.ColumnDirections,
                        includeColumnIds: old.IncludeColumnIds,
                        comment: old.Comment,
                        ownerConstraintId: old.OwnerConstraintId,
                        keyExpressions: old.KeyExpressions
                    );
                    break;
                }
            }

        }
        finally
        {
            database.SystemSchemaSemaphore.Release();
        }

        table.MutateIndexes(indexes =>
        {
            TableIndexSchema current = indexes[ticket.IndexName];
            indexes[ticket.IndexName] = new TableIndexSchema(current.Name, current.Columns ?? [], current.Type, SchemaElementState.Public, id: current.Id, columnDirections: current.ColumnDirections, includeColumns: current.IncludeColumns.Length > 0 ? current.IncludeColumns : null, comment: current.Comment, ownerConstraintId: current.OwnerConstraintId, keyExpressions: current.KeyExpressions, expressions: current.Expressions);
        });

        return FluxAction.Continue;
    }

    private static string[] GetColumnIds(TableDescriptor table, ReadOnlySpan<ColumnIndexInfo> columns)
    {
        int i = 0;
        string[] columnsIds = new string[columns.Length];

        foreach (ColumnIndexInfo columnIndex in columns)
        {
            bool hasColumn = false;

            foreach (TableColumnSchema column in table.Schema.Columns!)
            {
                if (string.Equals(column.Name, columnIndex.Name, StringComparison.OrdinalIgnoreCase))
                {
                    hasColumn = true;
                    columnsIds[i++] = column.Id;
                    break;
                }
            }

            if (!hasColumn)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Couldn't get column id for column '{columnIndex.Name}'");
        }

        return columnsIds;
    }

    /// <summary>
    /// Resolves a bare column-name list (used for INCLUDE columns) to immutable column ids, in the
    /// same order. Throws if a name is unknown — callers must have validated existence first.
    /// </summary>
    private static string[] GetColumnIdsByName(TableDescriptor table, string[] columnNames)
    {
        string[] columnIds = new string[columnNames.Length];

        for (int i = 0; i < columnNames.Length; i++)
        {
            TableColumnSchema? column = table.Schema.Columns!.Find(c => string.Equals(c.Name, columnNames[i], StringComparison.OrdinalIgnoreCase));

            if (column is null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, $"Couldn't get column id for column '{columnNames[i]}'");

            columnIds[i] = column.Id;
        }

        return columnIds;
    }

    private async Task<int> AlterIndexInternal(FluxMachine<AddIndexFluxSteps, AddIndexFluxState> machine, AddIndexFluxState state)
    {
        TableDescriptor table = state.Table;
        AlterIndexTicket ticket = state.Ticket;

        ValueStopwatch timer = ValueStopwatch.StartNew();

        machine.When(AddIndexFluxSteps.AddWriteOnlySystemObject, AddWriteOnlySystemObject);
        machine.When(AddIndexFluxSteps.BackfillIndex, BackfillIndex);
        machine.When(AddIndexFluxSteps.PublishIndex, PublishIndex);

        while (!machine.IsAborted)
            await machine.RunStep(machine.NextStep());

        TimeSpan timeTaken = timer.GetElapsedTime();

        Log.LogIndexAdded(logger, ticket.IndexName, table.Name, timeTaken);

        return state.ModifiedRows;
    }
}
