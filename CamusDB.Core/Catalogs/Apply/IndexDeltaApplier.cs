
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Applies the committed deltas that add, drop or rename a secondary index.
///
/// <para><b>An index is identified by its immutable id, never by its name.</b> The key-space of its
/// entries is derived from that id, so a rename touches the schema only — no entry is rewritten and
/// no scan changes shape. Resolving an index by name during apply would break the moment two nodes
/// disagreed about a rename still in flight.</para>
///
/// <para>Dropping an index removes it from the schema but does <b>not</b> free its key-space here.
/// The id stays in the grow-only keyspace catalog so a later database drop can still find and purge
/// entries belonging to an index that no longer appears in any schema.</para>
/// </summary>
internal static class IndexDeltaApplier
{
    /// <summary>
    /// Applies an AddIndex delta. Idempotent: if an entry with the same name already exists
    /// (e.g. the proposer already applied it locally before proposing), it is replaced.
    /// TableSchema.Version is intentionally NOT bumped — see TableSchema.Version doc.
    ///
    /// <para>Refused (<see cref="SchemaDeltaRefusedException"/>) when the index reads a column id the
    /// table does not have: a key column, an INCLUDE column or a column an expression reads. A
    /// definition built before a DROP COLUMN committed carries such an id. Applied, it would give a
    /// plain index a key column with no name and make every open of a table with such an expression
    /// index fail.</para>
    /// </summary>
    internal static TableSchema ApplyAddIndex(Schema schema, SchemaIndexPayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{payload.TableName}' does not exist");

        if (payload.Index is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"AddIndex payload for '{payload.IndexName}' carries no index definition");

        RequireReadColumnsExist(tableSchema, payload.Index, payload.TableName);

        tableSchema.AddIndex(payload.Index, ix => string.Equals(ix.Name, payload.IndexName, StringComparison.OrdinalIgnoreCase));
        return tableSchema;
    }

    private static void RequireReadColumnsExist(TableSchema tableSchema, TableIndexSchema index, string tableName)
    {
        HashSet<string> columnIds = new(StringComparer.Ordinal);
        foreach (TableColumnSchema column in tableSchema.Columns ?? [])
        {
            if (column.Id is not null)
                columnIds.Add(column.Id);
        }

        void Require(string columnId)
        {
            if (!columnIds.Contains(columnId))
                throw new SchemaDeltaRefusedException(
                    CamusDBErrorCodes.UnknownColumn,
                    $"Index '{index.Name}' reads column id '{columnId}', which table '{tableName}' does not have; a column it reads was dropped by another statement");
        }

        foreach (string columnId in index.ColumnIds ?? [])
        {
            if (columnId != IndexKeyExpression.ColumnIdMarker)
                Require(columnId);
        }

        foreach (string columnId in index.IncludeColumnIds ?? [])
            Require(columnId);

        foreach (IndexKeyExpression expression in index.KeyExpressions ?? [])
        {
            foreach (string columnId in expression.ColumnIds)
                Require(columnId);
        }
    }

    /// <summary>
    /// Applies a DropIndex delta. Idempotent: if the index is already absent the operation
    /// is a no-op. Returns the table even when the index was absent, because the schema
    /// version must still advance and the checkpoint must still be persisted.
    /// </summary>
    internal static TableSchema? ApplyDropIndex(Schema schema, SchemaIndexPayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            return null;

        tableSchema.RemoveIndexes(ix => string.Equals(ix.Name, payload.IndexName, StringComparison.OrdinalIgnoreCase));
        return tableSchema;
    }

    /// <summary>
    /// Replaces an index entry with a renamed copy, preserving the immutable <c>Id</c>,
    /// <c>ColumnIds</c>, <c>Type</c>, <c>State</c>, and <c>StartOffset</c>.
    /// Does NOT bump <c>TableSchema.Version</c> — indexes are not part of row encoding.
    /// Refuses an index with no <c>Id</c>: its key space is its name, and a rename would orphan its entries.
    /// </summary>
    internal static TableSchema ApplyRenameIndex(Schema schema, SchemaRenamePayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{payload.TableName}' does not exist");

        if (string.IsNullOrEmpty(payload.ElementName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Index name is required for RenameIndex");

        List<TableIndexSchema>? indexes = tableSchema.Indexes;

        if (indexes is null || indexes.Count == 0)
            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Table '{payload.TableName}' has no indexes");

        int idx = indexes.FindIndex(ix => string.Equals(ix.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase));
        if (idx < 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Index '{payload.ElementName}' does not exist on table '{payload.TableName}'");

        TableIndexSchema current = indexes[idx];

        // A new name that differs only in letter case names the same index: the rename changes the spelling.
        TableIndexSchema? holder = indexes.Find(ix => string.Equals(ix.Name, payload.NewName, StringComparison.OrdinalIgnoreCase));
        if (holder is not null)
        {
            if (!ReferenceEquals(holder, current))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Index '{payload.NewName}' already exists on table '{payload.TableName}'");

            if (string.Equals(current.Name, payload.NewName, StringComparison.Ordinal))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    $"New index name '{payload.NewName}' is the same as the current name");
        }

        // An index with no id keys its data by its name (TableIndexSchema.KvId), so a rename would move
        // it to an empty key space and every read through it would miss its entries.
        if (string.IsNullOrEmpty(current.Id))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                $"Cannot rename index '{payload.ElementName}': its entries are stored under its name. Drop it and create it again under the new name.");

        if (current.State != SchemaElementState.Public && current.State != SchemaElementState.Absent)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                $"Cannot rename index '{payload.ElementName}': it has an in-flight schema change (state: {current.State}). Wait for it to reach Public before renaming.");

        tableSchema.ReplaceIndexes(
            ix => string.Equals(ix.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase),
            old => new TableIndexSchema(
                id: old.Id,
                name: payload.NewName,
                columnIds: old.ColumnIds,
                type: old.Type,
                state: old.State,
                startOffset: old.StartOffset,
                columnDirections: old.ColumnDirections,
                includeColumnIds: old.IncludeColumnIds,
                comment: old.Comment,
                ownerConstraintId: old.OwnerConstraintId,
                keyExpressions: old.KeyExpressions
            ));

        // TableSchema.Version is intentionally NOT bumped: indexes are not part of row encoding.
        return tableSchema;
    }
}
