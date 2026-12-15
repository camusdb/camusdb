
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Meta;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Serializer;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;

namespace CamusDB.Core.Catalogs.Apply;

/// <summary>
/// Applies the committed deltas that add, drop, rename or alter a column.
///
/// <para><b>Every column change appends a schema-history entry.</b> Rows already on disk were
/// encoded under the previous layout, and the history entry for that version is the only thing
/// that can decode them afterwards. Dropping a column without recording the layout that preceded
/// it makes every older row undecodable — the data is intact and unreadable, which is worse than
/// an error.</para>
///
/// <para>Indexes and view bodies address a column by its immutable id, so a rename updates only the
/// name and they keep pointing at the same column. A CHECK constraint names its columns in SQL text,
/// so a rename rewrites every constraint that reads the column, and a drop removes them
/// (<see cref="CheckConstraintColumnRules"/>). The row-level TTL setting also stores a name and is
/// carried across a rename.</para>
/// </summary>
internal static class ColumnDeltaApplier
{
    internal static TableSchema ApplyAlterColumn(Schema schema, SchemaAlterColumnPayload payload, SchemaOp op)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{payload.TableName}' does not exist");

        // Checked before anything changes: the version bump below must not happen for a refused drop.
        if (op == SchemaOp.DropColumn)
            ForeignKeyDependencyRules.RequireColumnNotInForeignKey(schema, tableSchema, payload.Column.Name);

        List<TableColumnSchema> columns = op switch
        {
            SchemaOp.AddColumn => WithColumnAdded(tableSchema.Columns!, payload.Column),
            SchemaOp.DropColumn => WithColumnDropped(tableSchema.Columns!, payload.Column.Name),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown alter table operation '{op}'"),
        };

        // The DDL service refuses to drop a column that a CHECK reads. An entry that reached the log
        // without that check drops the constraint with the column, so no constraint names a missing
        // column. Published before the new version, so a statement that sees the new layout also sees
        // the constraints that match it.
        if (op == SchemaOp.DropColumn &&
            CheckConstraintColumnRules.WithoutChecksReading(tableSchema.CheckConstraints, payload.Column.Name) is { } keptChecks)
            tableSchema.CheckConstraints = keptChecks;

        // The new version and its columns appear together: a statement that runs without the schema
        // lock must never read the new version with the old columns.
        tableSchema.PublishLayout(tableSchema.Version + 1, columns);

        TableSchemaHistory schemaHistory = new()
        {
            Version = tableSchema.Version,
            Columns = tableSchema.Columns,
        };

        tableSchema.AppendSchemaHistory(schemaHistory);

        return tableSchema;
    }

    /// <summary>
    /// Publishes a new column list in which the column has the new name and the same immutable
    /// <c>Id</c>. Bumps <c>TableSchema.Version</c> and records a history entry so pins re-validate and
    /// the row decoder picks up the new name on next access.
    ///
    /// <para>Rows are decoded by position and keyed by the names of their layout, so every past layout
    /// takes the new name too. Each one gets a new column list (<see cref="TableSchemaHistory.TakeName"/>):
    /// statements iterate these lists without the schema lock, and the list of the layout before the
    /// rename is the list that <see cref="TableSchema.Columns"/> returned until now.</para>
    ///
    /// <para>The past layouts take the new name before the new version is published. A decode plan is
    /// cached for as long as the version it was built under is current (<see cref="Storage.Kv.RowEncoder"/>),
    /// so a plan built for the new version from a past layout with the old name would keep that name
    /// until the version changes again.</para>
    ///
    /// <para>A statement that runs across the rename keeps the names it bound. It decodes each row with the
    /// version it bound, and that layout keeps the names it was published with
    /// (<see cref="TableSchemaHistory.PublishedColumns"/>).</para>
    ///
    /// <para>Column names are case-insensitive. A new name that differs from the current one only in
    /// letter case names the same column, and the rename changes only its spelling.</para>
    /// </summary>
    internal static TableSchema ApplyRenameColumn(Schema schema, SchemaRenamePayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{payload.TableName}' does not exist");

        if (string.IsNullOrEmpty(payload.ElementName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Column name is required for RenameColumn");

        if (tableSchema.Columns is null)
            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Table '{payload.TableName}' has no columns");

        int idx = tableSchema.Columns.FindIndex(c => string.Equals(c.Name, payload.ElementName, StringComparison.OrdinalIgnoreCase));
        if (idx < 0)
            throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, $"Column '{payload.ElementName}' does not exist in table '{payload.TableName}'");

        TableColumnSchema current = tableSchema.Columns[idx];

        // A new name that differs only in letter case names the same column: the rename changes the
        // spelling. Any other column under the new name is a duplicate.
        TableColumnSchema? holder = tableSchema.Columns.Find(c => string.Equals(c.Name, payload.NewName, StringComparison.OrdinalIgnoreCase));
        if (holder is not null)
        {
            if (!ReferenceEquals(holder, current))
                throw new CamusDBException(CamusDBErrorCodes.DuplicateColumn, $"Column '{payload.NewName}' already exists in table '{payload.TableName}'");

            if (string.Equals(current.Name, payload.NewName, StringComparison.Ordinal))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    $"New column name '{payload.NewName}' is the same as the current name");
        }

        if (current.State != SchemaElementState.Public && current.State != SchemaElementState.Absent)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                $"Cannot rename column '{payload.ElementName}': it has an in-flight schema change (state: {current.State}). Wait for it to reach Public before renaming.");

        // Built before anything changes: a condition that cannot be rendered refuses the rename with
        // the table untouched.
        List<CheckConstraintSchema>? renamedChecks = CheckConstraintColumnRules.RenamesFor(tableSchema, current, payload.NewName);

        List<TableColumnSchema> columns = [.. tableSchema.Columns];
        columns[idx] = current.WithName(payload.NewName);

        // Published before the new version, so a statement that sees the new name also sees the
        // constraints that read it.
        if (renamedChecks is not null)
            tableSchema.CheckConstraints = renamedChecks;

        tableSchema.KeepCurrentLayout();
        TakeNameInPastLayouts(tableSchema, current.Id, payload.NewName);

        tableSchema.PublishLayout(tableSchema.Version + 1, columns, renamed: true);
        tableSchema.AppendSchemaHistory(new() { Version = tableSchema.Version, Columns = columns });

        // A lazy load can add a past layout with the old name while this rename runs. The append is a
        // compare-and-swap on the history list, so either this pass sees that layout or the load sees
        // the new columns and relabels the layout itself (TableSchema.GetSchemaHistoryAsync).
        TakeNameInPastLayouts(tableSchema, current.Id, payload.NewName);

        // Storage parameters that name a column store the NAME, not the immutable column id, so a
        // rename would otherwise leave ttl_expiration_expression pointing at a column that no longer
        // exists — and a dangling TTL configuration fails only in the background sweep, silently.
        // Carrying it across keeps the rename a pure label change from the user's point of view.
        if (tableSchema.Settings is not null &&
            tableSchema.Settings.TryGetValue(TableSettings.TtlExpirationExpressionKey, out string? ttlColumn) &&
            string.Equals(ttlColumn, payload.ElementName, StringComparison.OrdinalIgnoreCase))
        {
            Dictionary<string, string> settings = new(tableSchema.Settings, StringComparer.Ordinal)
            {
                [TableSettings.TtlExpirationExpressionKey] = payload.NewName
            };
            tableSchema.Settings = settings;
        }

        return tableSchema;
    }

    /// <summary>Gives the column the new name in each layout of the history list that is published now.</summary>
    private static void TakeNameInPastLayouts(TableSchema tableSchema, string columnId, string name)
    {
        List<TableSchemaHistory>? layouts = tableSchema.SchemaHistory;

        if (layouts is null)
            return;

        foreach (TableSchemaHistory layout in layouts)
            layout.TakeName(columnId, name);
    }

    /// <summary>
    /// Returns a copy of <paramref name="current"/> with <paramref name="newColumn"/> appended. The new column of a
    /// type change (<see cref="ColumnUsingExpression.ReplacesColumnId"/>) goes directly after the column that it
    /// replaces instead: the new edition reads the table with the column at the position of the old one, so an
    /// INSERT with no column list and <c>SELECT *</c> keep their column order, and after the completion drops
    /// the old column the table has its first order again. Each layout version keeps its own column list, and
    /// the decoder matches the columns of a stored row by id, so a column in the middle of the list is safe.
    /// </summary>
    private static List<TableColumnSchema> WithColumnAdded(List<TableColumnSchema> current, SchemaColumnPayload newColumn)
    {
        bool hasColumn = false;

        List<TableColumnSchema> tableColumns = new(current.Count + 1);

        foreach (TableColumnSchema column in current)
        {
            if (string.Equals(newColumn.Name, column.Name, StringComparison.OrdinalIgnoreCase))
                hasColumn = true;
            else
                tableColumns.Add(column);
        }

        if (hasColumn)
            throw new CamusDBException(CamusDBErrorCodes.DuplicateColumn, $"Duplicate column '{newColumn.Name}'");

        int position = tableColumns.Count;
        if (newColumn.UsingExpression?.ReplacesColumnId is { } replacedId)
        {
            int replaced = tableColumns.FindIndex(c => string.Equals(c.Id, replacedId, StringComparison.Ordinal));
            if (replaced >= 0)
                position = replaced + 1;
        }

        tableColumns.Insert(
            position,
            new TableColumnSchema(
                id: string.IsNullOrWhiteSpace(newColumn.Id) ? ObjectIdGenerator.Generate().ToString() : newColumn.Id,
                name: newColumn.Name,
                type: newColumn.Type,
                notNull: newColumn.NotNull,
                defaultValue: newColumn.DefaultValue,
                state: newColumn.State,
                maxLength: newColumn.MaxLength,
                integerBits: newColumn.IntegerBits,
                usingExpression: newColumn.UsingExpression,
                arrayElementType: newColumn.ArrayElementType,
                defaultFunction: newColumn.DefaultFunction,
                notNullConstraintName: newColumn.NotNullConstraintName,
                comment: newColumn.Comment,
                storage: newColumn.Storage,
                defaultSequenceId: newColumn.DefaultSequenceId,
                identityAlways: newColumn.IdentityAlways
            )
        );

        return tableColumns;
    }

    /// <summary>Returns a copy of <paramref name="current"/> without the column <paramref name="columnName"/>.</summary>
    private static List<TableColumnSchema> WithColumnDropped(List<TableColumnSchema> current, string columnName)
    {
        bool hasColumn = false;

        List<TableColumnSchema> tableColumns = new(current.Count);

        foreach (TableColumnSchema column in current)
        {
            if (columnName == column.Name)
                hasColumn = true;
            else
                tableColumns.Add(column);
        }

        if (!hasColumn)
            throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, $"Unknown column '{columnName}'");

        return tableColumns;
    }
    /// <summary>
    /// Applies a <see cref="SchemaOp.SetColumnUsing"/> delta: replaces the column with a copy that carries the
    /// new <see cref="TableColumnSchema.UsingExpression"/>, or none. Idempotent. Does not move
    /// <see cref="TableSchema.Version"/>: the expression changes no stored format, only what a later write
    /// computes. The decode plans of the table do not depend on it here: the expression of a column that a
    /// decoder can inject (a column newer than a stored row) comes with its add delta, which moves the version.
    /// </summary>
    internal static TableSchema ApplySetColumnUsing(Schema schema, SchemaColumnUsingPayload payload)
    {
        if (!schema.Tables.TryGetValue(payload.TableName, out TableSchema? tableSchema))
            throw new CamusDBException(CamusDBErrorCodes.TableDoesntExist, $"Table '{payload.TableName}' does not exist");

        if (tableSchema.Columns is null)
            throw new CamusDBException(CamusDBErrorCodes.SystemSpaceCorrupt, $"Table '{payload.TableName}' has no columns");

        int index = tableSchema.Columns.FindIndex(c => string.Equals(c.Id, payload.ColumnId, StringComparison.Ordinal));
        if (index < 0)
            throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, $"Column id '{payload.ColumnId}' does not exist on table '{payload.TableName}'");

        List<TableColumnSchema> columns = new(tableSchema.Columns);
        columns[index] = columns[index].WithUsingExpression(payload.Expression);
        tableSchema.Columns = columns;
        return tableSchema;
    }
}
