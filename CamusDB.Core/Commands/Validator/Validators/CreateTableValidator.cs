
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.CommandsValidator.Validators;

internal sealed class CreateTableValidator : ValidatorBase
{
    public CreateTableValidator(CamusDBOptions options) : base(options) { }

    public void Validate(CreateTableTicket ticket)
    {
        if (string.IsNullOrWhiteSpace(ticket.DatabaseName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Database name is required");

        ValidateIdentifier(ticket.TableName, "Table");
        ValidateNotReservedRelationName(ticket.TableName, "Table");

        ValidateCommentLength(ticket.Comment, $"Table '{ticket.TableName}'");

        if (ticket.Columns.Length == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Table requires at least one column");

        int maxCols = Options.MaxColumnsPerTable;
        if (maxCols > 0 && ticket.Columns.Length > maxCols)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"Table '{ticket.TableName}' declares {ticket.Columns.Length} columns, which exceeds the maximum of {maxCols}");

        // Case-insensitive so two columns differing only in case (Foo / foo) collide, while the
        // schema still stores each column's name in the exact case the user declared it.
        HashSet<string> existingColumns = new(StringComparer.OrdinalIgnoreCase);

        for (int i = 0; i < ticket.Columns.Length; i++)
        {
            ColumnInfo columnInfo = ticket.Columns[i];

            ValidateIdentifier(columnInfo.Name, "Column");
            ValidateNotReservedColumnName(columnInfo.Name, "Column");

            if (IsReservedName(columnInfo.Name))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Reserved column name: " + columnInfo.Name);

            if (!existingColumns.Add(columnInfo.Name))
                throw new CamusDBException(CamusDBErrorCodes.DuplicateColumn, "Duplicate column name: " + columnInfo.Name);

            if (columnInfo.Type == ColumnType.Null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Column type cannot be null");

            ValidateCommentLength(columnInfo.Comment, $"Column '{columnInfo.Name}'");
            ValidateColumnMaxLength(columnInfo, $"Column '{columnInfo.Name}'");
            ValidateColumnIntegerBits(columnInfo, $"Column '{columnInfo.Name}'");
            ValidateColumnArrayElementType(columnInfo, $"Column '{columnInfo.Name}'");
            ValidateColumnDefault(columnInfo, $"Column '{columnInfo.Name}'");
        }

        bool havePrimaryKey = false;

        for (int i = 0; i < ticket.Constraints.Length; i++)
        {
            ConstraintInfo constraint = ticket.Constraints[i];

            // Checked for every constraint, so the loop must not break early on the primary key.
            ValidateCommentLength(constraint.Comment, $"Index '{constraint.Name}'");

            if (constraint.Type == ConstraintType.PrimaryKey)
                havePrimaryKey = true;

            bool inverted = constraint.Type == ConstraintType.IndexInverted;
            if (inverted && (constraint.Columns.Length != 1 || constraint.IncludeColumns.Length > 0))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                    $"GIN index '{constraint.Name}' must have exactly one jsonb column and no INCLUDE columns");

            foreach (ColumnIndexInfo keyColumn in constraint.Columns)
            {
                ColumnInfo? declared = Array.Find(ticket.Columns, c => string.Equals(c.Name, keyColumn.Name, StringComparison.OrdinalIgnoreCase));
                if (declared is null)
                    continue;

                if (inverted && declared.Type != ColumnType.Jsonb)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput,
                        $"A GIN index needs a jsonb column; column '{declared.Name}' has type {declared.Type}");

                if (!inverted && declared.Type == ColumnType.Jsonb)
                    throw KeyEncoder.JsonbKeyColumn(keyColumn.Name);

                if (!inverted && declared.Type == ColumnType.Array)
                    throw KeyEncoder.ArrayKeyColumn(keyColumn.Name);
            }

            ValidateNoRepeatedKeyColumn(constraint.Columns, constraint.Name, constraint.Type == ConstraintType.PrimaryKey);
        }

        if (!havePrimaryKey)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "A primary key column is mandatory in the table"
            );

        foreach (ForeignKeyInfo foreignKey in ticket.ForeignKeys)
            ValidateForeignKey(foreignKey);
    }
}
