
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models.Tickets;

public readonly struct AlterTableTicket
{
    public string DatabaseName { get; }

    public string TableName { get; }

    public AlterTableOperation Operation { get; }

    public ColumnInfo Column { get; }

    public string? NewName { get; }

    /// <summary>
    /// For a column drop: true to change the schema only and leave the stored rows as they are. The completion and
    /// the rollback of a schema edition set it. A stored row decodes with the layout it was written under and
    /// matches its cells to the current columns by column id, so no reader sees the dropped value, and the value
    /// leaves the disk when the row is next written. A column with no id is still rewritten
    /// (<see cref="Controllers.DDL.TableColumnDropper"/>).
    /// </summary>
    internal bool KeepsStoredRows { get; init; }

    public AlterTableTicket(
        string databaseName,
        string tableName,
        AlterTableOperation operation,
        ColumnInfo column,
        string? newName = null
    )
    {
        DatabaseName = databaseName;
        TableName = tableName;
        Operation = operation;
        Column = column;
        NewName = newName;
    }
}

