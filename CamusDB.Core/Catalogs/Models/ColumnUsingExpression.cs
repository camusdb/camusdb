/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization;

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// Which side of a schema edition migration computes a <see cref="ColumnUsingExpression"/>.
/// </summary>
public enum ColumnUsingDirection
{
    /// <summary>
    /// The expression of a column that only the new edition sees (<c>ADD COLUMN … USING</c>, and the new column
    /// of <c>ALTER COLUMN … TYPE</c>). Writes of the previous edition compute it, and the fill computes it for the
    /// rows that existed before the column.
    /// </summary>
    Up = 0,

    /// <summary>
    /// The expression of a column that only the previous edition sees (<c>DROP COLUMN … DOWN USING</c>, and the old
    /// column of <c>ALTER COLUMN … TYPE</c>). Writes of the new edition compute it.
    /// </summary>
    Down = 1
}

/// <summary>
/// The <c>USING</c> or <c>DOWN USING</c> expression of a column during a schema edition migration, in its stored
/// form (<see cref="TableColumnSchema.UsingExpression"/>).
///
/// <para><b>Stored as SQL text with column ids.</b> <see cref="Sql"/> names each column by a
/// <see cref="StoredColumnRef"/> token, as an index expression does (<see cref="IndexKeyExpression"/>). Each
/// edition names the columns of a table in its own way, so a writer binds the tokens to the names of its own
/// edition when it computes the value.</para>
///
/// <para><b>Each column it reads is readable to the writers that compute it.</b> The writers of one edition
/// compute the columns that they can write but cannot read. A value that an expression reads is therefore always a
/// value that the writer gave or that the row stored, and never one that the same write computes.</para>
/// </summary>
public sealed class ColumnUsingExpression
{
    /// <summary>Canonical SQL text with <see cref="StoredColumnRef"/> tokens for column references.</summary>
    public string Sql { get; }

    /// <summary>The result type of the expression, known when the statement ran. NULL when the expression is a bare NULL.</summary>
    public ColumnType Type { get; }

    /// <summary>The ids of the columns that the expression reads, without duplicates. DROP COLUMN refuses each of them.</summary>
    public string[] ColumnIds { get; }

    /// <summary>Which side of the migration computes the expression; the error of a failed computation names it.</summary>
    public ColumnUsingDirection Direction { get; }

    /// <summary>The name of the edition whose writes compute the expression, for the error of a failed computation.</summary>
    public string EditionName { get; }

    /// <summary>
    /// The name of the column in the statement that declared the expression. The writers that compute it see the
    /// column under a hidden name, so the error of a failed computation names it by this one.
    /// </summary>
    public string ColumnName { get; }

    /// <summary>
    /// The id of the column that this one replaces when the edition completes, or null. Set on the <c>Up</c>
    /// expression of the new column of <c>ALTER COLUMN … TYPE</c> and <c>SET NOT NULL … USING</c>. The add of the
    /// column puts it directly after the replaced column, so the new edition has the column at the position of the
    /// old one, and the completion gives it the name of the NOT NULL constraint of the replaced column.
    /// </summary>
    public string? ReplacesColumnId { get; }

    [JsonConstructor]
    public ColumnUsingExpression(
        string sql, ColumnType type, string[] columnIds, ColumnUsingDirection direction, string editionName, string columnName,
        string? replacesColumnId = null)
    {
        Sql = sql;
        Type = type;
        ColumnIds = columnIds ?? [];
        Direction = direction;
        EditionName = editionName ?? "";
        ColumnName = columnName ?? "";
        ReplacesColumnId = replacesColumnId;
    }

    /// <summary>A copy of this expression that replaces the column with id <paramref name="columnId"/>.</summary>
    internal ColumnUsingExpression Replacing(string columnId) =>
        new(Sql, Type, ColumnIds, Direction, EditionName, ColumnName, columnId);

    /// <summary>The word of the statement that declared the expression: <c>USING</c> or <c>DOWN USING</c>.</summary>
    [JsonIgnore]
    public string Clause => Direction == ColumnUsingDirection.Up ? "USING" : "DOWN USING";
}
