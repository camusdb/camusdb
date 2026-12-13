/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models.Tickets;

/// <summary>
/// A change of one column that a schema edition block makes with a replacement column, allowed only inside the
/// block: <c>ALTER TABLE t ALTER COLUMN c TYPE type USING (up) DOWN USING (down)</c>, or
/// <c>ALTER TABLE t ALTER COLUMN c SET NOT NULL USING (up) [DOWN USING (down)]</c> (<see cref="SetNotNull"/>). The new
/// edition reads <c>c</c> as the replacement column, and the previous edition keeps the old column.
/// <see cref="UpSql"/> computes the new column from a row of the previous edition, and <see cref="DownSql"/> computes
/// the old column from a row of the new edition. Both are SQL text with column names; the block checks them against
/// the table.
/// </summary>
/// <param name="Type">The new type. Not used for <see cref="SetNotNull"/>, which keeps the type of the column.</param>
/// <param name="DownSql">Null for <see cref="SetNotNull"/> without <c>DOWN USING</c>: the old column then takes the
/// value of the new one.</param>
/// <param name="SetNotNull">True for <c>SET NOT NULL … USING</c>: the replacement column has the type of the old one,
/// and it is NOT NULL.</param>
internal sealed record AlterColumnTypeTicket(
    string DatabaseName,
    string TableName,
    string ColumnName,
    ColumnType Type,
    int? MaxLength,
    ColumnType? ArrayElementType,
    int? IntegerBits,
    string UpSql,
    string? DownSql,
    bool SetNotNull = false)
{
    /// <summary>The statement as the user wrote it, for messages.</summary>
    internal string Statement => SetNotNull ? "SET NOT NULL ... USING" : "ALTER COLUMN ... TYPE";
}
