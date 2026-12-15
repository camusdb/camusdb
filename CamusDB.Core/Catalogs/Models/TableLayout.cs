/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.Catalogs.Models;

/// <summary>
/// A column-layout version of a table and the column list of that version. Never changed after it is built.
///
/// <para><see cref="TableSchema"/> publishes a new one for each schema change of the columns. A statement keeps the
/// one it bound (<see cref="TableSchema.Layout"/>), so a name of its text means the same column for as long as it
/// runs. Rows are decoded with <see cref="Version"/>, which selects the same names
/// (<see cref="TableSchemaHistory.PublishedColumns"/>).</para>
/// </summary>
internal sealed class TableLayout(int version, List<TableColumnSchema>? columns, int namesVersion)
{
    /// <summary>The layout of a table that has no columns yet.</summary>
    internal static readonly TableLayout Empty = new(0, null, 0);

    /// <summary>The layout version (<see cref="TableSchema.Version"/>).</summary>
    internal int Version { get; } = version;

    /// <summary>The columns of this version, with the names they had when it was published.</summary>
    internal List<TableColumnSchema>? Columns { get; } = columns;

    /// <summary>
    /// The version of the last rename of a column up to this layout. An open table resolves the column ids of its
    /// indexes to names once, when it is loaded, so those names fit only the layouts with the same value here.
    /// </summary>
    internal int NamesVersion { get; } = namesVersion;
}
