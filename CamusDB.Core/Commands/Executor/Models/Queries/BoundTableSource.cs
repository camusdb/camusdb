
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;

namespace CamusDB.Core.CommandsExecutor.Models.Queries;

/// <summary>
/// A table source from a logical query after catalog lookup and descriptor open.
/// </summary>
/// <param name="Source">Logical table reference from the parsed query.</param>
/// <param name="Table">Opened table descriptor for execution.</param>
/// <param name="Alias">
/// Effective source alias used for qualified column keys. When the query omits an explicit alias,
/// this is the table name.
/// </param>
public sealed record BoundTableSource(TableSource Source, TableDescriptor Table, string Alias)
{
    /// <summary>
    /// The layout of the table when the statement bound it. The names of the statement text were resolved against
    /// it, so the plan reads the types and decodes the rows with it, and not with the layout that
    /// <c>Table.Schema</c> has later. Taken when the source is made, before any name is resolved.
    /// </summary>
    internal TableLayout Layout { get; } = Table.Schema.Layout;
}
