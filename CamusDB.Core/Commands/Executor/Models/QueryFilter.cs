
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// One condition of a typed row request (REST <c>/query</c>, <c>/update</c> and <c>/delete</c>, and the gRPC
/// row calls): a column, an operator and the value to compare with. The conditions of a request combine
/// with AND.
/// </summary>
public sealed class QueryFilter
{
    public string ColumnName { get; }

    public string Op { get; }

    public ColumnValue Value { get; }

    /// <summary>
    /// Creates the condition. A <paramref name="value"/> that is a null reference is a request with no value,
    /// for example a misspelled field, and it is refused. A comparison with NULL matches no row, so to accept
    /// it as NULL would give the client an empty result and no error. A client that wants to compare with NULL
    /// sends <see cref="ColumnValue.Null"/>.
    /// </summary>
    public QueryFilter(string columnName, string op, ColumnValue? value)
    {
        ColumnName = columnName;
        Op = op;
        Value = value ?? throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"The filter on column '{columnName}' has no value");
    }
}
