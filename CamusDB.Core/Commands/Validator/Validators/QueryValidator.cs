
/**
 * This file is part of CamusDB  
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsValidator.Validators;

internal sealed class QueryValidator : ValidatorBase
{
    public QueryValidator(CamusDBOptions options) : base(options) { }

    public void Validate(QueryTicket ticket)
    {
        if (string.IsNullOrWhiteSpace(ticket.DatabaseName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Database name is required"
            );

        if (string.IsNullOrWhiteSpace(ticket.TableName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Table name is required"
            );

        ValidateOrderBy(ticket.OrderBy);
    }

    /// <summary>
    /// Refuses an ORDER BY key with no column name or with a direction that is not an
    /// <see cref="OrderType"/>. Both come from a client: a JSON body can omit the name, and it carries
    /// the direction as a number. The sort reads every direction other than ascending as descending, so
    /// an unknown number would order the rows with no error. The check that the column exists needs the
    /// table, so it runs after the table is open.
    /// </summary>
    private static void ValidateOrderBy(List<QueryOrderBy>? orderBy)
    {
        if (orderBy is null)
            return;

        foreach (QueryOrderBy key in orderBy)
        {
            if (!key.IsExpression && string.IsNullOrWhiteSpace(key.ColumnName))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "Every ORDER BY key requires a column name"
                );

            if (key.Type is not (OrderType.Ascending or OrderType.Descending))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"The direction of ORDER BY key '{key.ColumnName}' is not valid: use {(int)OrderType.Ascending} (ascending) or {(int)OrderType.Descending} (descending)"
                );
        }
    }
}
