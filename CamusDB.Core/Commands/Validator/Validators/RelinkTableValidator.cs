
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsValidator.Validators;

internal sealed class RelinkTableValidator : ValidatorBase
{
    public RelinkTableValidator(CamusDBOptions options) : base(options) { }

    public void Validate(RelinkTableTicket ticket)
    {
        ValidateIdentifier(ticket.DatabaseName, "Database");
        ValidateIdentifier(ticket.NewTableName, "Table");

        // An orphan id is a table id (short base-62 or legacy 24-hex), or the id of a record of retired
        // contents: a storage id followed by the suffix. Neither holds another key separator.
        string orphanId = ticket.OrphanTableId ?? "";
        if (orphanId.EndsWith(OrphanTableRecord.RetiredContentsSuffix, StringComparison.Ordinal))
            orphanId = orphanId[..^OrphanTableRecord.RetiredContentsSuffix.Length];

        ValidateIdentifier(orphanId, "Orphan table id");
    }
}
