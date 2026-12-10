/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsValidator.Validators;

/// <summary>
/// Shape/bounds checks for <c>GRANT</c> / <c>REVOKE</c>: a valid user identifier, a non-empty privilege
/// set, the server-level <see cref="Privilege.Monitor"/> only on <c>*.*</c>, <see cref="Privilege.Execute"/>
/// alone and only on a routine, and valid database/table/routine identifiers for the scoped forms. Whether the user and object exist is decided at execution time
/// (the object is resolved to an immutable id there).
/// </summary>
internal sealed class GrantValidator : ValidatorBase
{
    public GrantValidator(CamusDBOptions options) : base(options) { }

    public void Validate(GrantTicket ticket)
    {
        ValidateIdentifier(ticket.UserName, "User");

        if (ticket.Privileges == Privilege.None)
            throw new CamusDBException(CamusDBErrorCodes.InvalidPrivilege, "No privileges specified");

        // MONITOR reads the node's own resource state, which no database or table owns, so a narrower
        // scope would be a grant that means nothing. REVOKE is refused the same way: accepting
        // "REVOKE MONITOR ON db.*" would report success for a grant that cannot exist.
        if ((ticket.Privileges & Privilege.Monitor) != 0 && ticket.ScopeKind != GrantScopeKind.Global)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidPrivilege,
                "MONITOR is a server-level privilege and can only be granted or revoked ON *.*");

        bool routine = GrantScope.IsRoutine(ticket.ScopeKind);

        // EXECUTE on a table, a database or the server would be a grant that nothing reads, and a user who
        // ran it would believe that every function of the database is open or closed.
        if (!routine && (ticket.Privileges & Privilege.Execute) != 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidPrivilege,
                "EXECUTE can only be granted or revoked ON EXTENSION, ON FUNCTION or ON PROCEDURE");

        if (routine && ticket.Privileges != Privilege.Execute)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidPrivilege,
                $"EXECUTE is the only privilege on an extension, a function or a procedure, got {PrivilegeText.Format(ticket.Privileges)}");

        if (routine || ticket.ScopeKind is GrantScopeKind.Database or GrantScopeKind.Table)
            ValidateIdentifier(ticket.DatabaseName, "Database");

        if (routine && string.IsNullOrWhiteSpace(ticket.RoutineName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"The name of the {ExecutableRoutine.KindTextOf(ticket.ScopeKind)} is required");

        if (ticket.ScopeKind == GrantScopeKind.Table)
            ValidateIdentifier(ticket.TableName, "Table");
    }
}
