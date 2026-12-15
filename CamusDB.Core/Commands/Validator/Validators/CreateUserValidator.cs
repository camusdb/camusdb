/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;

namespace CamusDB.Core.CommandsValidator.Validators;

/// <summary>
/// Shape/bounds checks for <c>CREATE USER</c> — a valid identifier no longer than
/// <see cref="CamusDBConstants.MaxAccountNameLength"/>, a supported auth plugin, and a password within
/// the byte cap. The name <c>public</c> is refused: <c>GRANT EXECUTE ... TO PUBLIC</c>
/// means every user, so an account of that name could never get such a grant of its own. Existence (already-exists) is decided at execution time against the
/// auth catalog, not here.
/// </summary>
internal sealed class CreateUserValidator : ValidatorBase
{
    public CreateUserValidator(CamusDBOptions options) : base(options) { }

    public void Validate(CreateUserTicket ticket)
    {
        ValidateIdentifier(ticket.UserName, "User");

        // Checked apart from the identifier limit, which can be raised or turned off: a login refuses a
        // longer name without reading the catalog, so an account with one could never sign in.
        if (ticket.UserName.Length > CamusDBConstants.MaxAccountNameLength)
            throw new CamusDBException(
                CamusDBErrorCodes.SchemaLimitExceeded,
                $"User name is too long ({ticket.UserName.Length} > {CamusDBConstants.MaxAccountNameLength})");

        if (ExecutableRoutine.IsPublicName(ticket.UserName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"'{ticket.UserName}' is not a valid user name: PUBLIC stands for every user in GRANT and REVOKE");

        if (ticket.Password is not null)
            AuthClauseValidator.Validate(ticket.Plugin, ticket.Password);
    }
}

/// <summary>
/// Shared validation for the <c>IDENTIFIED [WITH plugin] BY secret</c> clause: only
/// <c>sha256_password</c> is accepted, and the password may not exceed
/// <see cref="CamusDBConstants.MaxPasswordBytes"/> UTF-8 bytes (caps per-hash work).
/// </summary>
internal static class AuthClauseValidator
{
    public const string Sha256Password = "sha256_password";

    public static void Validate(string? plugin, string password)
    {
        if (plugin is not null && plugin != Sha256Password)
            throw new CamusDBException(
                CamusDBErrorCodes.UnsupportedAuthPlugin,
                $"Unsupported authentication plugin '{plugin}'; only '{Sha256Password}' is supported");

        if (Encoding.UTF8.GetByteCount(password) > CamusDBConstants.MaxPasswordBytes)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Password exceeds the maximum of {CamusDBConstants.MaxPasswordBytes} bytes");
    }
}
