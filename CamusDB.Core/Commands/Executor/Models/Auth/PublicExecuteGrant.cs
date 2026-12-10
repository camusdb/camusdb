/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// One row of <c>SHOW GRANTS FOR PUBLIC</c>: a routine that every user may execute. It is made from the schema
/// record of the routine, where the state is, and not from a <see cref="GrantRecord"/>.
/// </summary>
/// <param name="Scope">The routine.</param>
/// <param name="FunctionsOnly">
/// True for an extension with the default: every user may call its functions, and its procedures need a grant.
/// </param>
public sealed record PublicExecuteGrant(GrantScope Scope, bool FunctionsOnly);
