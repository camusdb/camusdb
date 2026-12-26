/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// What <see cref="Controllers.AuthCatalog.TryBootstrapSuperuserAsync"/> did. The caller decides whether
/// the node may start: a node with authentication on and no superuser has nobody who can create a user,
/// grant a privilege or create a database, and no statement can repair that.
/// </summary>
public enum BootstrapSuperuserOutcome
{
    /// <summary>This call created the superuser.</summary>
    Created,

    /// <summary>
    /// The catalog already has a superuser, from an earlier start or from another node that started at
    /// the same time. Nothing was written.
    /// </summary>
    SuperuserExists,

    /// <summary>
    /// The catalog has no superuser, and an ordinary account holds the bootstrap name. Nothing was
    /// written: the account keeps its password and is not promoted.
    /// </summary>
    NameTaken,
}
