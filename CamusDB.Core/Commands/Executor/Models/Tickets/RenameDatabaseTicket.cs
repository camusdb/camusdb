
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models.Tickets;

public readonly struct RenameDatabaseTicket
{
    public string OldName { get; }

    public string NewName { get; }

    /// <summary>Whether the rename keeps the old name as an alias of the database (<c>WITH (ALIAS = true)</c>).</summary>
    public bool KeepAlias { get; }

    /// <summary>
    /// How long the alias lives, from the rename, or null for an alias that lives until a statement removes it.
    /// The rename turns it into a cluster time; the leader of the registry partition removes the alias after it.
    /// </summary>
    public TimeSpan? AliasDeadline { get; }

    public RenameDatabaseTicket(string oldName, string newName, bool keepAlias = false, TimeSpan? aliasDeadline = null)
    {
        OldName = oldName;
        NewName = newName;
        KeepAlias = keepAlias;
        AliasDeadline = aliasDeadline;
    }
}
