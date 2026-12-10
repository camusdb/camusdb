/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// The SQL text of a <see cref="Privilege"/> mask. <c>SHOW GRANTS</c> and the <c>REVOKE</c> warning
/// (<see cref="RevokeShortfall"/>) use it, so both name a privilege the same way.
/// </summary>
internal static class PrivilegeText
{
    /// <summary>
    /// Renders a privilege bitmask as an uppercase, comma-separated list: <c>ALL PRIVILEGES</c> when
    /// every object privilege is held, followed by <c>MONITOR</c> when the server-level bit is held too
    /// (it is outside <see cref="Privilege.All"/>, so "ALL PRIVILEGES" alone would hide it).
    /// </summary>
    internal static string Format(Privilege privileges)
    {
        bool monitor = (privileges & Privilege.Monitor) != 0;

        if ((privileges & Privilege.All) == Privilege.All)
            return monitor ? "ALL PRIVILEGES, MONITOR" : "ALL PRIVILEGES";

        List<string> names = [];
        if (privileges.HasFlag(Privilege.Select)) names.Add("SELECT");
        if (privileges.HasFlag(Privilege.Insert)) names.Add("INSERT");
        if (privileges.HasFlag(Privilege.Update)) names.Add("UPDATE");
        if (privileges.HasFlag(Privilege.Delete)) names.Add("DELETE");
        if (privileges.HasFlag(Privilege.CreateTable)) names.Add("CREATE TABLE");
        if (privileges.HasFlag(Privilege.Drop)) names.Add("DROP");
        if (privileges.HasFlag(Privilege.Alter)) names.Add("ALTER");
        if (privileges.HasFlag(Privilege.Index)) names.Add("INDEX");
        if (privileges.HasFlag(Privilege.Create)) names.Add("CREATE");
        if (monitor) names.Add("MONITOR");
        if (privileges.HasFlag(Privilege.Execute)) names.Add("EXECUTE");
        return string.Join(", ", names);
    }
}
