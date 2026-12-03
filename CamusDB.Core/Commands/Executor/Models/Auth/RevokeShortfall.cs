/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;

namespace CamusDB.Core.CommandsExecutor.Models;

/// <summary>
/// The privileges that a <c>REVOKE</c> named but did not remove, and what still gives them to the
/// user. <see cref="Controllers.AuthCatalog.GrantAsync"/> returns it, and the statement reports
/// <see cref="ToWarning"/> on a successful result.
///
/// <para>A <c>REVOKE</c> subtracts from the grant at its own scope only. A table-scope <c>REVOKE</c>
/// under a database-scope grant therefore matches no grant record and changes nothing, and the user
/// keeps the privilege through the broader grant. The statement stays successful, so a script that
/// revokes twice still runs. The warning tells the operator that access was not removed.</para>
///
/// <para><c>ALL PRIVILEGES</c> names each object privilege that the grant at the scope holds. A
/// <c>REVOKE ALL</c> is short only when that grant holds none of them.</para>
/// </summary>
public sealed class RevokeShortfall
{
    /// <summary>The account name, as its user record stores it.</summary>
    public string UserName { get; }

    /// <summary>The scope that the <c>REVOKE</c> named, with the current object names.</summary>
    public GrantScope Scope { get; }

    /// <summary>The privileges that the <c>REVOKE</c> removed from the grant at <see cref="Scope"/>.</summary>
    public Privilege Removed { get; }

    /// <summary>
    /// The privileges that the <c>REVOKE</c> named and the grant at <see cref="Scope"/> did not hold.
    /// Never <see cref="Privilege.None"/>.
    /// </summary>
    public Privilege NotHeld { get; }

    /// <summary>
    /// The user's grants at a broader scope that covers <see cref="Scope"/> and that give some of
    /// <see cref="NotHeld"/>: the database grant first, then the global grant. A grant that names an
    /// earlier account of the same name is left out, because it gives this account nothing.
    /// </summary>
    public IReadOnlyList<GrantRecord> BroaderGrants { get; }

    /// <summary>True when the user is a superuser, who keeps every privilege whatever the grants.</summary>
    public bool IsSuperuser { get; }

    public RevokeShortfall(
        string userName,
        GrantScope scope,
        Privilege removed,
        Privilege notHeld,
        IReadOnlyList<GrantRecord> broaderGrants,
        bool isSuperuser)
    {
        UserName = userName;
        Scope = scope;
        Removed = removed;
        NotHeld = notHeld;
        BroaderGrants = broaderGrants;
        IsSuperuser = isSuperuser;
    }

    /// <summary>
    /// The privileges in <paramref name="revoked"/> that a grant holding <paramref name="held"/> does
    /// not hold, or <see cref="Privilege.None"/> when the <c>REVOKE</c> removes all that it named.
    /// <c>ALL PRIVILEGES</c> stands for the object privileges in <paramref name="held"/> when there
    /// are any, so <c>REVOKE ALL</c> on a partial grant is not reported.
    /// </summary>
    public static Privilege NotHeldBy(Privilege revoked, Privilege held)
    {
        Privilege named = revoked;
        if ((revoked & Privilege.All) == Privilege.All && (held & Privilege.All) != Privilege.None)
            named = (revoked & ~Privilege.All) | (held & Privilege.All);

        return named & ~held;
    }

    /// <summary>
    /// The text of the warning, for example <c>REVOKE removed nothing: reader_u has no SELECT grant on
    /// shop.orders. The grant on shop.* still gives SELECT.</c> Broader grants use the names that
    /// <c>SHOW GRANTS</c> shows for them.
    /// </summary>
    public string ToWarning()
    {
        StringBuilder text = new();
        string objectName = Scope.DisplayObject();

        if (Removed == Privilege.None)
            text.Append("REVOKE removed nothing: ");
        else
            text.Append("REVOKE removed ").Append(PrivilegeText.Format(Removed)).Append(" only: ");

        // A REVOKE ALL that found no object privilege at the scope found no grant there at all.
        if (Removed == Privilege.None && (NotHeld & Privilege.All) == Privilege.All)
            text.Append(UserName).Append(" has no grant on ").Append(objectName).Append('.');
        else
            text.Append(UserName).Append(" has no ").Append(PrivilegeText.Format(NotHeld))
                .Append(" grant on ").Append(objectName).Append('.');

        foreach (GrantRecord grant in BroaderGrants)
        {
            text.Append(" The grant on ").Append(grant.Scope.DisplayObject())
                .Append(" still gives ").Append(PrivilegeText.Format(grant.Privileges & NotHeld)).Append('.');
        }

        if (IsSuperuser)
            text.Append(' ').Append(UserName).Append(" is a superuser and keeps every privilege.");

        return text.ToString();
    }
}
