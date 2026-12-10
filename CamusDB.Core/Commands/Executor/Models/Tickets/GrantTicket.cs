/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.CommandsExecutor.Models.Tickets;

/// <summary>
/// Ticket for <c>GRANT priv_list ON object TO user</c> and, with <see cref="Revoke"/> set,
/// <c>REVOKE priv_list ON object FROM user</c>. The object is a table scope, or a routine:
/// <c>EXTENSION</c>, <c>FUNCTION</c> or <c>PROCEDURE</c> with its name.
///
/// <para>The scope is carried as <b>names</b> here (<see cref="DatabaseName"/>, <see cref="TableName"/>,
/// <see cref="RoutineName"/>); the executor resolves them to the immutable database/table ids at dispatch time — because the auth
/// DDL runs before any database is opened, id resolution for a table scope means opening the target
/// database's catalog. Global scope carries no names.</para>
/// </summary>
public readonly struct GrantTicket
{
    public string UserName { get; }

    public Privilege Privileges { get; }

    public GrantScopeKind ScopeKind { get; }

    /// <summary>The database of the object; empty for global.</summary>
    public string DatabaseName { get; }

    /// <summary>Table name for <see cref="GrantScopeKind.Table"/>; empty otherwise.</summary>
    public string TableName { get; }

    /// <summary>The name of the extension, the function or the procedure, for a routine scope; empty otherwise.</summary>
    public string RoutineName { get; init; } = "";

    /// <summary>
    /// The user who runs the statement, who must own a routine or be a superuser to grant it. Null when
    /// authentication is off and for a caller inside the process; neither is checked.
    /// </summary>
    public Principal? Grantor { get; init; }

    /// <summary>
    /// The explicit transaction of the statement, or null. Only a change for <c>PUBLIC</c> is a part of it: that
    /// is a schema change, and every other grant is a record that commits at once.
    /// </summary>
    internal KvTransaction? Transaction { get; init; }

    /// <summary>
    /// True when the statement grants <see cref="Privilege.Execute"/> to every user. Only a routine scope has
    /// this meaning: for any other privilege the name is an account name, as it always was.
    /// </summary>
    public bool ToPublic => GrantScope.IsRoutine(ScopeKind) && ExecutableRoutine.IsPublicName(UserName);

    /// <summary>True for <c>REVOKE</c> (subtract privileges); false for <c>GRANT</c> (add).</summary>
    public bool Revoke { get; }

    public GrantTicket(
        string userName,
        Privilege privileges,
        GrantScopeKind scopeKind,
        string databaseName,
        string tableName,
        bool revoke)
    {
        UserName = userName;
        Privileges = privileges;
        ScopeKind = scopeKind;
        DatabaseName = databaseName;
        TableName = tableName;
        Revoke = revoke;
    }
}
