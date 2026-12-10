/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.DDL;

/// <summary>
/// Translates the <c>GRANT</c> / <c>REVOKE</c> AST into a <see cref="GrantTicket"/>: folds the
/// privilege-list chain into a <see cref="Privilege"/> bitmask and decodes the scope from the node's
/// marker (<c>global</c>/<c>database</c>/<c>table</c>, or the word <c>extension</c>/<c>function</c>/
/// <c>procedure</c>) and object identifier. The object id resolution
/// (name → immutable database/table id) is deferred to the executor, which can open the target
/// database's catalog; the creator only carries names.
/// </summary>
internal sealed class SQLExecutorGrantCreator : SQLExecutorBaseCreator
{
    /// <param name="contextDatabase">The database of an <c>EXTENSION</c>, a <c>FUNCTION</c> or a <c>PROCEDURE</c> that the statement names without one.</param>
    /// <param name="grantor">The user who runs the statement; see <see cref="GrantTicket.Grantor"/>.</param>
    internal GrantTicket CreateGrantTicket(NodeAst ast, string contextDatabase, Principal? grantor)
    {
        bool revoke = ast.nodeType == NodeType.Revoke;
        string userName = ast.rightAst!.yytext!;
        Privilege privileges = CollectPrivileges(ast.leftAst!);

        switch (ast.yytext)
        {
            case "global":
                return new GrantTicket(userName, privileges, GrantScopeKind.Global, "", "", revoke);

            case "database":
                return new GrantTicket(userName, privileges, GrantScopeKind.Database, ast.extendedOne!.yytext!, "", revoke);

            case "table":
                {
                    (string databaseName, string tableName) = SplitQualified(ast.extendedOne!.yytext!);
                    return new GrantTicket(userName, privileges, GrantScopeKind.Table, databaseName, tableName, revoke);
                }

            case "extension":
                return Routine(GrantScopeKind.Extension);

            case "function":
                return Routine(GrantScopeKind.Function);

            case "procedure":
                return Routine(GrantScopeKind.Procedure);

            default:
                throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, "Unknown grant scope marker: " + ast.yytext);
        }

        GrantTicket Routine(GrantScopeKind kind)
        {
            (string databaseName, string routineName) = SplitRoutine(ast.extendedOne!.yytext!, contextDatabase, ast.yytext!);

            return new GrantTicket(userName, privileges, kind, databaseName, "", revoke) { RoutineName = routineName, Grantor = grantor };
        }
    }

    /// <summary>
    /// Splits the name of a routine, which is <c>name</c> in the context database or <c>database.name</c>. A
    /// table needs its database in a <c>GRANT</c>; a routine does not, because <c>CREATE FUNCTION</c> and
    /// <c>CREATE EXTENSION</c> name it without one.
    /// </summary>
    private static (string DatabaseName, string RoutineName) SplitRoutine(string name, string contextDatabase, string kind)
    {
        int dot = name.IndexOf('.');

        if (dot < 0)
        {
            if (string.IsNullOrEmpty(contextDatabase))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"GRANT and REVOKE EXECUTE on {kind} '{name}' need a database: name it as '<database>.{name}', or run the statement in the database");

            return (contextDatabase, name);
        }

        if (dot == 0 || dot == name.Length - 1 || name.IndexOf('.', dot + 1) >= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Invalid {kind} name '{name}' in GRANT or REVOKE; the forms are '<{kind}>' and '<database>.<{kind}>'");

        return (name[..dot], name[(dot + 1)..]);
    }

    /// <summary>Walks the left-recursive privilege list and unions each leaf into one bitmask.</summary>
    private static Privilege CollectPrivileges(NodeAst node)
    {
        if (node.nodeType == NodeType.GrantPrivilegeList)
            return CollectPrivileges(node.leftAst!) | CollectPrivileges(node.rightAst!);

        if (node.nodeType == NodeType.GrantPrivilege)
            return MapPrivilege(node.yytext!);

        throw new CamusDBException(CamusDBErrorCodes.InvalidAstStmt, "Unexpected privilege node: " + node.nodeType);
    }

    private static Privilege MapPrivilege(string rawToken)
    {
        // Keyword-based privileges carry a fixed lowercase marker; ALL/ALL PRIVILEGES arrives as an
        // identifier in its original case, so normalize before matching.
        string token = rawToken.ToLowerInvariant();
        return token switch
        {
        "select" => Privilege.Select,
        "insert" => Privilege.Insert,
        "update" => Privilege.Update,
        "delete" => Privilege.Delete,
        "create table" => Privilege.CreateTable,
        "drop" => Privilege.Drop,
        "alter" => Privilege.Alter,
        "index" => Privilege.Index,
        "create" => Privilege.Create,
        "all" => Privilege.All,
        // Not keywords: MONITOR and EXECUTE reach here through the identifier leaf of the privilege rule.
        "monitor" => Privilege.Monitor,
        "execute" => Privilege.Execute,
        _ => throw new CamusDBException(CamusDBErrorCodes.InvalidPrivilege, "Unknown privilege: " + rawToken),
    };
    }

    /// <summary>Splits a required <c>db.table</c> reference; rejects a bare or over-qualified name.</summary>
    private static (string DatabaseName, string TableName) SplitQualified(string name)
    {
        int dot = name.IndexOf('.');

        if (dot <= 0 || dot == name.Length - 1 || name.IndexOf('.', dot + 1) >= 0)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"GRANT/REVOKE on a table requires a database-qualified name ('<database>.<table>'), got '{name}'");

        return (name[..dot], name[(dot + 1)..]);
    }
}
