
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Editions;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Reads the option list of <c>RENAME DATABASE … WITH (…)</c>: <c>ALIAS = true|false</c> keeps the old name as an
/// alias of the database (<see cref="Models.DatabaseAliasRecord"/>), and <c>DEADLINE = '…'</c> gives the alias a
/// time after which the leader of the registry partition removes it.
///
/// <para>An unknown key, a key given twice, a value of the wrong kind, and a deadline without
/// <c>ALIAS = true</c> are refused: an ignored option would leave a client with no alias, or with an alias that
/// never ends, and the client would learn of it only when its old name stops working, or never.</para>
/// </summary>
internal static class DatabaseRenameOptions
{
    private const string AliasKey = "alias";
    private const string DeadlineKey = "deadline";

    /// <summary>
    /// Reads <paramref name="list"/>, the <see cref="NodeType.UpdateList"/> / <see cref="NodeType.UpdateItem"/>
    /// shape of the table settings, or null for a rename with no options. Returns whether the rename keeps an
    /// alias, and the length of its deadline, or null for an alias with no deadline. The deadline is a positive,
    /// fixed duration with the units of an edition deadline (<see cref="EditionDuration"/>).
    /// </summary>
    internal static (bool KeepAlias, TimeSpan? Deadline) Read(NodeAst? list)
    {
        if (list is null)
            return (false, null);

        bool? keepAlias = null;
        TimeSpan? deadline = null;

        // The list is left-deep: walk down its left side with a loop, so the depth does not grow with its length.
        List<NodeAst> items = [];
        NodeAst? node = list;
        while (node is { nodeType: NodeType.UpdateList })
        {
            if (node.rightAst is not null)
                items.Add(node.rightAst);
            node = node.leftAst;
        }
        if (node is not null)
            items.Add(node);
        items.Reverse();

        foreach (NodeAst item in items)
        {
            string key = item.leftAst?.yytext ?? "";
            NodeAst? value = item.rightAst;

            if (string.Equals(key, AliasKey, StringComparison.OrdinalIgnoreCase))
            {
                if (keepAlias is not null)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ALIAS is given more than once");

                if (value is not { nodeType: NodeType.Bool })
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ALIAS takes true or false, for example ALIAS = true");

                keepAlias = string.Equals(value.yytext, "true", StringComparison.OrdinalIgnoreCase);
                continue;
            }

            if (string.Equals(key, DeadlineKey, StringComparison.OrdinalIgnoreCase))
            {
                if (deadline is not null)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "DEADLINE is given more than once");

                if (value is not { nodeType: NodeType.String })
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        "DEADLINE takes a duration in quotes, for example DEADLINE = '7 days'");

                deadline = EditionDuration.Parse(SqlStringLiteral.Decode(value.yytext ?? ""), "DEADLINE");
                continue;
            }

            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Unknown RENAME DATABASE option '{key}'; the options are ALIAS and DEADLINE");
        }

        if (deadline is not null && keepAlias != true)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "DEADLINE is the deadline of the alias of the old name, so it needs ALIAS = true");

        return (keepAlias == true, deadline);
    }
}
