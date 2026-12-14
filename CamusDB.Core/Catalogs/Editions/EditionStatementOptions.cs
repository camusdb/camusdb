/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// Reads the option list of <c>BEGIN EDITION … WITH (…)</c> and <c>ALTER DATABASE … ALTER EDITION … SET (…)</c>.
///
/// <para><c>DEADLINE</c> is the only key. An unknown key, a key given twice, or a value that is not a
/// string literal is refused: an ignored key would let a misspelled deadline fall back to the default,
/// and the client would learn of it only when the previous edition closes. The deadline must be between
/// <see cref="CamusDBOptions.EditionMinDeadlineMs"/> and <see cref="CamusDBOptions.EditionMaxDeadlineMs"/>;
/// the caller passes the options snapshot of the statement.</para>
/// </summary>
internal static class EditionStatementOptions
{
    private const string DeadlineKey = "deadline";

    /// <summary>
    /// The value that <see cref="ReadDeadline"/> returns for <c>DEADLINE = 'none'</c>: the edition has no deadline.
    /// A real deadline is never zero, because the smallest deadline must be above zero.
    /// </summary>
    internal static readonly TimeSpan NoDeadline = TimeSpan.Zero;

    // A string, because the option list of the grammar takes a string, a number or a boolean as a value.
    private const string NoneText = "none";

    /// <summary>
    /// Reads the <c>DEADLINE</c> option of an edition statement: a duration in quotes inside the configured limits,
    /// or <c>'none'</c> (<see cref="NoDeadline"/>). Null when the list is null or has no such option. The list is
    /// the <see cref="NodeType.UpdateList"/> / <see cref="NodeType.UpdateItem"/> shape of the table settings.
    /// </summary>
    internal static TimeSpan? ReadDeadline(NodeAst? list, CamusDBOptions options)
    {
        if (list is null)
            return null;

        TimeSpan? deadline = null;

        // The list is left-deep: the last item hangs on the right of the root. Walk down the left side
        // with a loop, so the depth of the walk does not grow with the length of the list.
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
            if (!string.Equals(key, DeadlineKey, StringComparison.OrdinalIgnoreCase))
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Unknown edition option '{key}'; the only option is DEADLINE");

            if (deadline is not null)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "DEADLINE is given more than once");

            NodeAst? value = item.rightAst;
            if (value is not { nodeType: NodeType.String })
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "DEADLINE takes a duration in quotes, for example DEADLINE = '2 hours', or 'none'");

            string text = SqlStringLiteral.Decode(value.yytext ?? "");
            deadline = string.Equals(text.Trim(), NoneText, StringComparison.OrdinalIgnoreCase)
                ? NoDeadline
                : CheckLimits(EditionDuration.Parse(text, "DEADLINE"), options);
        }

        return deadline;
    }

    /// <summary>
    /// Refuses a deadline outside the configured limits, with a message that names the limit.
    /// </summary>
    internal static TimeSpan CheckLimits(TimeSpan deadline, CamusDBOptions options)
    {
        TimeSpan min = TimeSpan.FromMilliseconds(options.EditionMinDeadlineMs);
        TimeSpan max = TimeSpan.FromMilliseconds(options.EditionMaxDeadlineMs);

        if (deadline < min)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"DEADLINE {deadline} is shorter than the smallest deadline {min} (edition_min_deadline_ms)");

        if (deadline > max)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"DEADLINE {deadline} is longer than the largest deadline {max} (edition_max_deadline_ms)");

        return deadline;
    }
}
