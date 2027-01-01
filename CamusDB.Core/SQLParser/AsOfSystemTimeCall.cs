/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// The function call that <c>AS OF SYSTEM TIME</c> accepts as its value: <c>follower_read_timestamp()</c>.
///
/// <para>The name is checked while the statement is parsed, and the call becomes a
/// <see cref="NodeType.FollowerReadTimestamp"/> node. The clause therefore never reaches the code that
/// resolves function names, and a function of the database with the same name is not run here. The word
/// stays an ordinary identifier everywhere else.</para>
/// </summary>
internal static class AsOfSystemTimeCall
{
    public const string FollowerReadTimestamp = "follower_read_timestamp";

    /// <summary>
    /// Builds the node for a call of <paramref name="name"/>, with the argument list written in the
    /// parentheses or null. Refuses any other function, and any argument.
    /// </summary>
    public static NodeAst Build(string? name, NodeAst? arguments)
    {
        if (!string.Equals(name, FollowerReadTimestamp, StringComparison.OrdinalIgnoreCase))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidAsOfSystemTime,
                $"AS OF SYSTEM TIME does not accept the function {name}(). The only function it accepts is " +
                $"{FollowerReadTimestamp}().");

        if (arguments is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidAsOfSystemTime,
                $"{FollowerReadTimestamp}() does not accept arguments. To choose the age of the read, write it as an " +
                "offset such as AS OF SYSTEM TIME '-10s'.");

        return new NodeAst(NodeType.FollowerReadTimestamp, null, null, null, null, null, null, null, null);
    }
}
