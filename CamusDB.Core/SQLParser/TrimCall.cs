/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// The SQL-standard <c>TRIM([BOTH | LEADING | TRAILING] [characters] FROM value)</c> form, as a call to
/// <c>trim</c>, <c>ltrim</c> or <c>rtrim</c>: <c>TRIM(LEADING 'x' FROM s)</c> is <c>ltrim(s, 'x')</c>.
/// With no side the side is BOTH. With no characters the call has one argument, so it removes what the
/// one-argument function removes: white space from a string and <c>0x00</c> bytes from bytes.
///
/// <para><b>Why a plain call node.</b> As for <see cref="PositionCall"/>, every expression walker already
/// handles <see cref="NodeType.ExprFuncCall"/>, so the form needs no new node type. The renderers print
/// the node as <c>ltrim(s, 'x')</c>, which parses back to the same node.</para>
///
/// <para><b>Why BOTH, LEADING and TRAILING are not keywords.</b> A column can have one of these names.
/// The lexer reads the word as the side only right after <c>TRIM(</c> and only when a value or FROM
/// follows it, and returns the whole opening as one <c>TTRIM_SPEC</c> token. Anywhere else the word
/// stays an identifier, so <c>trim(leading)</c> trims a column named leading.</para>
/// </summary>
internal static class TrimCall
{
    public const string FunctionName = "trim";

    /// <summary>
    /// Builds the call node for <c>TRIM(side characters FROM source)</c>. <paramref name="side"/> is
    /// <c>both</c>, <c>leading</c> or <c>trailing</c>, or null when the statement names no side.
    /// <paramref name="characters"/> is null when the statement names no characters.
    /// </summary>
    public static NodeAst Build(string? side, NodeAst? characters, NodeAst source)
    {
        NodeAst target = new(NodeType.Identifier, null, null, null, null, null, null, null, FunctionFor(side));

        NodeAst arguments = characters is null
            ? source
            : new NodeAst(NodeType.ExprArgumentList, source, characters, null, null, null, null, null, null);

        return new NodeAst(NodeType.ExprFuncCall, target, arguments, null, null, null, null, null, null);
    }

    /// <summary>True when <paramref name="word"/> is BOTH, LEADING or TRAILING, in any case.</summary>
    public static bool IsSide(string? word) =>
        string.Equals(word, "both", StringComparison.OrdinalIgnoreCase)
        || string.Equals(word, "leading", StringComparison.OrdinalIgnoreCase)
        || string.Equals(word, "trailing", StringComparison.OrdinalIgnoreCase);

    /// <summary>The function that removes characters from <paramref name="side"/>: trim, ltrim or rtrim.</summary>
    public static string FunctionFor(string? side)
    {
        if (side is null || string.Equals(side, "both", StringComparison.OrdinalIgnoreCase))
            return "trim";

        if (string.Equals(side, "leading", StringComparison.OrdinalIgnoreCase))
            return "ltrim";

        if (string.Equals(side, "trailing", StringComparison.OrdinalIgnoreCase))
            return "rtrim";

        throw new CamusDBException(
            CamusDBErrorCodes.SqlSyntaxError,
            $"'{side}' is not a side of TRIM. Use BOTH, LEADING or TRAILING");
    }
}
