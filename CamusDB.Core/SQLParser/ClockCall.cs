/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// The clock functions that the SQL standard writes as words without parentheses: <c>CURRENT_DATE</c>,
/// <c>CURRENT_TIMESTAMP</c>, <c>LOCALTIMESTAMP</c>, <c>CURRENT_TIME</c> and <c>LOCALTIME</c>.
///
/// <para><b>One node for both spellings.</b> <c>CURRENT_DATE</c> and <c>CURRENT_DATE()</c> build the same
/// <see cref="NodeType.ExprFuncCall"/>. The checks that find a clock call in a tree (the statement clock,
/// the result cache, index expressions, CHECK conditions, column defaults) therefore need no second
/// form, and a stored view body prints the call with parentheses.</para>
///
/// <para><b>Why the words are reserved.</b> The parser does not know the columns of a statement. With
/// plain identifiers the meaning of <c>CURRENT_DATE</c> would depend on the tables in scope. PostgreSQL
/// and MySQL reserve the words too. A column with one of these names is read as
/// <c>`current_date`</c> or <c>t.current_date</c>.</para>
/// </summary>
internal static class ClockCall
{
    /// <summary>
    /// Builds the call for <paramref name="word"/>, with the argument list written after it or null.
    /// Two forms are refused here, so the error names the cause in every position, a column
    /// <c>DEFAULT</c> included:
    /// <list type="bullet">
    /// <item><description><c>CURRENT_TIME</c> and <c>LOCALTIME</c> return a time of day, and CamusDB has
    /// no type for one.</description></item>
    /// <item><description>The precision of <c>CURRENT_TIMESTAMP(3)</c> and <c>LOCALTIMESTAMP(3)</c>. A
    /// column default stores only a function name, so a <c>DEFAULT CURRENT_TIMESTAMP(3)</c> could not
    /// keep it.</description></item>
    /// </list>
    /// </summary>
    public static NodeAst Build(string word, NodeAst? arguments)
    {
        string upper = word.ToUpperInvariant();

        if (upper is "CURRENT_TIME" or "LOCALTIME")
            throw new CamusDBException(
                CamusDBErrorCodes.FeatureNotSupported,
                $"{upper} returns a value of the TIME type, which is not supported. Use CURRENT_TIMESTAMP for the " +
                $"date and time. To read a column with this name, write `{word}`");

        if (arguments is not null && upper is ("CURRENT_TIMESTAMP" or "LOCALTIMESTAMP"))
            throw new CamusDBException(
                CamusDBErrorCodes.FeatureNotSupported,
                $"{upper} does not accept a precision. Write {upper} without an argument, or truncate the value with " +
                $"date_trunc('millisecond', {upper})");

        return new NodeAst(NodeType.ExprFuncCall, Name(word), arguments, null, null, null, null, null, null);
    }

    /// <summary>The name node for a clock word in a position that takes only a name, such as a select alias.</summary>
    public static NodeAst Name(string word) =>
        new(NodeType.Identifier, null, null, null, null, null, null, null, word);

    /// <summary>
    /// The text of a column reference for a stored expression. A name that starts with a clock word gets
    /// backquotes on that word, because the bare word parses back as a clock call: a CHECK on the column
    /// <c>`current_date`</c> would then compare the clock. Any other text is returned unchanged.
    /// </summary>
    public static string QuoteReference(string reference)
    {
        int dot = reference.IndexOf('.');
        ReadOnlySpan<char> first = dot < 0 ? reference : reference.AsSpan(0, dot);

        return IsClockWord(first) ? $"`{first}`{reference.AsSpan(first.Length)}" : reference;
    }

    private static bool IsClockWord(ReadOnlySpan<char> word) =>
        word.Equals("current_date", StringComparison.OrdinalIgnoreCase)
        || word.Equals("current_timestamp", StringComparison.OrdinalIgnoreCase)
        || word.Equals("localtimestamp", StringComparison.OrdinalIgnoreCase)
        || word.Equals("current_time", StringComparison.OrdinalIgnoreCase)
        || word.Equals("localtime", StringComparison.OrdinalIgnoreCase);
}
