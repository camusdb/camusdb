/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text;

namespace CamusDB.Core.Diagnostics;

/// <summary>
/// Replaces each literal value of a SQL text with <c>?</c>, removes its comments, and keeps all other
/// text as the user wrote it. The diagnostic views give a holder of <c>MONITOR</c> who is not a
/// superuser this form of the statements of other users (see <see cref="ActivityViewer"/>): the reader
/// sees the tables, the columns and the operators of a statement, and no value that it carried.
///
/// <para><b>A lexical scan, not a parse.</b> The views hold texts that the parser cannot read: a text cut
/// at the length limit of the view, or a statement that failed to parse. The scan reads each of them,
/// and its result is still the SQL of the user, so a tool that reads the text as SQL can still read
/// it.</para>
///
/// <para><b>Every literal form of the lexer is masked.</b> A string in single or double quotes (a doubled
/// quote is a quote in the text), the escape form <c>E'…'</c> or <c>E"…"</c> (a backslash escapes the next
/// character), a byte string <c>X'…'</c>, a dollar-quoted text <c>$tag$…$tag$</c>, and a number in each of
/// its forms. The scan masks too much rather than too little: a literal or a comment with no end masks
/// to the end of the text, and a digit after a letter that the lexer does not take as part of a name is
/// masked. Names in backticks, placeholders (<c>@name</c>) and the words <c>TRUE</c>, <c>FALSE</c> and
/// <c>NULL</c> are kept.</para>
///
/// <para>A comment is removed because an application can put a value in it, as a request id or a user
/// name. A block comment becomes one space, so the words on its two sides stay apart.</para>
/// </summary>
public static class SqlLiteralMasker
{
    /// <summary>The text that replaces one literal.</summary>
    public const char Mask = '?';

    /// <summary>Returns <paramref name="sql"/> with each literal replaced by <c>?</c> and no comment.</summary>
    public static string Apply(string sql)
    {
        if (string.IsNullOrEmpty(sql))
            return sql;

        StringBuilder result = new(sql.Length);
        int length = sql.Length;
        int i = 0;

        while (i < length)
        {
            char c = sql[i];

            if (c == '-' && i + 1 < length && sql[i + 1] == '-')
            {
                // A line comment ends before the line break, and the break stays.
                int lineEnd = sql.IndexOfAny(['\r', '\n'], i + 2);
                i = lineEnd < 0 ? length : lineEnd;
                continue;
            }

            if (c == '/' && i + 1 < length && sql[i + 1] == '*')
            {
                int close = sql.IndexOf("*/", i + 2, StringComparison.Ordinal);
                i = close < 0 ? length : close + 2;
                result.Append(' ');
                continue;
            }

            if (c == '`')
            {
                int close = sql.IndexOf('`', i + 1);
                int end = close < 0 ? length : close + 1;
                result.Append(sql, i, end - i);
                i = end;
                continue;
            }

            if (c is '\'' or '"')
            {
                i = SkipQuoted(sql, i, backslashEscapes: false);
                result.Append(Mask);
                continue;
            }

            int quoteLength = c == '$' ? DollarQuoteLength(sql, i) : 0;
            if (quoteLength > 0)
            {
                int close = sql.IndexOf(sql.Substring(i, quoteLength), i + quoteLength, StringComparison.Ordinal);
                i = close < 0 ? length : close + quoteLength;
                result.Append(Mask);
                continue;
            }

            if (c == '@')
            {
                // A placeholder: its name can start with a digit (@1), and that digit is not a value.
                int end = i + 1;
                while (end < length && IsNamePart(sql[end]))
                    end++;

                result.Append(sql, i, end - i);
                i = end;
                continue;
            }

            if (IsNameStart(c))
            {
                if ((c is 'E' or 'e') && i + 1 < length && (sql[i + 1] is '\'' or '"'))
                {
                    i = SkipQuoted(sql, i + 1, backslashEscapes: true);
                    result.Append(Mask);
                    continue;
                }

                if ((c is 'X' or 'x') && i + 1 < length && sql[i + 1] == '\'')
                {
                    i = SkipQuoted(sql, i + 1, backslashEscapes: false);
                    result.Append(Mask);
                    continue;
                }

                int end = i + 1;
                while (end < length && IsNamePart(sql[end]))
                    end++;

                result.Append(sql, i, end - i);
                i = end;
                continue;
            }

            if (char.IsAsciiDigit(c))
            {
                i = SkipNumber(sql, i);
                result.Append(Mask);
                continue;
            }

            result.Append(c);
            i++;
        }

        return result.ToString();
    }

    /// <summary>
    /// Returns the index after the quoted text that starts with the quote at <paramref name="start"/>, or
    /// the length of the text when the quote has no end.
    /// </summary>
    private static int SkipQuoted(string sql, int start, bool backslashEscapes)
    {
        char quote = sql[start];
        int i = start + 1;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (backslashEscapes && c == '\\')
            {
                i += 2;
                continue;
            }

            if (c == quote)
            {
                if (i + 1 < sql.Length && sql[i + 1] == quote)
                {
                    i += 2;
                    continue;
                }

                return i + 1;
            }

            i++;
        }

        return sql.Length;
    }

    /// <summary>
    /// The length of the dollar quote (<c>$$</c> or <c>$tag$</c>) at <paramref name="start"/>, or zero
    /// when the dollar sign does not start one.
    /// </summary>
    private static int DollarQuoteLength(string sql, int start)
    {
        int i = start + 1;

        if (i < sql.Length && IsNameStart(sql[i]))
        {
            i++;
            while (i < sql.Length && IsNamePart(sql[i]))
                i++;
        }

        return i < sql.Length && sql[i] == '$' ? i + 1 - start : 0;
    }

    /// <summary>
    /// Returns the index after the number at <paramref name="start"/>. It takes the digits, the letters,
    /// the underscores and the points that follow the first digit, and a sign right after an exponent
    /// letter, so each form (<c>1_000</c>, <c>1.5e-3</c>, <c>0xFF</c>, and a malformed one) is one mask.
    /// </summary>
    private static int SkipNumber(string sql, int start)
    {
        int i = start + 1;

        while (i < sql.Length)
        {
            char c = sql[i];

            if (IsNamePart(c) || c == '.')
            {
                i++;
                continue;
            }

            if ((c is '+' or '-') && (sql[i - 1] is 'e' or 'E') && i + 1 < sql.Length && char.IsAsciiDigit(sql[i + 1]))
            {
                i++;
                continue;
            }

            break;
        }

        return i;
    }

    private static bool IsNameStart(char c) => char.IsAsciiLetter(c) || c == '_';

    private static bool IsNamePart(char c) => char.IsAsciiLetterOrDigit(c) || c == '_';
}
