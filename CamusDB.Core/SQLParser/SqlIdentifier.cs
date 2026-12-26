/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;

namespace CamusDB.Core.SQLParser;

/// <summary>
/// Writes a name as SQL text that parses back to the same name.
///
/// <para>The parser removes the backquotes of a name, so the tree does not record that the user wrote
/// them. Text that is stored and parsed again (a CHECK condition, a view body) or replayed
/// (<c>SHOW CREATE</c>) must put them back on every word that the lexer reads as a keyword. A missing pair
/// makes most text invalid. On <c>true</c>, <c>false</c> or <c>null</c> it changes the meaning with no
/// error: the text reads the literal in place of the column.</para>
///
/// <para><b>One rule for every position.</b> A few keywords are also accepted bare in some positions
/// (<c>key</c> inside an expression, a clock word after a dot). They get backquotes too, so the text of a
/// name does not depend on where it goes.</para>
/// </summary>
internal static class SqlIdentifier
{
    /// <summary>
    /// The number of words that <see cref="bareWords"/> can hold. The names come from users, so the cache
    /// needs a bound; a word past it is read by the lexer each time.
    /// </summary>
    private const int MaxCachedWords = 4096;

    /// <summary>A longer word is not cached. Every keyword is shorter.</summary>
    private const int MaxCachedWordLength = 64;

    /// <summary>
    /// The answer of the lexer for each word, because the planner renders index expressions for each
    /// statement. The lexer reads keywords in any letter case, so the case of a word does not matter.
    /// </summary>
    private static readonly ConcurrentDictionary<string, bool> bareWords = new(StringComparer.OrdinalIgnoreCase);

    private static int cachedWords;

    /// <summary>
    /// The text of <paramref name="name"/>, with backquotes on each part that needs them:
    /// <c>price</c>, <c>`order`</c>, <c>t.`order`</c>. A name that SQL cannot hold, such as a hidden name of
    /// the edition lifecycle, also gets backquotes, so the parser refuses the text and does not read it as
    /// something else.
    /// </summary>
    public static string Quote(string name)
    {
        if (!name.Contains('.'))
            return IsBareWord(name) ? name : Backquoted(name);

        return string.Join('.', name.Split('.').Select(static part => IsBareWord(part) ? part : Backquoted(part)));
    }

    /// <summary>The text of <paramref name="name"/> with backquotes on every part: <c>`t`.`email`</c>.</summary>
    public static string QuoteAlways(string name) => string.Join('.', name.Split('.').Select(Backquoted));

    /// <summary>
    /// True when the lexer reads <paramref name="word"/> as one plain identifier, so it needs no
    /// backquotes in any position.
    /// </summary>
    public static bool IsBareWord(string word)
    {
        if (!HasIdentifierShape(word))
            return false;

        if (word.Length > MaxCachedWordLength)
            return LexesAsIdentifier(word);

        if (bareWords.TryGetValue(word, out bool bare))
            return bare;

        bare = LexesAsIdentifier(word);

        if (Volatile.Read(ref cachedWords) < MaxCachedWords && bareWords.TryAdd(word, bare))
            Interlocked.Increment(ref cachedWords);

        return bare;
    }

    private static string Backquoted(string part) => "`" + part + "`";

    /// <summary>A word with this shape is always one token, so its first token answers for all of it.</summary>
    private static bool HasIdentifierShape(string word)
    {
        if (word.Length == 0 || char.IsAsciiDigit(word[0]))
            return false;

        foreach (char c in word)
        {
            if (!char.IsAsciiLetterOrDigit(c) && c != '_')
                return false;
        }

        return true;
    }

    private static bool LexesAsIdentifier(string word)
    {
        sqlScanner scanner = new();
        scanner.SetSource(word, 0);
        return scanner.yylex() == (int)Token.TIDENTIFIER;
    }
}
