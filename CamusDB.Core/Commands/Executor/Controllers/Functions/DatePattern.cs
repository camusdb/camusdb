
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Concurrent;
using System.Globalization;
using System.Text;

namespace CamusDB.Core.CommandsExecutor.Controllers.Functions;

/// <summary>
/// The two pattern languages a <see cref="DatePattern"/> compiles from. Both compile to the same
/// token list, so formatting and parsing behave the same way for the same field.
/// </summary>
internal enum DatePatternDialect
{
    /// <summary>PostgreSQL template patterns (<c>YYYY-MM-DD HH24:MI:SS</c>), used by <c>to_char</c>, <c>to_timestamp</c> and <c>to_date</c>.</summary>
    PostgreSql,

    /// <summary>MySQL <c>%</c> specifiers (<c>%Y-%m-%d %H:%i:%s</c>), used by <c>date_format</c> and <c>str_to_date</c>.</summary>
    MySql,
}

/// <summary>
/// A compiled date pattern: formats a UTC value to text and strictly parses text back to a UTC value.
/// </summary>
/// <remarks>
/// <para>A pattern is compiled once per distinct pattern string and dialect, through <see cref="Get"/>,
/// and then reused for every row. The pattern is nearly always a literal, so a small cache keyed by
/// the pattern text removes the compile from the row loop. The cache is bounded: it is cleared when it
/// is full, and a very long pattern is never cached.</para>
/// <para>All values are UTC, except that <c>to_char</c> with a zone argument formats the wall clock
/// of that zone, and its time zone fields then print the zone abbreviation and offset. Otherwise the
/// time zone fields print <c>UTC</c> and <c>+00</c>, and parsing accepts only those. Month and day
/// names are English only and do not depend on the server culture.</para>
/// <para>Parsing is strict on purpose. Text that does not match the pattern is an error that names the
/// text and the pattern; nothing is guessed. A field that the other fields already decide (a day name,
/// a quarter, a week number) is checked against the result, not ignored. The documented differences
/// from PostgreSQL and MySQL are in <c>docs/date-patterns.md</c>.</para>
/// </remarks>
internal sealed class DatePattern
{
    private const int CacheCapacity = 256;

    private const int MaxCachedPatternLength = 256;

    private const int MaxRetainedBufferCapacity = 1024;

    /// <summary>The width a full month or day name pads to without <c>FM</c>: the length of "September" and "Wednesday".</summary>
    private const int FullNameWidth = 9;

    /// <summary>The width a Roman numeral month pads to without <c>FM</c>: the length of "VIII".</summary>
    private const int RomanMonthWidth = 4;

    /// <summary>The Julian day number of January 1 of the year 1, the first CamusDB date.</summary>
    private const int JulianDayOfYear1 = 1721426;

    /// <summary>The Julian day number of December 31 of the year 9999, the last CamusDB date.</summary>
    private const int JulianDayOfYear9999End = 5373484;

    private static readonly int[] PowersOf10 = [1, 10, 100, 1000, 10000, 100000, 1000000];

    private static readonly ConcurrentDictionary<string, DatePattern> PostgreSqlCache = new(StringComparer.Ordinal);

    private static readonly ConcurrentDictionary<string, DatePattern> MySqlCache = new(StringComparer.Ordinal);

    [ThreadStatic]
    private static StringBuilder? formatBuffer;

    private static readonly string[] MonthNames =
        ["January", "February", "March", "April", "May", "June", "July", "August", "September", "October", "November", "December"];

    /// <summary>Indexed by <see cref="DayOfWeek"/>, so Sunday is 0.</summary>
    private static readonly string[] DayNames =
        ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

    private static readonly string[][] MonthFull = CaseForms(MonthNames, 0);
    private static readonly string[][] MonthAbbr = CaseForms(MonthNames, 3);
    private static readonly string[][] DayFull = CaseForms(DayNames, 0);
    private static readonly string[][] DayAbbr = CaseForms(DayNames, 3);

    /// <summary>The months in Roman numerals, indexed by <see cref="NameCase"/>. <c>RM</c> has no capitalized form, so that slot holds the upper case.</summary>
    private static readonly string[][] RomanMonths = BuildRomanMonths();

    /// <summary>
    /// The PostgreSQL keywords, longest first, so <c>MONTH</c> wins over <c>MON</c> and <c>MM</c>, and
    /// <c>DDD</c> wins over <c>DD</c> and <c>D</c>. Matching is case-sensitive, as in PostgreSQL: a
    /// numeric field has an upper and a lower spelling, and a name field has three, which set the case
    /// of the printed name.
    /// </summary>
    /// <remarks>
    /// The list holds every keyword in PostgreSQL's template table, so no PostgreSQL keyword prints as
    /// literal text here. A keyword left out would print its letters, or split into shorter keywords
    /// (<c>SSSS</c> as <c>SS</c> twice, <c>Y,YYY</c> as <c>Y</c> and <c>YYY</c>), with no error. For
    /// each starting letter, longest first picks the keyword that PostgreSQL's ordered search picks.
    /// </remarks>
    private static readonly (string Text, DatePatternField Field, NameCase Case)[] PostgreSqlKeywords = BuildPostgreSqlKeywords();

    private readonly Token[] tokens;

    private DatePattern(string text, Token[] tokens)
    {
        Text = text;
        this.tokens = tokens;
    }

    /// <summary>The pattern as the caller wrote it. Error messages quote it.</summary>
    public string Text { get; }

    /// <summary>
    /// Returns the compiled form of <paramref name="pattern"/>, from the cache when possible.
    /// A pattern that does not compile throws <see cref="CamusDBErrorCodes.InvalidInput"/> and is
    /// not cached, so the next call reports the same error.
    /// </summary>
    public static DatePattern Get(string calledName, string pattern, DatePatternDialect dialect)
    {
        ConcurrentDictionary<string, DatePattern> cache = dialect == DatePatternDialect.PostgreSql ? PostgreSqlCache : MySqlCache;

        if (cache.TryGetValue(pattern, out DatePattern? compiled))
            return compiled;

        compiled = dialect == DatePatternDialect.PostgreSql
            ? CompilePostgreSql(calledName, pattern)
            : CompileMySql(calledName, pattern);

        if (pattern.Length <= MaxCachedPatternLength)
        {
            if (cache.Count >= CacheCapacity)
                cache.Clear();

            cache.TryAdd(pattern, compiled);
        }

        return compiled;
    }

    // ── Compile ─────────────────────────────────────────────────────────────────

    /// <summary>
    /// Compiles a PostgreSQL template. A keyword becomes a field; <c>"text"</c> is printed and matched
    /// as written, with <c>\"</c> for a double quote; a run of spaces is its own token; any other
    /// character is literal text.
    /// </summary>
    /// <remarks>
    /// <para>A keyword can have the prefixes <c>FM</c> and <c>TM</c> (and their lower-case spellings),
    /// which change that one field. <c>FM</c> turns off the zero and blank padding. <c>TM</c> selects the
    /// names of the <c>lc_time</c> locale in PostgreSQL and never pads them. CamusDB names are English
    /// only, so <c>TM</c> turns off the blank padding of a full month or day name, and has no effect on
    /// any other field, as in PostgreSQL.</para>
    /// <para>A prefix that no keyword follows is dropped, as PostgreSQL drops it. <c>TM</c> must be read
    /// as a prefix: as literal text, <c>TMMonth</c> prints the letter <c>T</c>, the month number and the
    /// letters <c>onth</c>. PostgreSQL reads one prefix for each field. CamusDB applies <c>FM</c> and
    /// <c>TM</c> together in either order.</para>
    /// <para><c>FX</c> prints nothing and adds no token. It marks each run of spaces and each padded
    /// name after it as fixed: a parse then reads exactly the spaces the pattern has. PostgreSQL also
    /// applies <c>FX</c> from its position on, although its documentation asks for it first.</para>
    /// </remarks>
    private static DatePattern CompilePostgreSql(string calledName, string pattern)
    {
        List<Token> tokens = [];
        StringBuilder literal = new();
        bool fixedFormat = false;
        int i = 0;

        while (i < pattern.Length)
        {
            char c = pattern[i];

            if (c == '"')
            {
                FlushLiteral(tokens, literal);
                i = ReadQuotedText(calledName, pattern, i, literal);
                FlushLiteral(tokens, literal);
                continue;
            }

            if (c == '\\' && i + 1 < pattern.Length && pattern[i + 1] == '"')
            {
                literal.Append('"');
                i += 2;
                continue;
            }

            if (c == ' ')
            {
                FlushLiteral(tokens, literal);
                int start = i;
                while (i < pattern.Length && pattern[i] == ' ')
                    i++;

                tokens.Add(Token.ForSpaces(pattern[start..i], fixedFormat));
                continue;
            }

            bool fillMode = false;
            bool translationMode = false;
            int keywordStart = i;

            while (TryMatchPrefix(pattern, i, out bool isFillMode))
            {
                if (isFillMode)
                    fillMode = true;
                else
                    translationMode = true;

                i += 2;
            }

            if (TryMatchKeyword(pattern, i, out (string Text, DatePatternField Field, NameCase Case) keyword))
            {
                FlushLiteral(tokens, literal);
                i += keyword.Text.Length;
                string source = pattern[keywordStart..i];
                RejectSuffix(calledName, pattern, i, source);

                if (keyword.Field == DatePatternField.FixedFormat)
                {
                    fixedFormat = true;
                    continue;
                }

                bool unpaddedName = translationMode && (keyword.Field is DatePatternField.MonthName or DatePatternField.DayName);
                int width = keyword.Field == DatePatternField.Fraction ? keyword.Text[^1] - '0' : 0;
                tokens.Add(new Token(keyword.Field, source, !fillMode && !unpaddedName, keyword.Case, null, width, fixedFormat));
                continue;
            }

            // A prefix changes the next field only. With no field after it, PostgreSQL drops it.
            if (i > keywordStart)
                continue;

            literal.Append(c);
            i++;
        }

        FlushLiteral(tokens, literal);
        return new DatePattern(pattern, tokens.ToArray());
    }

    private static int ReadQuotedText(string calledName, string pattern, int openQuote, StringBuilder literal)
    {
        int i = openQuote + 1;

        while (i < pattern.Length)
        {
            char c = pattern[i];

            if (c == '\\' && i + 1 < pattern.Length && pattern[i + 1] == '"')
            {
                literal.Append('"');
                i += 2;
                continue;
            }

            if (c == '"')
                return i + 1;

            literal.Append(c);
            i++;
        }

        throw InvalidPattern(calledName, pattern, $"the quoted text that starts at position {openQuote + 1} has no closing '\"'");
    }

    /// <summary>
    /// Refuses the PostgreSQL suffixes <c>TH</c>, <c>th</c> and <c>SP</c> right after a keyword, the only
    /// place PostgreSQL reads them. <c>TH</c> is the ordinal suffix (<c>DDTH</c> prints <c>15TH</c>).
    /// <c>SP</c> is spell mode, which PostgreSQL reads and ignores (<c>DDSP</c> prints <c>15</c>).
    /// Printing the letters as text would give a result that differs from PostgreSQL with no error. The
    /// common case is the unquoted ISO-8601 pattern <c>YYYY-MM-DDTHH24:MI:SS</c>: PostgreSQL reads
    /// <c>DDTH</c> and prints <c>H24</c> as text. The letters in any other place are literal text in
    /// both, and so are <c>Th</c>, <c>tH</c> and <c>sp</c>, which PostgreSQL does not read as suffixes.
    /// </summary>
    private static void RejectSuffix(string calledName, string pattern, int index, string field)
    {
        ReadOnlySpan<char> rest = pattern.AsSpan(index);

        if (rest.StartsWith("TH", StringComparison.Ordinal) || rest.StartsWith("th", StringComparison.Ordinal))
        {
            throw InvalidPattern(
                calledName,
                pattern,
                $"'{pattern.Substring(index, 2)}' at position {index + 1}, right after '{field}', is the PostgreSQL ordinal suffix, " +
                "which is not supported. To print letters as written, put them in double quotes, as in 'YYYY-MM-DD\"T\"HH24:MI:SS'");
        }

        if (rest.StartsWith("SP", StringComparison.Ordinal))
        {
            throw InvalidPattern(
                calledName,
                pattern,
                $"'SP' at position {index + 1}, right after '{field}', is the PostgreSQL spell-mode suffix, which is not supported. " +
                "To print letters as written, put them in double quotes");
        }
    }

    /// <summary>
    /// Matches the field prefix <c>FM</c> or <c>TM</c>, in upper or lower case, at <paramref name="index"/>.
    /// No keyword starts with either spelling, so a keyword that starts at the same position always
    /// matches as a keyword.
    /// </summary>
    private static bool TryMatchPrefix(string pattern, int index, out bool isFillMode)
    {
        ReadOnlySpan<char> rest = pattern.AsSpan(index);
        isFillMode = rest.StartsWith("FM", StringComparison.Ordinal) || rest.StartsWith("fm", StringComparison.Ordinal);

        return isFillMode || rest.StartsWith("TM", StringComparison.Ordinal) || rest.StartsWith("tm", StringComparison.Ordinal);
    }

    private static bool TryMatchKeyword(string pattern, int index, out (string Text, DatePatternField Field, NameCase Case) keyword)
    {
        ReadOnlySpan<char> rest = pattern.AsSpan(index);

        foreach ((string Text, DatePatternField Field, NameCase Case) candidate in PostgreSqlKeywords)
        {
            if (rest.StartsWith(candidate.Text, StringComparison.Ordinal))
            {
                keyword = candidate;
                return true;
            }
        }

        keyword = default;
        return false;
    }

    /// <summary>
    /// Compiles a MySQL pattern. Each <c>%x</c> specifier becomes a field and <c>%%</c> is a literal
    /// percent sign. An unknown specifier is an error: MySQL prints the letter instead, which hides a
    /// typo in the pattern.
    /// </summary>
    private static DatePattern CompileMySql(string calledName, string pattern)
    {
        List<Token> tokens = [];
        StringBuilder literal = new();
        int i = 0;

        while (i < pattern.Length)
        {
            char c = pattern[i];

            if (c == ' ')
            {
                FlushLiteral(tokens, literal);
                int start = i;
                while (i < pattern.Length && pattern[i] == ' ')
                    i++;

                tokens.Add(Token.ForSpaces(pattern[start..i], fixedFormat: false));
                continue;
            }

            if (c != '%')
            {
                literal.Append(c);
                i++;
                continue;
            }

            if (i + 1 >= pattern.Length)
                throw InvalidPattern(calledName, pattern, "the pattern ends with a '%' that has no specifier letter");

            char specifier = pattern[i + 1];
            string source = pattern.Substring(i, 2);
            i += 2;

            if (specifier == '%')
            {
                literal.Append('%');
                continue;
            }

            (DatePatternField field, bool fill) = specifier switch
            {
                'Y' => (DatePatternField.Year, true),
                'y' => (DatePatternField.YearLast2, true),
                'm' => (DatePatternField.Month, true),
                'c' => (DatePatternField.Month, false),
                'd' => (DatePatternField.Day, true),
                'e' => (DatePatternField.Day, false),
                'H' => (DatePatternField.Hour24, true),
                'h' or 'I' => (DatePatternField.Hour12, true),
                'i' => (DatePatternField.Minute, true),
                's' or 'S' => (DatePatternField.Second, true),
                'f' => (DatePatternField.Microsecond, true),
                'p' => (DatePatternField.Meridian, true),
                'M' => (DatePatternField.MonthName, false),
                'b' => (DatePatternField.MonthAbbr, true),
                'W' => (DatePatternField.DayName, false),
                'a' => (DatePatternField.DayAbbr, true),
                'j' => (DatePatternField.DayOfYear, true),
                'u' => (DatePatternField.MondayWeek, true),
                'v' => (DatePatternField.IsoWeek, true),
                _ => throw InvalidPattern(
                    calledName,
                    pattern,
                    $"unknown specifier '{source}' at position {i - 1}"),
            };

            FlushLiteral(tokens, literal);
            NameCase nameCase = field == DatePatternField.Meridian ? NameCase.Upper : NameCase.Capitalized;
            tokens.Add(new Token(field, source, fill, nameCase, null));
        }

        FlushLiteral(tokens, literal);
        return new DatePattern(pattern, tokens.ToArray());
    }

    private static void FlushLiteral(List<Token> tokens, StringBuilder literal)
    {
        if (literal.Length == 0)
            return;

        tokens.Add(Token.ForLiteral(literal.ToString()));
        literal.Clear();
    }

    // ── Format ──────────────────────────────────────────────────────────────────

    /// <summary>
    /// Prints <paramref name="utc"/> with this pattern. The time zone fields print <c>UTC</c> and
    /// <c>+00</c>.
    /// </summary>
    public string Format(DateTime utc) => Format(utc, "UTC", 0);

    /// <summary>
    /// Prints <paramref name="wallClock"/>, the reading of a clock in some zone, with this pattern.
    /// <c>TZ</c> prints <paramref name="zoneAbbreviation"/> (<c>tz</c> in lower case), and <c>OF</c>
    /// prints <paramref name="offsetSeconds"/> as PostgreSQL does: the sign and two hour digits, then
    /// <c>:MM</c> only when the offset has minutes (<c>-05</c>, <c>+05:30</c>). <c>TZH</c> prints the
    /// sign and two hour digits and <c>TZM</c> two minute digits, always. The seconds of an old local
    /// mean time offset are not printed. The text is built in a per-thread buffer, so a call allocates
    /// the result string only. The seventh fraction digit (100 ns) has no field and is not printed.
    /// </summary>
    public string Format(DateTime wallClock, string zoneAbbreviation, int offsetSeconds)
    {
        StringBuilder sb = formatBuffer ??= new StringBuilder(64);
        sb.Clear();

        foreach (Token token in tokens)
        {
            switch (token.Field)
            {
                case DatePatternField.Literal:
                case DatePatternField.Spaces:
                    sb.Append(token.Literal);
                    break;

                case DatePatternField.Year:
                    AppendNumber(sb, wallClock.Year, 4, token.Fill);
                    break;

                case DatePatternField.YearLast3:
                    AppendNumber(sb, wallClock.Year % 1000, 3, token.Fill);
                    break;

                case DatePatternField.YearLast2:
                    AppendNumber(sb, wallClock.Year % 100, 2, token.Fill);
                    break;

                case DatePatternField.YearLast1:
                    AppendNumber(sb, wallClock.Year % 10, 1, token.Fill);
                    break;

                case DatePatternField.YearWithComma:
                    AppendNumber(sb, wallClock.Year / 1000, 1, fill: false);
                    sb.Append(',');
                    AppendNumber(sb, wallClock.Year % 1000, 3, fill: true);
                    break;

                case DatePatternField.Century:
                    AppendNumber(sb, CenturyOf(wallClock.Year), 2, token.Fill);
                    break;

                case DatePatternField.IsoYear:
                    AppendNumber(sb, ISOWeek.GetYear(wallClock), 4, token.Fill);
                    break;

                case DatePatternField.IsoYearLast3:
                    AppendNumber(sb, ISOWeek.GetYear(wallClock) % 1000, 3, token.Fill);
                    break;

                case DatePatternField.IsoYearLast2:
                    AppendNumber(sb, ISOWeek.GetYear(wallClock) % 100, 2, token.Fill);
                    break;

                case DatePatternField.IsoYearLast1:
                    AppendNumber(sb, ISOWeek.GetYear(wallClock) % 10, 1, token.Fill);
                    break;

                case DatePatternField.JulianDay:
                    AppendNumber(sb, JulianDay(wallClock), 1, fill: false);
                    break;

                case DatePatternField.Month:
                    AppendNumber(sb, wallClock.Month, 2, token.Fill);
                    break;

                case DatePatternField.RomanMonth:
                    AppendPadded(sb, RomanMonths[(int)token.Case][wallClock.Month - 1], RomanMonthWidth, token.Fill);
                    break;

                case DatePatternField.MonthName:
                    AppendPadded(sb, MonthFull[(int)token.Case][wallClock.Month - 1], FullNameWidth, token.Fill);
                    break;

                case DatePatternField.MonthAbbr:
                    sb.Append(MonthAbbr[(int)token.Case][wallClock.Month - 1]);
                    break;

                case DatePatternField.Day:
                    AppendNumber(sb, wallClock.Day, 2, token.Fill);
                    break;

                case DatePatternField.DayOfYear:
                    AppendNumber(sb, wallClock.DayOfYear, 3, token.Fill);
                    break;

                case DatePatternField.IsoDayOfYear:
                    AppendNumber(sb, IsoDayOfYear(wallClock), 3, token.Fill);
                    break;

                case DatePatternField.DayOfWeekSunday1:
                    AppendNumber(sb, (int)wallClock.DayOfWeek + 1, 1, token.Fill);
                    break;

                case DatePatternField.IsoDayOfWeek:
                    AppendNumber(sb, IsoDayOfWeek(wallClock.DayOfWeek), 1, token.Fill);
                    break;

                case DatePatternField.DayName:
                    AppendPadded(sb, DayFull[(int)token.Case][(int)wallClock.DayOfWeek], FullNameWidth, token.Fill);
                    break;

                case DatePatternField.DayAbbr:
                    sb.Append(DayAbbr[(int)token.Case][(int)wallClock.DayOfWeek]);
                    break;

                case DatePatternField.WeekFromJanuary1:
                    AppendNumber(sb, WeekFromJanuary1(wallClock), 2, token.Fill);
                    break;

                case DatePatternField.WeekOfMonth:
                    AppendNumber(sb, WeekOfMonth(wallClock), 1, fill: false);
                    break;

                case DatePatternField.IsoWeek:
                    AppendNumber(sb, ISOWeek.GetWeekOfYear(wallClock), 2, token.Fill);
                    break;

                case DatePatternField.MondayWeek:
                    AppendNumber(sb, MondayWeek(wallClock), 2, token.Fill);
                    break;

                case DatePatternField.Quarter:
                    AppendNumber(sb, (wallClock.Month - 1) / 3 + 1, 1, token.Fill);
                    break;

                case DatePatternField.Hour12:
                    AppendNumber(sb, wallClock.Hour % 12 == 0 ? 12 : wallClock.Hour % 12, 2, token.Fill);
                    break;

                case DatePatternField.Hour24:
                    AppendNumber(sb, wallClock.Hour, 2, token.Fill);
                    break;

                case DatePatternField.Minute:
                    AppendNumber(sb, wallClock.Minute, 2, token.Fill);
                    break;

                case DatePatternField.Second:
                    AppendNumber(sb, wallClock.Second, 2, token.Fill);
                    break;

                case DatePatternField.SecondsOfDay:
                    AppendNumber(sb, wallClock.Hour * 3600 + wallClock.Minute * 60 + wallClock.Second, 1, fill: false);
                    break;

                case DatePatternField.Millisecond:
                    AppendNumber(sb, wallClock.Millisecond, 3, token.Fill);
                    break;

                case DatePatternField.Microsecond:
                    AppendNumber(sb, MicrosecondOf(wallClock), 6, token.Fill);
                    break;

                case DatePatternField.Fraction:
                    // FF1-FF6 cut the fraction to their digits, always padded, as PostgreSQL prints them.
                    AppendNumber(sb, MicrosecondOf(wallClock) / PowersOf10[6 - token.Width], token.Width, fill: true);
                    break;

                case DatePatternField.Meridian:
                    sb.Append(wallClock.Hour < 12
                        ? token.Case == NameCase.Lower ? "am" : "AM"
                        : token.Case == NameCase.Lower ? "pm" : "PM");
                    break;

                case DatePatternField.MeridianWithPeriods:
                    sb.Append(wallClock.Hour < 12
                        ? token.Case == NameCase.Lower ? "a.m." : "A.M."
                        : token.Case == NameCase.Lower ? "p.m." : "P.M.");
                    break;

                case DatePatternField.Era:
                    sb.Append(token.Case == NameCase.Lower ? "ad" : "AD");
                    break;

                case DatePatternField.EraWithPeriods:
                    sb.Append(token.Case == NameCase.Lower ? "a.d." : "A.D.");
                    break;

                case DatePatternField.TimeZone:
                    sb.Append(token.Case == NameCase.Lower ? zoneAbbreviation.ToLowerInvariant() : zoneAbbreviation);
                    break;

                case DatePatternField.Offset:
                    AppendOffset(sb, offsetSeconds, token.Fill);
                    break;

                case DatePatternField.OffsetHours:
                    sb.Append(offsetSeconds < 0 ? '-' : '+');
                    AppendNumber(sb, Math.Abs(offsetSeconds) / 3600, 2, fill: true);
                    break;

                case DatePatternField.OffsetMinutes:
                    AppendNumber(sb, Math.Abs(offsetSeconds) % 3600 / 60, 2, fill: true);
                    break;

                default:
                    throw new InvalidOperationException($"Unhandled date pattern field {token.Field}");
            }
        }

        string result = sb.ToString();

        // A very long pattern must not pin a large buffer on the thread after the call.
        if (sb.Capacity > MaxRetainedBufferCapacity)
            formatBuffer = null;

        return result;
    }

    private static void AppendNumber(StringBuilder sb, int value, int width, bool fill)
    {
        Span<char> digits = stackalloc char[11];
        value.TryFormat(digits, out int written, default, CultureInfo.InvariantCulture);

        if (fill && written < width)
            sb.Append('0', width - written);

        sb.Append(digits[..written]);
    }

    /// <summary>
    /// Prints an offset as PostgreSQL's <c>OF</c> does: the sign, the hours, then <c>:MM</c> when the
    /// offset has minutes. <c>FM</c> turns off the zero padding of the hours only (<c>+5:30</c>); the
    /// minutes always have two digits.
    /// </summary>
    private static void AppendOffset(StringBuilder sb, int offsetSeconds, bool fill)
    {
        int magnitude = Math.Abs(offsetSeconds);
        int hours = magnitude / 3600;
        int minutes = magnitude % 3600 / 60;

        sb.Append(offsetSeconds < 0 ? '-' : '+');
        AppendNumber(sb, hours, 2, fill);

        if (minutes != 0)
        {
            sb.Append(':');
            AppendNumber(sb, minutes, 2, fill: true);
        }
    }

    private static void AppendPadded(StringBuilder sb, string name, int width, bool fill)
    {
        sb.Append(name);

        if (fill && name.Length < width)
            sb.Append(' ', width - name.Length);
    }

    // ── Parse ───────────────────────────────────────────────────────────────────

    /// <summary>
    /// Reads <paramref name="text"/> with this pattern and returns the UTC value it names. The whole
    /// text must match: a missing field, an extra character, a value out of range, two fields that
    /// disagree, and a checked field (day name, quarter, week) that does not match the date are each an
    /// <see cref="CamusDBErrorCodes.InvalidInput"/> error that quotes the text and the pattern.
    /// </summary>
    /// <remarks>
    /// <para>A numeric field reads one digit up to its full width, so <c>3/5/2026</c> matches
    /// <c>MM/DD/YYYY</c>. A run of spaces in the pattern matches a run of one or more spaces. Literal
    /// text and quoted text must match exactly.</para>
    /// <para>The date comes from the year, month and day; from the year and day of year; from
    /// <c>J</c>; or, when the pattern has an ISO year, from the ISO year with the ISO week and day or
    /// with <c>IDDD</c>. <c>CC</c> completes a one- or two-digit year before that. A pattern without a
    /// year field or <c>CC</c> is an error, because a date with no year is not a value CamusDB can
    /// hold.</para>
    /// </remarks>
    public DateTime Parse(string calledName, string text)
    {
        Fields fields = Fields.Empty;
        ReadOnlySpan<char> input = text;
        int pos = 0;

        for (int t = 0; t < tokens.Length; t++)
        {
            Token token = tokens[t];

            switch (token.Field)
            {
                case DatePatternField.Literal:
                    if (!input[pos..].StartsWith(token.Literal!, StringComparison.Ordinal))
                        throw ParseError(calledName, text, $"expected '{token.Literal}' at position {pos + 1}, found {Describe(input, pos)}");

                    pos += token.Literal!.Length;
                    break;

                case DatePatternField.Spaces:
                    if (token.Fixed)
                    {
                        if (!input[pos..].StartsWith(token.Literal!, StringComparison.Ordinal))
                            throw ParseError(calledName, text, $"expected {DescribeSpaces(token.Literal!.Length)} at position {pos + 1}, found {Describe(input, pos)}; after 'FX' the spaces must match the pattern");

                        pos += token.Literal!.Length;
                        break;
                    }

                    if (pos >= input.Length || input[pos] != ' ')
                        throw ParseError(calledName, text, $"expected a space at position {pos + 1}, found {Describe(input, pos)}");

                    while (pos < input.Length && input[pos] == ' ')
                        pos++;

                    break;

                case DatePatternField.Year:
                {
                    int year = ReadNumber(calledName, text, input, ref pos, token, 4, 0, 9999);
                    fields.SetYear(this, calledName, text, token, year, 4, year);
                    break;
                }

                case DatePatternField.YearLast3:
                    ReadShortYear(calledName, text, input, ref pos, token, 3, ref fields, iso: false);
                    break;

                case DatePatternField.YearLast2:
                    ReadShortYear(calledName, text, input, ref pos, token, 2, ref fields, iso: false);
                    break;

                case DatePatternField.YearLast1:
                    ReadShortYear(calledName, text, input, ref pos, token, 1, ref fields, iso: false);
                    break;

                case DatePatternField.YearWithComma:
                {
                    int year = ReadYearWithComma(calledName, text, input, ref pos, token);
                    fields.SetYear(this, calledName, text, token, year, 4, year);
                    break;
                }

                case DatePatternField.Century:
                    Set(ref fields.Century, ReadNumber(calledName, text, input, ref pos, token, 3, 1, 100), calledName, text, token);
                    fields.CenturySource = token.Source;
                    break;

                case DatePatternField.IsoYear:
                {
                    int year = ReadNumber(calledName, text, input, ref pos, token, 4, 1, 9999);
                    fields.SetIsoYear(this, calledName, text, token, year, 4, year);
                    break;
                }

                case DatePatternField.IsoYearLast3:
                    ReadShortYear(calledName, text, input, ref pos, token, 3, ref fields, iso: true);
                    break;

                case DatePatternField.IsoYearLast2:
                    ReadShortYear(calledName, text, input, ref pos, token, 2, ref fields, iso: true);
                    break;

                case DatePatternField.IsoYearLast1:
                    ReadShortYear(calledName, text, input, ref pos, token, 1, ref fields, iso: true);
                    break;

                case DatePatternField.JulianDay:
                {
                    int julianDay = ReadNumber(calledName, text, input, ref pos, token, 7, JulianDayOfYear1, JulianDayOfYear9999End);
                    DateTime date = new((long)(julianDay - JulianDayOfYear1) * TimeSpan.TicksPerDay, DateTimeKind.Utc);

                    // J names the whole date, so each date field the pattern also has must agree with it.
                    fields.SetYear(this, calledName, text, token, date.Year, 4, date.Year);
                    Set(ref fields.Month, date.Month, calledName, text, token);
                    Set(ref fields.Day, date.Day, calledName, text, token);
                    break;
                }

                case DatePatternField.Month:
                    Set(ref fields.Month, ReadNumber(calledName, text, input, ref pos, token, 2, 1, 12), calledName, text, token);
                    break;

                case DatePatternField.RomanMonth:
                    Set(ref fields.Month, ReadRomanMonth(calledName, text, input, ref pos, token, NextIsSpaces(t)), calledName, text, token);
                    break;

                case DatePatternField.MonthName:
                    Set(ref fields.Month, ReadName(calledName, text, input, ref pos, token, MonthNames, 0, NextIsSpaces(t)) + 1, calledName, text, token);
                    break;

                case DatePatternField.MonthAbbr:
                    Set(ref fields.Month, ReadName(calledName, text, input, ref pos, token, MonthNames, 3, false) + 1, calledName, text, token);
                    break;

                case DatePatternField.Day:
                    Set(ref fields.Day, ReadNumber(calledName, text, input, ref pos, token, 2, 1, 31), calledName, text, token);
                    break;

                case DatePatternField.DayOfYear:
                    Set(ref fields.DayOfYear, ReadNumber(calledName, text, input, ref pos, token, 3, 1, 366), calledName, text, token);
                    fields.DayOfYearSource = token.Source;
                    break;

                case DatePatternField.IsoDayOfYear:
                    Set(ref fields.IsoDayOfYear, ReadNumber(calledName, text, input, ref pos, token, 3, 1, 371), calledName, text, token);
                    fields.IsoDayOfYearSource = token.Source;
                    break;

                case DatePatternField.DayOfWeekSunday1:
                    fields.SetDayOfWeek(this, calledName, text, token, ReadNumber(calledName, text, input, ref pos, token, 1, 1, 7) - 1);
                    break;

                case DatePatternField.IsoDayOfWeek:
                    fields.SetDayOfWeek(this, calledName, text, token, ReadNumber(calledName, text, input, ref pos, token, 1, 1, 7) % 7);
                    break;

                case DatePatternField.DayName:
                    fields.SetDayOfWeek(this, calledName, text, token, ReadName(calledName, text, input, ref pos, token, DayNames, 0, NextIsSpaces(t)));
                    break;

                case DatePatternField.DayAbbr:
                    fields.SetDayOfWeek(this, calledName, text, token, ReadName(calledName, text, input, ref pos, token, DayNames, 3, false));
                    break;

                case DatePatternField.WeekFromJanuary1:
                    Set(ref fields.WeekFromJanuary1, ReadNumber(calledName, text, input, ref pos, token, 2, 1, 53), calledName, text, token);
                    fields.WeekFromJanuary1Source = token.Source;
                    break;

                case DatePatternField.WeekOfMonth:
                    Set(ref fields.WeekOfMonth, ReadNumber(calledName, text, input, ref pos, token, 1, 1, 5), calledName, text, token);
                    fields.WeekOfMonthSource = token.Source;
                    break;

                case DatePatternField.IsoWeek:
                    Set(ref fields.IsoWeek, ReadNumber(calledName, text, input, ref pos, token, 2, 1, 53), calledName, text, token);
                    fields.IsoWeekSource = token.Source;
                    break;

                case DatePatternField.MondayWeek:
                    Set(ref fields.MondayWeek, ReadNumber(calledName, text, input, ref pos, token, 2, 0, 53), calledName, text, token);
                    fields.MondayWeekSource = token.Source;
                    break;

                case DatePatternField.Quarter:
                    Set(ref fields.Quarter, ReadNumber(calledName, text, input, ref pos, token, 1, 1, 4), calledName, text, token);
                    fields.QuarterSource = token.Source;
                    break;

                case DatePatternField.Hour12:
                    Set(ref fields.Hour12, ReadNumber(calledName, text, input, ref pos, token, 2, 1, 12), calledName, text, token);
                    break;

                case DatePatternField.Hour24:
                    Set(ref fields.Hour24, ReadNumber(calledName, text, input, ref pos, token, 2, 0, 23), calledName, text, token);
                    break;

                case DatePatternField.Minute:
                    Set(ref fields.Minute, ReadNumber(calledName, text, input, ref pos, token, 2, 0, 59), calledName, text, token);
                    break;

                case DatePatternField.Second:
                    Set(ref fields.Second, ReadNumber(calledName, text, input, ref pos, token, 2, 0, 59), calledName, text, token);
                    break;

                case DatePatternField.SecondsOfDay:
                    Set(ref fields.SecondsOfDay, ReadNumber(calledName, text, input, ref pos, token, 5, 0, 86399), calledName, text, token);
                    fields.SecondsOfDaySource = token.Source;
                    break;

                case DatePatternField.Millisecond:
                    fields.SetFraction(this, calledName, text, token, ReadFraction(calledName, text, input, ref pos, token, 3), 3);
                    break;

                case DatePatternField.Microsecond:
                    fields.SetFraction(this, calledName, text, token, ReadFraction(calledName, text, input, ref pos, token, 6), 6);
                    break;

                case DatePatternField.Fraction:
                    fields.SetFraction(this, calledName, text, token, ReadFraction(calledName, text, input, ref pos, token, token.Width), token.Width);
                    break;

                case DatePatternField.Meridian:
                    Set(ref fields.Meridian, ReadChoice(calledName, text, input, ref pos, token, "AM", "PM"), calledName, text, token);
                    fields.MeridianSource = token.Source;
                    break;

                case DatePatternField.MeridianWithPeriods:
                    Set(ref fields.Meridian, ReadChoice(calledName, text, input, ref pos, token, "A.M.", "P.M."), calledName, text, token);
                    fields.MeridianSource = token.Source;
                    break;

                case DatePatternField.Era:
                    ReadEra(calledName, text, input, ref pos, token, "AD", "BC");
                    break;

                case DatePatternField.EraWithPeriods:
                    ReadEra(calledName, text, input, ref pos, token, "A.D.", "B.C.");
                    break;

                case DatePatternField.TimeZone:
                    ReadExact(calledName, text, input, ref pos, token, "UTC");
                    break;

                case DatePatternField.Offset:
                    ReadUtcOffset(calledName, text, input, ref pos, token);
                    break;

                case DatePatternField.OffsetHours:
                    ReadExact(calledName, text, input, ref pos, token, "+00");
                    break;

                case DatePatternField.OffsetMinutes:
                    ReadExact(calledName, text, input, ref pos, token, "00");
                    break;

                default:
                    throw new InvalidOperationException($"Unhandled date pattern field {token.Field}");
            }
        }

        if (pos < input.Length)
            throw ParseError(calledName, text, $"unexpected text {Describe(input, pos)} at position {pos + 1} after the end of the pattern");

        return Build(calledName, text, ref fields);
    }

    private bool NextIsSpaces(int tokenIndex)
        => tokenIndex + 1 < tokens.Length && tokens[tokenIndex + 1].Field == DatePatternField.Spaces;

    private DateTime Build(string calledName, string text, ref Fields fields)
    {
        if (fields.Century >= 0)
            ApplyCentury(calledName, text, ref fields);

        DateTime date;
        bool isoDate = fields.IsoYear >= 0;

        if (isoDate)
        {
            if (fields.Year >= 0 || fields.Month >= 0 || fields.Day >= 0 || fields.DayOfYear >= 0)
                throw ParseError(calledName, text, "the pattern mixes ISO week date fields (IYYY, IW, ID) with Gregorian date fields; use one convention only");

            int weeksInYear = ISOWeek.GetWeeksInYear(fields.IsoYear);

            if (fields.IsoDayOfYear >= 0)
            {
                date = BuildFromIsoDayOfYear(calledName, text, ref fields, weeksInYear);
            }
            else
            {
                int week = fields.IsoWeek >= 0 ? fields.IsoWeek : 1;

                if (week > weeksInYear)
                    throw ParseError(calledName, text, $"ISO year {fields.IsoYear} has {weeksInYear} weeks, so week {week} is out of range");

                DayOfWeek dayOfWeek = fields.DayOfWeek >= 0 ? (DayOfWeek)fields.DayOfWeek : DayOfWeek.Monday;

                try
                {
                    date = ISOWeek.ToDateTime(fields.IsoYear, week, dayOfWeek);
                }
                catch (ArgumentOutOfRangeException)
                {
                    throw ParseError(calledName, text, "the date is outside the years 1-9999");
                }
            }
        }
        else
        {
            if (fields.Year < 0)
                throw ParseError(calledName, text, "the pattern has no year field, and a date needs a year");

            if (fields.Year < 1)
                throw ParseError(calledName, text, $"year {fields.Year} is outside the years 1-9999");

            if (fields.DayOfYear >= 0 && fields.Month < 0 && fields.Day < 0)
            {
                int daysInYear = DateTime.IsLeapYear(fields.Year) ? 366 : 365;
                if (fields.DayOfYear > daysInYear)
                    throw ParseError(calledName, text, $"year {fields.Year} has {daysInYear} days, so day of year {fields.DayOfYear} is out of range");

                date = new DateTime(fields.Year, 1, 1, 0, 0, 0, DateTimeKind.Utc).AddDays(fields.DayOfYear - 1);
            }
            else
            {
                int month = fields.Month >= 0 ? fields.Month : 1;
                int day = fields.Day >= 0 ? fields.Day : 1;
                int daysInMonth = DateTime.DaysInMonth(fields.Year, month);

                if (day > daysInMonth)
                    throw ParseError(calledName, text, $"day {day} is out of range for {MonthNames[month - 1]} {fields.Year}, which has {daysInMonth} days");

                date = new DateTime(fields.Year, month, day, 0, 0, 0, DateTimeKind.Utc);
            }
        }

        int hour = 0;

        if (fields.Meridian >= 0 && fields.Hour12 < 0)
            throw ParseError(calledName, text, $"'{fields.MeridianSource}' needs a 12-hour field (HH, HH12, %h or %I) in the pattern");

        if (fields.Hour12 >= 0)
            hour = fields.Hour12 % 12 + (fields.Meridian == 1 ? 12 : 0);

        if (fields.Hour24 >= 0)
        {
            if (fields.Hour12 >= 0 && hour != fields.Hour24)
                throw ParseError(calledName, text, $"the 12-hour field gives hour {hour}, which conflicts with the 24-hour field, which gives {fields.Hour24}");

            hour = fields.Hour24;
        }

        int minute = Math.Max(fields.Minute, 0);
        int second = Math.Max(fields.Second, 0);

        if (fields.SecondsOfDay >= 0)
        {
            int dayHour = fields.SecondsOfDay / 3600;
            int dayMinute = fields.SecondsOfDay % 3600 / 60;
            int daySecond = fields.SecondsOfDay % 60;
            bool hasHour = fields.Hour12 >= 0 || fields.Hour24 >= 0;

            // PostgreSQL lets HH, MI and SS replace the parts of SSSS. Here each one must agree with it.
            if ((hasHour && hour != dayHour) || (fields.Minute >= 0 && minute != dayMinute) || (fields.Second >= 0 && second != daySecond))
            {
                throw ParseError(
                    calledName,
                    text,
                    $"'{fields.SecondsOfDaySource}' gives {fields.SecondsOfDay} seconds past midnight, {dayHour:00}:{dayMinute:00}:{daySecond:00}, " +
                    $"which conflicts with the hour, minute or second field, which give {hour:00}:{minute:00}:{second:00}");
            }

            hour = dayHour;
            minute = dayMinute;
            second = daySecond;
        }

        long ticks = date.Ticks
                     + hour * TimeSpan.TicksPerHour
                     + minute * TimeSpan.TicksPerMinute
                     + second * TimeSpan.TicksPerSecond
                     + (long)fields.FractionMicroseconds * TimeSpan.TicksPerMicrosecond;

        DateTime result = new(ticks, DateTimeKind.Utc);

        CheckFields(calledName, text, ref fields, result, isoDate);

        return result;
    }

    /// <summary>
    /// Applies <c>CC</c> to the year, before the date is built. It applies to the ISO year when the
    /// pattern has one, and to the Gregorian year otherwise.
    /// </summary>
    /// <remarks>
    /// <para>With a one- or two-digit year field, <c>CC</c> gives the hundreds, as in PostgreSQL. Century
    /// 21 is the years 2001-2100, so <c>CC</c> 21 with <c>YY</c> 26 gives 2026, and with <c>YY</c> 00 it
    /// gives 2100. With no year field, <c>CC</c> gives the first year of the century.</para>
    /// <para>A three- or four-digit year field already gives the whole year. PostgreSQL then ignores
    /// <c>CC</c>. Here <c>CC</c> must agree with the year, as the other checked fields must.</para>
    /// </remarks>
    private void ApplyCentury(string calledName, string text, ref Fields fields)
    {
        bool iso = fields.IsoYear >= 0;
        int digits = iso ? fields.IsoYearDigits : fields.YearDigits;
        int century = fields.Century;

        if (digits >= 3)
        {
            int whole = iso ? fields.IsoYear : fields.Year;

            // Year 0 is out of range, and the year check reports it.
            if (whole >= 1 && CenturyOf(whole) != century)
                throw ParseError(calledName, text, $"'{fields.CenturySource}' gives century {century}, but the year {whole} is in century {CenturyOf(whole)}");

            return;
        }

        int shortYear = iso ? fields.IsoYearShort : fields.YearShort;
        int year = digits == 0 ? (century - 1) * 100 + 1
            : shortYear == 0 ? century * 100
            : (century - 1) * 100 + shortYear;

        if (year > 9999)
            throw ParseError(calledName, text, $"century {century} with the year {shortYear} gives the year {year}, which is outside the years 1-9999");

        if (iso)
            fields.IsoYear = year;
        else
            fields.Year = year;
    }

    /// <summary>
    /// Builds the date from the ISO year and <c>IDDD</c>, the day of the ISO year. The ISO week and the
    /// day of the week then follow from the date, so an <c>IW</c> or a day field in the same pattern
    /// must agree with it.
    /// </summary>
    private DateTime BuildFromIsoDayOfYear(string calledName, string text, ref Fields fields, int weeksInYear)
    {
        int daysInYear = weeksInYear * 7;

        if (fields.IsoDayOfYear > daysInYear)
            throw ParseError(calledName, text, $"ISO year {fields.IsoYear} has {daysInYear} days, so ISO day of year {fields.IsoDayOfYear} is out of range");

        DateTime date;

        try
        {
            date = ISOWeek.GetYearStart(fields.IsoYear).AddDays(fields.IsoDayOfYear - 1);
        }
        catch (ArgumentOutOfRangeException)
        {
            throw ParseError(calledName, text, "the date is outside the years 1-9999");
        }

        if (fields.IsoWeek >= 0 && ISOWeek.GetWeekOfYear(date) != fields.IsoWeek)
            throw ParseError(calledName, text, $"'{fields.IsoWeekSource}' gives ISO week {fields.IsoWeek}, but ISO day of year {fields.IsoDayOfYear} is in ISO week {ISOWeek.GetWeekOfYear(date)}");

        if (fields.DayOfWeek >= 0 && (int)date.DayOfWeek != fields.DayOfWeek)
            throw ParseError(calledName, text, $"'{fields.DayOfWeekSource}' gives {DayNames[fields.DayOfWeek]}, but ISO day of year {fields.IsoDayOfYear} is a {DayNames[(int)date.DayOfWeek]}");

        return DateTime.SpecifyKind(date, DateTimeKind.Utc);
    }

    /// <summary>
    /// Checks the fields that the other fields already decide. PostgreSQL ignores most of them when it
    /// parses; here a day name, quarter or week that does not match the date is an error, because the
    /// text then names two different dates.
    /// </summary>
    private void CheckFields(string calledName, string text, ref Fields fields, DateTime result, bool isoDate)
    {
        string resultDate = result.ToString("yyyy-MM-dd", CultureInfo.InvariantCulture);

        if (!isoDate && fields.DayOfWeek >= 0 && (int)result.DayOfWeek != fields.DayOfWeek)
            throw ParseError(calledName, text, $"'{fields.DayOfWeekSource}' gives {DayNames[fields.DayOfWeek]}, but {resultDate} is a {DayNames[(int)result.DayOfWeek]}");

        if (!isoDate && fields.IsoWeek >= 0 && ISOWeek.GetWeekOfYear(result) != fields.IsoWeek)
            throw ParseError(calledName, text, $"'{fields.IsoWeekSource}' gives ISO week {fields.IsoWeek}, but {resultDate} is in ISO week {ISOWeek.GetWeekOfYear(result)}");

        if (fields.WeekFromJanuary1 >= 0 && WeekFromJanuary1(result) != fields.WeekFromJanuary1)
            throw ParseError(calledName, text, $"'{fields.WeekFromJanuary1Source}' gives week {fields.WeekFromJanuary1}, but {resultDate} is in week {WeekFromJanuary1(result)}");

        if (fields.MondayWeek >= 0 && MondayWeek(result) != fields.MondayWeek)
            throw ParseError(calledName, text, $"'{fields.MondayWeekSource}' gives week {fields.MondayWeek}, but {resultDate} is in week {MondayWeek(result)}");

        if (fields.Quarter >= 0 && (result.Month - 1) / 3 + 1 != fields.Quarter)
            throw ParseError(calledName, text, $"'{fields.QuarterSource}' gives quarter {fields.Quarter}, but {resultDate} is in quarter {(result.Month - 1) / 3 + 1}");

        if (fields.DayOfYear >= 0 && result.DayOfYear != fields.DayOfYear)
            throw ParseError(calledName, text, $"'{fields.DayOfYearSource}' gives day of year {fields.DayOfYear}, but {resultDate} is day {result.DayOfYear}");

        if (!isoDate && fields.IsoDayOfYear >= 0 && IsoDayOfYear(result) != fields.IsoDayOfYear)
            throw ParseError(calledName, text, $"'{fields.IsoDayOfYearSource}' gives ISO day of year {fields.IsoDayOfYear}, but {resultDate} is ISO day {IsoDayOfYear(result)}");

        if (fields.WeekOfMonth >= 0 && WeekOfMonth(result) != fields.WeekOfMonth)
            throw ParseError(calledName, text, $"'{fields.WeekOfMonthSource}' gives week {fields.WeekOfMonth} of the month, but {resultDate} is in week {WeekOfMonth(result)} of the month");
    }

    private int ReadNumber(
        string calledName,
        string text,
        ReadOnlySpan<char> input,
        ref int pos,
        Token token,
        int maxDigits,
        int min,
        int max)
    {
        int start = pos;
        int value = 0;

        while (pos - start < maxDigits && pos < input.Length && char.IsAsciiDigit(input[pos]))
        {
            value = value * 10 + (input[pos] - '0');
            pos++;
        }

        if (pos == start)
            throw ParseError(calledName, text, $"expected a number for '{token.Source}' at position {start + 1}, found {Describe(input, start)}");

        if (value < min || value > max)
            throw ParseError(calledName, text, $"'{token.Source}' value {value.ToString(CultureInfo.InvariantCulture)} is out of range {min}-{max}");

        return value;
    }

    /// <summary>
    /// Reads a fraction field and returns it in units of that field (milliseconds for a width of 3,
    /// microseconds for 6). The digits are the digits after the decimal point, so <c>MS</c> reads
    /// <c>5</c> as 500 milliseconds, as PostgreSQL does.
    /// </summary>
    private int ReadFraction(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, int width)
    {
        int start = pos;
        int value = ReadNumber(calledName, text, input, ref pos, token, width, 0, int.MaxValue);

        for (int digits = pos - start; digits < width; digits++)
            value *= 10;

        return value;
    }

    private int ReadName(
        string calledName,
        string text,
        ReadOnlySpan<char> input,
        ref int pos,
        Token token,
        string[] names,
        int abbreviation,
        bool nextIsSpaces)
    {
        ReadOnlySpan<char> rest = input[pos..];

        for (int i = 0; i < names.Length; i++)
        {
            ReadOnlySpan<char> name = abbreviation > 0 ? names[i].AsSpan(0, abbreviation) : names[i];

            if (!rest.StartsWith(name, StringComparison.OrdinalIgnoreCase))
                continue;

            pos += name.Length;

            if (abbreviation == 0)
                SkipPadding(calledName, text, input, ref pos, token, FullNameWidth - name.Length, nextIsSpaces);

            return i;
        }

        string expected = names == MonthNames
            ? abbreviation > 0 ? "a three-letter month name" : "a month name"
            : abbreviation > 0 ? "a three-letter day name" : "a day name";

        throw ParseError(calledName, text, $"expected {expected} for '{token.Source}' at position {pos + 1}, found {Describe(input, pos)}");
    }

    /// <summary>
    /// Skips the blank padding that <c>to_char</c> prints after a padded name (<c>"May      "</c>) or
    /// Roman numeral month (<c>"III "</c>), up to <paramref name="padding"/> blanks. When the pattern has
    /// spaces next, those spaces match the padding too, so it is left for them.
    /// </summary>
    /// <remarks>
    /// After <c>FX</c> the padding is required, all of it. The spaces in the pattern then match
    /// exactly, so a name with optional padding could not tell its padding from the separator:
    /// <c>"May 2026"</c> with <c>FXMonth YYYY</c> would lose its one space to the name. <c>FM</c> turns
    /// the padding off, so <c>FXFMMonth</c> reads a name with none.
    /// </remarks>
    private void SkipPadding(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, int padding, bool nextIsSpaces)
    {
        if (!token.Fill || (nextIsSpaces && !token.Fixed))
            return;

        int start = pos;
        int padEnd = pos + padding;

        while (pos < padEnd && pos < input.Length && input[pos] == ' ')
            pos++;

        if (token.Fixed && pos < padEnd)
        {
            throw ParseError(
                calledName,
                text,
                $"expected {padding} {(padding == 1 ? "blank" : "blanks")} of padding for '{token.Source}' at position {start + 1}, found {Describe(input, start)}; " +
                $"after 'FX' a padded field must have all of its padding, and 'FM{token.Source}' reads it with none");
        }
    }

    /// <summary>Reads <paramref name="first"/> or <paramref name="second"/> in any case, and returns 0 or 1.</summary>
    private int ReadChoice(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, string first, string second)
    {
        ReadOnlySpan<char> rest = input[pos..];

        if (rest.StartsWith(first, StringComparison.OrdinalIgnoreCase))
        {
            pos += first.Length;
            return 0;
        }

        if (rest.StartsWith(second, StringComparison.OrdinalIgnoreCase))
        {
            pos += second.Length;
            return 1;
        }

        throw ParseError(calledName, text, $"expected {first} or {second} for '{token.Source}' at position {pos + 1}, found {Describe(input, pos)}");
    }

    /// <summary>
    /// Reads the era of <c>AD</c>, <c>BC</c> and their spellings with periods. Every CamusDB year is AD,
    /// so the text must name AD. A BC era is an error.
    /// </summary>
    private void ReadEra(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, string ad, string bc)
    {
        int start = pos;

        if (ReadChoice(calledName, text, input, ref pos, token, ad, bc) == 1)
            throw ParseError(calledName, text, $"'{token.Source}' reads '{input[start..pos].ToString()}' at position {start + 1}, a year before 1 AD, which is outside the years 1-9999");
    }

    /// <summary>
    /// Reads a year field with fewer than four digits (<c>YYY</c>, <c>YY</c>, <c>Y</c>, <c>IYY</c>,
    /// <c>IY</c>, <c>I</c>) and sets the nearest year to 2020. The digits as written are kept too, because
    /// <c>CC</c> replaces the nearest-year rule.
    /// </summary>
    private void ReadShortYear(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, int digits, ref Fields fields, bool iso)
    {
        int value = ReadNumber(calledName, text, input, ref pos, token, digits, 0, PowersOf10[digits] - 1);

        if (iso)
            fields.SetIsoYear(this, calledName, text, token, ToNearYear(value), digits, value);
        else
            fields.SetYear(this, calledName, text, token, ToNearYear(value), digits, value);
    }

    /// <summary>
    /// Reads <c>Y,YYY</c>: one digit, a comma, and exactly three digits, as <c>to_char</c> prints the
    /// year (<c>2,026</c>). The three digits after the comma are a fixed part of the number, so fewer is an error.
    /// </summary>
    private int ReadYearWithComma(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token)
    {
        int thousands = ReadNumber(calledName, text, input, ref pos, token, 1, 0, 9);

        if (pos >= input.Length || input[pos] != ',')
            throw ParseError(calledName, text, $"expected ',' for '{token.Source}' at position {pos + 1}, found {Describe(input, pos)}");

        pos++;

        int start = pos;
        int rest = ReadNumber(calledName, text, input, ref pos, token, 3, 0, 999);

        if (pos - start != 3)
            throw ParseError(calledName, text, $"expected three digits after the comma for '{token.Source}' at position {start + 1}, found {Describe(input, start)}");

        return thousands * 1000 + rest;
    }

    /// <summary>
    /// Reads a month in Roman numerals, in any case. The numerals are tried from XII down to I, the
    /// order PostgreSQL uses, so the longest numeral wins: <c>VIII</c> before <c>VII</c>, <c>IX</c> before <c>I</c>.
    /// </summary>
    private int ReadRomanMonth(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, bool nextIsSpaces)
    {
        ReadOnlySpan<char> rest = input[pos..];
        string[] numerals = RomanMonths[(int)NameCase.Upper];

        for (int month = 12; month >= 1; month--)
        {
            string numeral = numerals[month - 1];

            if (!rest.StartsWith(numeral, StringComparison.OrdinalIgnoreCase))
                continue;

            pos += numeral.Length;
            SkipPadding(calledName, text, input, ref pos, token, RomanMonthWidth - numeral.Length, nextIsSpaces);
            return month;
        }

        throw ParseError(calledName, text, $"expected a Roman numeral month for '{token.Source}' at position {pos + 1}, found {Describe(input, pos)}");
    }

    private static string DescribeSpaces(int count) => count == 1 ? "1 space" : $"{count} spaces";

    private void ReadExact(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token, string expected)
    {
        if (!input[pos..].StartsWith(expected, StringComparison.OrdinalIgnoreCase))
            throw ParseError(calledName, text, $"expected '{expected}' for '{token.Source}' at position {pos + 1}, found {Describe(input, pos)}; all values are UTC");

        pos += expected.Length;
    }

    /// <summary>
    /// Reads the UTC offset, the only offset a parse accepts: <c>+00</c>, or also <c>+0</c> under
    /// <c>FM</c>, which is how <c>FMOF</c> prints it. A digit right after the short form is a different
    /// offset (<c>+05</c>) and an error.
    /// </summary>
    private void ReadUtcOffset(string calledName, string text, ReadOnlySpan<char> input, ref int pos, Token token)
    {
        string expected = !token.Fill && !input[pos..].StartsWith("+00", StringComparison.Ordinal) ? "+0" : "+00";
        ReadExact(calledName, text, input, ref pos, token, expected);

        if (expected.Length == 2 && pos < input.Length && char.IsAsciiDigit(input[pos]))
            throw ParseError(calledName, text, $"expected '{expected}' for '{token.Source}' at position {pos - expected.Length + 1}, found {Describe(input, pos - expected.Length)}; all values are UTC");
    }

    private void Set(ref int slot, int value, string calledName, string text, Token token)
    {
        if (slot >= 0 && slot != value)
            throw ParseError(calledName, text, $"'{token.Source}' gives {value.ToString(CultureInfo.InvariantCulture)}, which conflicts with an earlier field that gives {slot.ToString(CultureInfo.InvariantCulture)}");

        slot = value;
    }

    private static string Describe(ReadOnlySpan<char> input, int pos)
    {
        if (pos >= input.Length)
            return "the end of the text";

        int length = Math.Min(10, input.Length - pos);
        return "'" + input.Slice(pos, length).ToString() + (length < input.Length - pos ? "...'" : "'");
    }

    // ── Shared date rules ───────────────────────────────────────────────────────

    /// <summary>
    /// Turns a year written with fewer than four digits into the nearest year to 2020, with the
    /// PostgreSQL rule: 0-69 → 2000-2069, 70-99 → 1970-1999, 100-519 → 2100-2519, 520-999 →
    /// 1520-1999. MySQL <c>%y</c> uses the same rule for two digits.
    /// </summary>
    private static int ToNearYear(int year)
    {
        if (year < 70)
            return year + 2000;

        if (year < 100)
            return year + 1900;

        if (year < 520)
            return year + 2000;

        return year + 1000;
    }

    /// <summary>The PostgreSQL <c>WW</c> week: week 1 is January 1-7, whatever day of the week January 1 is.</summary>
    private static int WeekFromJanuary1(DateTime value) => (value.DayOfYear - 1) / 7 + 1;

    /// <summary>The PostgreSQL <c>W</c> week: week 1 is days 1-7 of the month, so the range is 1-5.</summary>
    private static int WeekOfMonth(DateTime value) => (value.Day - 1) / 7 + 1;

    /// <summary>The PostgreSQL <c>CC</c> century: century 21 is the years 2001-2100.</summary>
    private static int CenturyOf(int year) => (year - 1) / 100 + 1;

    /// <summary>The PostgreSQL <c>IDDD</c> day: day 1 is the Monday of ISO week 1, so the range is 1-371.</summary>
    private static int IsoDayOfYear(DateTime value) => (value.Date - ISOWeek.GetYearStart(ISOWeek.GetYear(value))).Days + 1;

    /// <summary>
    /// The Julian day number of the date: the count of days from November 24, 4714 BC in the proleptic
    /// Gregorian calendar. It is the number PostgreSQL <c>J</c> prints: January 1, 2000 is 2451545.
    /// The time of day does not count.
    /// </summary>
    private static int JulianDay(DateTime value) => (int)(value.Ticks / TimeSpan.TicksPerDay) + JulianDayOfYear1;

    private static int MicrosecondOf(DateTime value) => (int)(value.Ticks % TimeSpan.TicksPerSecond / TimeSpan.TicksPerMicrosecond);

    private static int IsoDayOfWeek(DayOfWeek dayOfWeek) => dayOfWeek == DayOfWeek.Sunday ? 7 : (int)dayOfWeek;

    /// <summary>
    /// The MySQL <c>%u</c> week (<c>WEEK(x, 1)</c>): weeks start on Monday, and week 1 is the first week
    /// with four or more days in the year, the same week 1 as ISO-8601. Days before it are week 0, and
    /// the count does not wrap into the next year, so the range is 0-53.
    /// </summary>
    private static int MondayWeek(DateTime value)
    {
        DateTime january4 = new(value.Year, 1, 4);
        DateTime week1Monday = january4.AddDays(-(((int)january4.DayOfWeek + 6) % 7));
        DateTime day = value.Date;

        return day < week1Monday ? 0 : (day - week1Monday).Days / 7 + 1;
    }

    private static string[][] CaseForms(string[] names, int length)
    {
        string[] capitalized = new string[names.Length];
        string[] upper = new string[names.Length];
        string[] lower = new string[names.Length];

        for (int i = 0; i < names.Length; i++)
        {
            string name = length > 0 ? names[i][..length] : names[i];
            capitalized[i] = name;
            upper[i] = name.ToUpperInvariant();
            lower[i] = name.ToLowerInvariant();
        }

        // Indexed by NameCase.
        return [upper, capitalized, lower];
    }

    private static string[][] BuildRomanMonths()
    {
        string[] upper = ["I", "II", "III", "IV", "V", "VI", "VII", "VIII", "IX", "X", "XI", "XII"];
        string[] lower = new string[upper.Length];

        for (int i = 0; i < upper.Length; i++)
            lower[i] = upper[i].ToLowerInvariant();

        // Indexed by NameCase.
        return [upper, upper, lower];
    }

    private static (string, DatePatternField, NameCase)[] BuildPostgreSqlKeywords()
    {
        List<(string Text, DatePatternField Field, NameCase Case)> keywords =
        [
            ("MONTH", DatePatternField.MonthName, NameCase.Upper),
            ("Month", DatePatternField.MonthName, NameCase.Capitalized),
            ("month", DatePatternField.MonthName, NameCase.Lower),
            ("MON", DatePatternField.MonthAbbr, NameCase.Upper),
            ("Mon", DatePatternField.MonthAbbr, NameCase.Capitalized),
            ("mon", DatePatternField.MonthAbbr, NameCase.Lower),
            ("DAY", DatePatternField.DayName, NameCase.Upper),
            ("Day", DatePatternField.DayName, NameCase.Capitalized),
            ("day", DatePatternField.DayName, NameCase.Lower),
            ("DY", DatePatternField.DayAbbr, NameCase.Upper),
            ("Dy", DatePatternField.DayAbbr, NameCase.Capitalized),
            ("dy", DatePatternField.DayAbbr, NameCase.Lower),
            ("AM", DatePatternField.Meridian, NameCase.Upper),
            ("PM", DatePatternField.Meridian, NameCase.Upper),
            ("am", DatePatternField.Meridian, NameCase.Lower),
            ("pm", DatePatternField.Meridian, NameCase.Lower),
            ("A.M.", DatePatternField.MeridianWithPeriods, NameCase.Upper),
            ("P.M.", DatePatternField.MeridianWithPeriods, NameCase.Upper),
            ("a.m.", DatePatternField.MeridianWithPeriods, NameCase.Lower),
            ("p.m.", DatePatternField.MeridianWithPeriods, NameCase.Lower),
            ("AD", DatePatternField.Era, NameCase.Upper),
            ("BC", DatePatternField.Era, NameCase.Upper),
            ("ad", DatePatternField.Era, NameCase.Lower),
            ("bc", DatePatternField.Era, NameCase.Lower),
            ("A.D.", DatePatternField.EraWithPeriods, NameCase.Upper),
            ("B.C.", DatePatternField.EraWithPeriods, NameCase.Upper),
            ("a.d.", DatePatternField.EraWithPeriods, NameCase.Lower),
            ("b.c.", DatePatternField.EraWithPeriods, NameCase.Lower),
            ("RM", DatePatternField.RomanMonth, NameCase.Upper),
            ("rm", DatePatternField.RomanMonth, NameCase.Lower),
            ("TZ", DatePatternField.TimeZone, NameCase.Upper),
            ("tz", DatePatternField.TimeZone, NameCase.Lower),
            ("TZH", DatePatternField.OffsetHours, NameCase.Upper),
            ("tzh", DatePatternField.OffsetHours, NameCase.Lower),
            ("TZM", DatePatternField.OffsetMinutes, NameCase.Upper),
            ("tzm", DatePatternField.OffsetMinutes, NameCase.Lower),
            ("OF", DatePatternField.Offset, NameCase.Upper),
            ("of", DatePatternField.Offset, NameCase.Lower),
            ("FX", DatePatternField.FixedFormat, NameCase.Upper),
            ("fx", DatePatternField.FixedFormat, NameCase.Lower),
        ];

        (string, DatePatternField)[] numeric =
        [
            ("Y,YYY", DatePatternField.YearWithComma),
            ("IYYY", DatePatternField.IsoYear),
            ("YYYY", DatePatternField.Year),
            ("IDDD", DatePatternField.IsoDayOfYear),
            ("YYY", DatePatternField.YearLast3),
            ("IYY", DatePatternField.IsoYearLast3),
            ("YY", DatePatternField.YearLast2),
            ("IY", DatePatternField.IsoYearLast2),
            ("Y", DatePatternField.YearLast1),
            ("I", DatePatternField.IsoYearLast1),
            ("CC", DatePatternField.Century),
            ("J", DatePatternField.JulianDay),
            ("HH24", DatePatternField.Hour24),
            ("HH12", DatePatternField.Hour12),
            ("HH", DatePatternField.Hour12),
            ("MI", DatePatternField.Minute),
            ("MM", DatePatternField.Month),
            ("MS", DatePatternField.Millisecond),
            ("SSSSS", DatePatternField.SecondsOfDay),
            ("SSSS", DatePatternField.SecondsOfDay),
            ("SS", DatePatternField.Second),
            ("US", DatePatternField.Microsecond),
            ("FF1", DatePatternField.Fraction),
            ("FF2", DatePatternField.Fraction),
            ("FF3", DatePatternField.Fraction),
            ("FF4", DatePatternField.Fraction),
            ("FF5", DatePatternField.Fraction),
            ("FF6", DatePatternField.Fraction),
            ("DDD", DatePatternField.DayOfYear),
            ("DD", DatePatternField.Day),
            ("D", DatePatternField.DayOfWeekSunday1),
            ("ID", DatePatternField.IsoDayOfWeek),
            ("IW", DatePatternField.IsoWeek),
            ("WW", DatePatternField.WeekFromJanuary1),
            ("W", DatePatternField.WeekOfMonth),
            ("Q", DatePatternField.Quarter),
        ];

        foreach ((string text, DatePatternField field) in numeric)
        {
            keywords.Add((text, field, NameCase.Upper));
            keywords.Add((text.ToLowerInvariant(), field, NameCase.Lower));
        }

        // Longest first; the sort is stable, so equal lengths keep the order above.
        return keywords.OrderByDescending(k => k.Text.Length).ToArray();
    }

    private CamusDBException ParseError(string calledName, string text, string reason)
        => new(
            CamusDBErrorCodes.InvalidInput,
            $"Function '{calledName}' could not parse '{text}' with pattern '{Text}': {reason}");

    private static CamusDBException InvalidPattern(string calledName, string pattern, string reason)
        => new(
            CamusDBErrorCodes.InvalidInput,
            $"Function '{calledName}' could not use pattern '{pattern}': {reason}");

    /// <summary>The printed case of a name, a meridian or a time zone field. The value indexes the arrays from <see cref="CaseForms"/>.</summary>
    private enum NameCase : byte
    {
        Upper = 0,
        Capitalized = 1,
        Lower = 2,
    }

    /// <summary>
    /// One compiled element of a pattern. <see cref="Source"/> is the spelling in the pattern
    /// (<c>MM</c>, <c>%m</c>), which error messages quote. <see cref="Fill"/> is false for a field
    /// under <c>FM</c>, for a full month or day name under <c>TM</c>, and for the MySQL fields that do
    /// not pad (<c>%c</c>, <c>%e</c>, <c>%M</c>, <c>%W</c>). <see cref="Width"/> is the digit count of
    /// <c>FF1</c>-<c>FF6</c> and 0 for other fields. <see cref="Fixed"/> is true after <c>FX</c>.
    /// </summary>
    private readonly record struct Token(
        DatePatternField Field,
        string Source,
        bool Fill,
        NameCase Case,
        string? Literal,
        int Width = 0,
        bool Fixed = false)
    {
        public static Token ForLiteral(string text) => new(DatePatternField.Literal, text, false, NameCase.Upper, text);

        public static Token ForSpaces(string text, bool fixedFormat) => new(DatePatternField.Spaces, text, false, NameCase.Upper, text, Fixed: fixedFormat);
    }

    /// <summary>
    /// The values read from the text, each -1 until a field sets it. A second field that sets the same
    /// value must agree with the first.
    /// </summary>
    /// <remarks>
    /// <para><see cref="YearDigits"/> is the widest year field read (4 for <c>YYYY</c>, <c>Y,YYY</c> and
    /// <c>J</c>), and <see cref="YearShort"/> holds the digits of a shorter one as written. <c>CC</c>
    /// needs both, because it changes how a short year reads. The ISO year has the same pair.</para>
    /// <para>The fraction fields (<c>MS</c>, <c>US</c>, <c>FF1</c>-<c>FF6</c>) share one value. Each
    /// names the same fraction to its own number of digits, so each must agree with the others to the
    /// digits they share, and the field with the most digits gives the value.</para>
    /// </remarks>
    private struct Fields
    {
        public int Year;
        public int YearDigits;
        public int YearShort;
        public int IsoYear;
        public int IsoYearDigits;
        public int IsoYearShort;
        public int Century;
        public int Month;
        public int Day;
        public int DayOfYear;
        public int IsoDayOfYear;
        public int DayOfWeek;
        public int IsoWeek;
        public int WeekFromJanuary1;
        public int WeekOfMonth;
        public int MondayWeek;
        public int Quarter;
        public int Hour12;
        public int Hour24;
        public int Minute;
        public int Second;
        public int SecondsOfDay;
        public int FractionMicroseconds;
        public int FractionDigits;
        public int Meridian;

        public string? CenturySource;
        public string? DayOfYearSource;
        public string? IsoDayOfYearSource;
        public string? DayOfWeekSource;
        public string? IsoWeekSource;
        public string? WeekFromJanuary1Source;
        public string? WeekOfMonthSource;
        public string? MondayWeekSource;
        public string? QuarterSource;
        public string? SecondsOfDaySource;
        public string? FractionSource;
        public string? MeridianSource;

        public static Fields Empty => new()
        {
            Year = -1,
            IsoYear = -1,
            Century = -1,
            Month = -1,
            Day = -1,
            DayOfYear = -1,
            IsoDayOfYear = -1,
            DayOfWeek = -1,
            IsoWeek = -1,
            WeekFromJanuary1 = -1,
            WeekOfMonth = -1,
            MondayWeek = -1,
            Quarter = -1,
            Hour12 = -1,
            Hour24 = -1,
            Minute = -1,
            Second = -1,
            SecondsOfDay = -1,
            Meridian = -1,
        };

        public void SetYear(DatePattern pattern, string calledName, string text, Token token, int year, int digits, int written)
        {
            pattern.Set(ref Year, year, calledName, text, token);
            YearDigits = Math.Max(YearDigits, digits);

            if (digits < 4)
                YearShort = written;
        }

        public void SetIsoYear(DatePattern pattern, string calledName, string text, Token token, int year, int digits, int written)
        {
            pattern.Set(ref IsoYear, year, calledName, text, token);
            IsoYearDigits = Math.Max(IsoYearDigits, digits);

            if (digits < 4)
                IsoYearShort = written;
        }

        /// <summary>
        /// Sets the fraction from a field that reads <paramref name="digits"/> digits. MS and US name the
        /// whole fraction (to_char prints 020 and 020000 for 20 ms), so they must agree. PostgreSQL adds
        /// them instead, which does not read back what to_char printed.
        /// </summary>
        public void SetFraction(DatePattern pattern, string calledName, string text, Token token, int value, int digits)
        {
            int microseconds = value * PowersOf10[6 - digits];

            if (FractionDigits > 0)
            {
                int scale = PowersOf10[6 - Math.Min(digits, FractionDigits)];

                if (microseconds / scale != FractionMicroseconds / scale)
                {
                    throw pattern.ParseError(
                        calledName,
                        text,
                        $"'{token.Source}' gives the fraction .{FractionText(microseconds, digits)}, which conflicts with " +
                        $"'{FractionSource}', which gives .{FractionText(FractionMicroseconds, FractionDigits)}");
                }

                if (digits <= FractionDigits)
                    return;
            }

            FractionMicroseconds = microseconds;
            FractionDigits = digits;
            FractionSource = token.Source;
        }

        private static string FractionText(int microseconds, int digits)
            => (microseconds / PowersOf10[6 - digits]).ToString(CultureInfo.InvariantCulture).PadLeft(digits, '0');

        public void SetDayOfWeek(DatePattern pattern, string calledName, string text, Token token, int dayOfWeek)
        {
            pattern.Set(ref DayOfWeek, dayOfWeek, calledName, text, token);
            DayOfWeekSource ??= token.Source;
        }
    }
}

/// <summary>The fields a <see cref="DatePattern"/> token can print and read.</summary>
internal enum DatePatternField : byte
{
    /// <summary>Text printed and matched exactly: plain characters, quoted text, and <c>%%</c>.</summary>
    Literal,

    /// <summary>A run of spaces. It prints as written and matches one or more spaces.</summary>
    Spaces,

    Year,
    YearLast3,
    YearLast2,
    YearLast1,

    /// <summary>PostgreSQL <c>Y,YYY</c>: the year with a comma after the thousands digit (<c>2,026</c>).</summary>
    YearWithComma,

    /// <summary>PostgreSQL <c>CC</c>: the century. Century 21 is the years 2001-2100.</summary>
    Century,

    IsoYear,
    IsoYearLast3,
    IsoYearLast2,
    IsoYearLast1,

    /// <summary>PostgreSQL <c>J</c>: the Julian day number, unpadded. January 1, 2000 is 2451545.</summary>
    JulianDay,

    Month,

    /// <summary>PostgreSQL <c>RM</c>: the month in Roman numerals, I-XII, padded with blanks to 4 characters.</summary>
    RomanMonth,

    MonthName,
    MonthAbbr,
    Day,
    DayOfYear,

    /// <summary>PostgreSQL <c>IDDD</c>: the day of the ISO year, 001-371. Day 1 is the Monday of ISO week 1.</summary>
    IsoDayOfYear,

    /// <summary>1 = Sunday to 7 = Saturday (PostgreSQL <c>D</c>).</summary>
    DayOfWeekSunday1,

    /// <summary>1 = Monday to 7 = Sunday (PostgreSQL <c>ID</c>).</summary>
    IsoDayOfWeek,

    DayName,
    DayAbbr,

    /// <summary>PostgreSQL <c>WW</c>: week 1 is January 1-7.</summary>
    WeekFromJanuary1,

    /// <summary>PostgreSQL <c>W</c>: the week of the month, 1-5. Week 1 is days 1-7.</summary>
    WeekOfMonth,

    IsoWeek,

    /// <summary>MySQL <c>%u</c>: Monday weeks, 0-53.</summary>
    MondayWeek,

    Quarter,
    Hour12,
    Hour24,
    Minute,
    Second,

    /// <summary>PostgreSQL <c>SSSS</c> and <c>SSSSS</c>: seconds past midnight, 0-86399, unpadded.</summary>
    SecondsOfDay,

    /// <summary>The fraction of the second in milliseconds, 000-999.</summary>
    Millisecond,

    /// <summary>The fraction of the second in microseconds, 000000-999999.</summary>
    Microsecond,

    /// <summary>
    /// PostgreSQL <c>FF1</c>-<c>FF6</c>: the first 1-6 digits of the fraction of the second, cut and
    /// not rounded. The token's width holds the digit count.
    /// </summary>
    Fraction,

    Meridian,

    /// <summary>PostgreSQL <c>A.M.</c> and <c>P.M.</c>: the meridian with periods.</summary>
    MeridianWithPeriods,

    /// <summary>
    /// PostgreSQL <c>AD</c> and <c>BC</c>: the era. Either spelling prints the era of the date, and every
    /// CamusDB year is AD, so it always prints <c>AD</c>, as PostgreSQL does for those years.
    /// </summary>
    Era,

    /// <summary>PostgreSQL <c>A.D.</c> and <c>B.C.</c>: the era with periods.</summary>
    EraWithPeriods,

    TimeZone,
    Offset,

    /// <summary>PostgreSQL <c>TZH</c>: the sign and two hour digits of the offset, <c>+00</c> for UTC.</summary>
    OffsetHours,

    /// <summary>PostgreSQL <c>TZM</c>: the two minute digits of the offset.</summary>
    OffsetMinutes,

    /// <summary>
    /// PostgreSQL <c>FX</c>, in the keyword table only. The compiler turns it into the fixed-format mode
    /// of the tokens after it and adds no token for it, so formatting and parsing never see it.
    /// </summary>
    FixedFormat,
}
