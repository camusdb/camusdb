/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Globalization;

namespace CamusDB.Core.CommandsExecutor.Controllers.Functions;

/// <summary>
/// The fields of date or datetime text, read by one scan of this grammar:
/// <code>
/// yyyy-MM-dd [ ('T' | ' ') HH:mm [ :ss [ .f{1,7} ] ] [ zone ] ]
/// zone = 'Z' | 'GMT' | ('+' | '-') HH [ [:]mm ]
/// </code>
/// The square brackets mark optional parts, and the spaces between the parts are not in the text. The
/// space separator, the time without seconds and the hour-only offset are the forms PostgreSQL prints
/// and dumps. 'Z' and 'GMT' match in any letter case, and the offset hour can have one digit. Text with
/// no zone is UTC.
///
/// <para><see cref="TryRead"/> checks the form only. <see cref="OutOfRangeReason"/> and
/// <see cref="TryGetUtcTicks"/> check the values, so an error message can tell text with the wrong form
/// from text with a field out of range, such as '2026-02-30'.</para>
///
/// <para>The result depends on the text only. It does not use the date parse of the framework, whose
/// rules change between versions: from .NET 11 it reads hour 24 as midnight of the next day. Two nodes
/// on different runtimes must store the same value for the same text.</para>
/// </summary>
internal readonly struct TemporalTextFields
{
    private const int DateLength = 10;

    private const int MaxFractionDigits = 7;

    /// <summary>The largest offset, 14 hours, as in <see cref="DateTimeOffset"/>.</summary>
    private const int MaxOffsetMinutes = 14 * 60;

    private readonly int year;
    private readonly int month;
    private readonly int day;
    private readonly int hour;
    private readonly int minute;
    private readonly int second;
    private readonly int fractionTicks;
    private readonly int offsetMinutes;

    /// <summary>True when the text has a time after the date. A date value does not accept one.</summary>
    public bool HasTime { get; }

    private TemporalTextFields(int year, int month, int day)
    {
        this.year = year;
        this.month = month;
        this.day = day;
    }

    private TemporalTextFields(
        int year, int month, int day, int hour, int minute, int second, int fractionTicks, int offsetMinutes)
        : this(year, month, day)
    {
        this.hour = hour;
        this.minute = minute;
        this.second = second;
        this.fractionTicks = fractionTicks;
        this.offsetMinutes = offsetMinutes;
        HasTime = true;
    }

    /// <summary>
    /// Reads <paramref name="text"/>. Returns false when the text does not have the form of the grammar,
    /// or its offset is not a valid one. The year, month, day, hour, minute and second can still be out
    /// of range when it returns true.
    /// </summary>
    public static bool TryRead(ReadOnlySpan<char> text, out TemporalTextFields fields)
    {
        fields = default;

        if (!TryReadDigits(text, 0, 4, out int year) || !HasCharAt(text, 4, '-')
            || !TryReadDigits(text, 5, 2, out int month) || !HasCharAt(text, 7, '-')
            || !TryReadDigits(text, 8, 2, out int day))
            return false;

        if (text.Length == DateLength)
        {
            fields = new TemporalTextFields(year, month, day);
            return true;
        }

        if (text[DateLength] is not ('T' or ' ')
            || !TryReadDigits(text, 11, 2, out int hour) || !HasCharAt(text, 13, ':')
            || !TryReadDigits(text, 14, 2, out int minute))
            return false;

        int position = 16;
        int second = 0;
        int fractionTicks = 0;

        if (HasCharAt(text, position, ':'))
        {
            if (!TryReadDigits(text, position + 1, 2, out second))
                return false;

            position += 3;

            if (HasCharAt(text, position, '.') && !TryReadFraction(text, ref position, out fractionTicks))
                return false;
        }

        if (!TryReadZone(text[position..], out int offsetMinutes))
            return false;

        fields = new TemporalTextFields(year, month, day, hour, minute, second, fractionTicks, offsetMinutes);
        return true;
    }

    /// <summary>
    /// The UTC ticks of the instant, or of midnight UTC for text with no time. Returns false when
    /// <see cref="OutOfRangeReason"/> has a reason.
    /// </summary>
    public bool TryGetUtcTicks(out long ticks)
    {
        ticks = 0;

        if (year < 1 || month is < 1 or > 12 || day < 1 || day > DateTime.DaysInMonth(year, month)
            || hour > 23 || minute > 59 || second > 59)
            return false;

        long utc = new DateTime(year, month, day, hour, minute, second, DateTimeKind.Utc).Ticks
                   + fractionTicks
                   - offsetMinutes * TimeSpan.TicksPerMinute;

        if (utc < DateTime.MinValue.Ticks || utc > DateTime.MaxValue.Ticks)
            return false;

        ticks = utc;
        return true;
    }

    /// <summary>
    /// Names the first field that is out of range, for an error message, or returns null when the text
    /// gives a value. When each field is in range by itself, the offset is what moves the instant
    /// outside the years a datetime can hold.
    /// </summary>
    public string? OutOfRangeReason()
    {
        if (year < 1)
            return string.Create(CultureInfo.InvariantCulture, $"year {year} is outside the years 1-9999");

        if (month is < 1 or > 12)
            return string.Create(CultureInfo.InvariantCulture, $"month {month} is out of range (1-12)");

        int daysInMonth = DateTime.DaysInMonth(year, month);
        if (day < 1 || day > daysInMonth)
        {
            string monthName = CultureInfo.InvariantCulture.DateTimeFormat.GetMonthName(month);
            return string.Create(CultureInfo.InvariantCulture,
                $"day {day} is out of range for {monthName} {year}, which has {daysInMonth} days");
        }

        if (hour > 23)
            return string.Create(CultureInfo.InvariantCulture, $"hour {hour} is out of range (0-23)");

        if (minute > 59)
            return string.Create(CultureInfo.InvariantCulture, $"minute {minute} is out of range (0-59)");

        if (second > 59)
            return string.Create(CultureInfo.InvariantCulture, $"second {second} is out of range (0-59)");

        return TryGetUtcTicks(out _) ? null : "the time zone offset moves the value outside the years 1-9999 in UTC";
    }

    /// <summary>
    /// Reads '.' and one to seven digits at <paramref name="position"/> as ticks, and moves the position
    /// past them. A datetime holds seven fraction digits, so more digits are refused, not rounded.
    /// </summary>
    private static bool TryReadFraction(ReadOnlySpan<char> text, ref int position, out int ticks)
    {
        ticks = 0;
        position++;

        int digits = 0;
        while (position < text.Length && char.IsAsciiDigit(text[position]))
        {
            if (++digits > MaxFractionDigits)
                return false;

            ticks = ticks * 10 + (text[position++] - '0');
        }

        for (int i = digits; i < MaxFractionDigits; i++)
            ticks *= 10;

        return digits > 0;
    }

    /// <summary>
    /// Reads the whole of <paramref name="zone"/> as the zone, in minutes east of UTC. An empty zone is
    /// UTC.
    /// </summary>
    private static bool TryReadZone(ReadOnlySpan<char> zone, out int offsetMinutes)
    {
        offsetMinutes = 0;

        if (zone.IsEmpty || zone.Equals("Z", StringComparison.OrdinalIgnoreCase)
            || zone.Equals("GMT", StringComparison.OrdinalIgnoreCase))
            return true;

        if (zone[0] is not ('+' or '-'))
            return false;

        int hourDigits = zone.Length > 2 && char.IsAsciiDigit(zone[2]) ? 2 : 1;
        if (!TryReadDigits(zone, 1, hourDigits, out int hours))
            return false;

        int minutes = 0;
        ReadOnlySpan<char> rest = zone[(1 + hourDigits)..];
        if (!rest.IsEmpty)
        {
            if (rest[0] == ':')
                rest = rest[1..];

            if (rest.Length != 2 || !TryReadDigits(rest, 0, 2, out minutes) || minutes > 59)
                return false;
        }

        int total = hours * 60 + minutes;
        if (total > MaxOffsetMinutes)
            return false;

        offsetMinutes = zone[0] == '-' ? -total : total;
        return true;
    }

    private static bool HasCharAt(ReadOnlySpan<char> text, int position, char expected)
        => position < text.Length && text[position] == expected;

    /// <summary>Reads exactly <paramref name="length"/> ASCII digits at <paramref name="start"/>.</summary>
    private static bool TryReadDigits(ReadOnlySpan<char> text, int start, int length, out int value)
    {
        value = 0;

        if (text.Length < start + length)
            return false;

        for (int i = start; i < start + length; i++)
        {
            if (!char.IsAsciiDigit(text[i]))
                return false;

            value = value * 10 + (text[i] - '0');
        }

        return true;
    }
}
