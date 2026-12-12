/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.Catalogs.Editions;

/// <summary>
/// Reads the duration text of an edition deadline, such as <c>'2h'</c>, <c>'2 hours'</c>,
/// <c>'90 minutes'</c> or <c>'1 day 6 hours'</c>.
///
/// <para>The text is interval text (<see cref="IntervalMath.TryParse"/>), so the unit words are the ones
/// that <c>INTERVAL</c> accepts, and the engine keeps one unit table. A deadline is a fixed length of time,
/// so a month or a year is refused: their length depends on the calendar. A day is 24 hours. Zero, a
/// negative value and a value that does not fit in a <see cref="TimeSpan"/> are refused too.</para>
/// </summary>
internal static class EditionDuration
{
    /// <summary>
    /// Parses <paramref name="text"/>. Returns false with a reason in <paramref name="error"/> for text that
    /// is not a positive, fixed duration.
    /// </summary>
    internal static bool TryParse(string? text, out TimeSpan duration, out string? error)
    {
        duration = default;

        if (string.IsNullOrWhiteSpace(text))
        {
            error = "a duration is required, for example '2 hours'";
            return false;
        }

        if (!IntervalMath.TryParse(text, out IntervalParts parts, out bool outOfRange))
        {
            error = outOfRange
                ? $"the duration '{text}' is out of range"
                : $"'{text}' is not a duration; use a number and a unit, for example '2 hours', '90 minutes' or '1 day'";
            return false;
        }

        if (parts.Months != 0)
        {
            error = $"the duration '{text}' uses months or years, which have no fixed length; use days, hours, minutes or seconds";
            return false;
        }

        long micros;
        try
        {
            micros = checked(parts.Days * IntervalMath.MicrosPerDay + parts.Micros);
        }
        catch (OverflowException)
        {
            error = $"the duration '{text}' is out of range";
            return false;
        }

        if (micros <= 0)
        {
            error = $"the duration '{text}' must be greater than zero";
            return false;
        }

        if (micros > TimeSpan.MaxValue.Ticks / 10)
        {
            error = $"the duration '{text}' is out of range";
            return false;
        }

        duration = TimeSpan.FromTicks(micros * 10);
        error = null;
        return true;
    }

    /// <summary>The same as <see cref="TryParse"/>, but throws <see cref="CamusDBErrorCodes.InvalidInput"/> with the reason.</summary>
    internal static TimeSpan Parse(string? text, string subject)
    {
        if (!TryParse(text, out TimeSpan duration, out string? error))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{subject}: {error}");

        return duration;
    }
}
