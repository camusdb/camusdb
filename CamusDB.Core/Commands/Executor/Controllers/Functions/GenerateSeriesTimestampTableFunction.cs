/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;

namespace CamusDB.Core.CommandsExecutor.Controllers.Functions;

/// <summary>
/// <c>generate_series(start, stop, step)</c> over points in time: the variant that
/// <see cref="GenerateSeriesTableFunction.ForArgumentTypes"/> picks when an argument is a datetime, a
/// date or an interval. It is not in the registry; the registry's <c>generate_series</c> hands calls to
/// it. The results are PostgreSQL's for timestamp arguments, with every value in UTC:
/// <list type="bullet">
/// <item><c>start</c> and <c>stop</c> are datetimes or dates. A date is midnight UTC of its day. The
/// output is datetime in both cases, as PostgreSQL returns a timestamp for a series over dates. Text is
/// read as <c>CAST(text AS datetime)</c> reads it, as PostgreSQL reads an untyped literal.</item>
/// <item><c>step</c> is an interval, and it is required, because PostgreSQL has no two-argument series
/// over timestamps.</item>
/// <item>Each value is the value before it plus the step, by the rules of <c>datetime + interval</c>
/// (<see cref="IntervalMath.AddToTicks"/>): the months first, then the days, then the time. A month step
/// from January 31 therefore clamps to the end of February and stays on that day: 2024-01-31,
/// 2024-02-29, 2024-03-29.</item>
/// <item>The direction is the sign of the step compared with a zero interval, where a month counts as 30
/// days, as in PostgreSQL. A step equal to zero, such as <c>'1 month -30 days'</c>, is an error.</item>
/// <item>A NULL argument gives zero rows.</item>
/// </list>
///
/// <para><b>The range ends the series.</b> When the next value would be before year 1 or after year 9999,
/// the series stops after the current value. <c>stop</c> is inside that range, so the next value would
/// be past <c>stop</c>, and PostgreSQL, whose range is wider, stops there too. A step with months adds
/// its month part first, so a month part that alone leaves the range also ends the series.</para>
///
/// <para><b>A step that comes back.</b> Months and days of opposite signs can return a value to where it
/// was: <c>'1 month -29 days'</c> takes 2024-01-31 to 2024-02-29 and back to 2024-01-31. PostgreSQL then
/// repeats the value without end, and so does this series, until the row limit of the leaf scan stops
/// the read (<see cref="CamusDBOptions.MaxTableFunctionRows"/>).</para>
/// </summary>
internal sealed class GenerateSeriesTimestampTableFunction : TableFunction
{
    public static readonly GenerateSeriesTimestampTableFunction Instance = new();

    public override string Name => GenerateSeriesTableFunction.Instance.Name;

    public override int MinArguments => GenerateSeriesTableFunction.Instance.MinArguments;

    public override int MaxArguments => GenerateSeriesTableFunction.Instance.MaxArguments;

    public override ColumnType OutputType => ColumnType.DateTime;

    public override IEnumerable<ColumnValue> Generate(IReadOnlyList<ColumnValue> arguments)
    {
        // Validate eagerly so a bad argument fails the statement even when nothing pulls a row.
        if (!TryReadArguments(arguments, out long start, out long stop, out IntervalParts step, out int sign))
            return [];

        return Iterate(start, stop, step, sign);
    }

    public override long? CountRows(IReadOnlyList<ColumnValue> arguments)
    {
        try
        {
            if (!TryReadArguments(arguments, out long start, out long stop, out IntervalParts step, out int sign))
                return 0;

            return Count(start, stop, step, sign);
        }
        catch (CamusDBException)
        {
            // The error is raised again, to the caller, when the rows are generated.
            return null;
        }
    }

    /// <summary>
    /// The number of values in the series, or null for a step with months. A month has no fixed length,
    /// so only a walk of the series can count a month step, and the planner does not walk it.
    /// </summary>
    internal static long? Count(long start, long stop, IntervalParts step, int sign)
    {
        if (sign > 0 ? start > stop : start < stop)
            return 0;

        if (step.Months != 0)
            return null;

        // With no months, every step adds the same number of ticks, and that number has the sign of the step.
        return (long)(((Int128)stop - start) / FixedTicks(step) + 1);
    }

    private static IEnumerable<ColumnValue> Iterate(long start, long stop, IntervalParts step, int sign)
    {
        Int128 fixedTicks = step.Months == 0 ? FixedTicks(step) : 0;
        long current = start;

        while (sign > 0 ? current <= stop : current >= stop)
        {
            yield return new ColumnValue(ColumnType.DateTime, current);

            if (!TryStep(current, step, fixedTicks, out current))
                yield break;
        }
    }

    /// <summary>
    /// Adds the step to <paramref name="ticks"/>, or returns false when the result is outside years 1 to
    /// 9999. A step with no months is one fixed number of ticks, added at once, so the days and the time of
    /// a step such as <c>'1 day -23 hours'</c> cannot leave the range one at a time.
    /// </summary>
    private static bool TryStep(long ticks, IntervalParts step, Int128 fixedTicks, out long next)
    {
        if (step.Months != 0)
            return IntervalMath.TryAddToTicks(ticks, step, out next);

        Int128 sum = ticks + fixedTicks;

        if (sum < DateTime.MinValue.Ticks || sum > DateTime.MaxValue.Ticks)
        {
            next = 0;
            return false;
        }

        next = (long)sum;
        return true;
    }

    /// <summary>The ticks of a step with no months: its days of 24 hours plus its microseconds.</summary>
    private static Int128 FixedTicks(IntervalParts step) =>
        (Int128)step.Days * TimeSpan.TicksPerDay + (Int128)step.Micros * TimeSpan.TicksPerMicrosecond;

    /// <summary>
    /// Reads the three operands. Returns false when an argument is NULL, which gives zero rows. A type
    /// error in an argument before the NULL is still raised, as in the integer series.
    /// </summary>
    private static bool TryReadArguments(
        IReadOnlyList<ColumnValue> arguments,
        out long start,
        out long stop,
        out IntervalParts step,
        out int sign)
    {
        start = stop = 0;
        step = IntervalMath.Zero;
        sign = 0;

        if (arguments.Count != 3)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"generate_series over timestamps expects 3 arguments (start, stop and an interval step), got {arguments.Count}");

        for (int i = 0; i < 3; i++)
        {
            ColumnValue argument = arguments[i];

            if (argument.Type == ColumnType.Null)
                return false;

            if (i == 2)
            {
                if (argument.Type != ColumnType.Interval)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"generate_series argument 3 must be an interval when the series is over timestamps, got {argument.Type}");

                continue;
            }

            long ticks = ReadPointInTime(i, argument);

            if (i == 0)
                start = ticks;
            else
                stop = ticks;
        }

        step = arguments[2].IntervalParts;
        sign = IntervalMath.Compare(step, IntervalMath.Zero);

        if (sign == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "generate_series step size cannot equal zero");

        return true;
    }

    /// <summary>The UTC ticks of a start or stop argument: a datetime, a date, or text in a datetime form.</summary>
    private static long ReadPointInTime(int index, ColumnValue argument)
    {
        switch (argument.Type)
        {
            case ColumnType.DateTime or ColumnType.Date:
                return argument.LongValue;

            case ColumnType.String:
                string text = argument.StrValue!;

                if (CastScalarFunctions.TryParseTemporalText(text, ColumnType.DateTime, out ColumnValue parsed))
                    return parsed.LongValue;

                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Function 'generate_series' cannot parse '{text}' as datetime — {CastScalarFunctions.TemporalParseFailure(text, ColumnType.DateTime)}");

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"generate_series argument {index + 1} must be a datetime or a date when the step is an interval, got {argument.Type}");
        }
    }
}
