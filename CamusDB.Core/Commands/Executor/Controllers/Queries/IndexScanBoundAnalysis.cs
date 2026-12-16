
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Predicates;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Determines whether an index scan's key bounds make a column-vs-constant predicate redundant.
/// </summary>
internal static class IndexScanBoundAnalysis
{
    private readonly struct ColumnScanBounds
    {
        public ColumnValue? Lower { get; init; }

        public bool LowerInclusive { get; init; }

        public ColumnValue? Upper { get; init; }

        public bool UpperInclusive { get; init; }
    }

    internal static bool IsComparisonAbsorbedByScan(
        AnalyzedComparison comparison,
        QueryPlanStep? scanStep,
        TableDescriptor table)
    {
        if (scanStep is null || scanStep.Value.Index is null)
            return false;

        if (IsEqualityOnEqualityPrefix(comparison, scanStep.Value))
            return true;

        ColumnScanBounds? bounds = GetColumnScanBounds(scanStep.Value, table, comparison.ColumnName);
        if (bounds is null)
            return false;

        return IsComparisonAbsorbed(comparison, bounds.Value);
    }

    /// <summary>
    /// An equality on a key column the step fixes by equality
    /// (<see cref="QueryPlanStep.EqualityPrefixLength"/>) is absorbed for every column type, with no
    /// arithmetic on the bounds: the seek returns only rows whose column holds the bound value. The
    /// half-open <c>[v, next(v))</c> form has no value between its ends, and the inclusive
    /// <c>[v, v]</c> form is trimmed to <c>key == v</c> by the scan's decoded-key filter (see
    /// <see cref="IndexScanSelector.EqualitySeekUpperBound"/>). The per-type bound analysis below
    /// has no arm for uuid, date, datetime, bytes or NUMERIC, so without this rule an equality on
    /// such a column stays in the residual filter and is evaluated again on every row.
    /// A second equality on the same column with another constant is not absorbed: the seek used
    /// the other value, and the residual filter must keep this one so the conjunction returns no rows.
    /// <c>IS NULL</c> follows the same rule with the NULL key as its value.
    /// </summary>
    private static bool IsEqualityOnEqualityPrefix(AnalyzedComparison comparison, in QueryPlanStep step)
    {
        if (step.Type != QueryPlanStepType.RangeScanFromIndex
            || step.EqualityPrefixLength == 0
            || (comparison.Operator != "=" && !comparison.IsNullTest)
            || step.FromBound is null)
        {
            return false;
        }

        int columnIndex = Array.FindIndex(step.Index!.Columns,
            c => string.Equals(c, comparison.ColumnName, StringComparison.OrdinalIgnoreCase));
        if (columnIndex < 0 || columnIndex >= step.EqualityPrefixLength || columnIndex >= step.FromBound.Values.Length)
            return false;

        ColumnValue bound = step.FromBound.Values[columnIndex];
        return bound.Type == comparison.Constant.Type && bound.CompareTo(comparison.Constant) == 0;
    }

    private static ColumnScanBounds? GetColumnScanBounds(
        QueryPlanStep scanStep,
        TableDescriptor table,
        string columnName)
    {
        TableIndexSchema index = scanStep.Index!;
        // Case-insensitive to match index-column matching everywhere else: a differently-cased
        // predicate column (WHERE NAME = …) selected the index but would otherwise never have
        // its predicate absorbed, leaving a redundant residual filter on every row.
        int columnIndex = Array.FindIndex(index.Columns,
            c => string.Equals(c, columnName, StringComparison.OrdinalIgnoreCase));
        if (columnIndex < 0)
            return null;

        switch (scanStep.Type)
        {
            case QueryPlanStepType.QueryFromIndex:
            {
                CompositeColumnValue? lookupKey = scanStep.LookupKey;
                if (lookupKey is null && scanStep.ColumnValue is ColumnValue singleValue)
                    lookupKey = new CompositeColumnValue(new[] { singleValue });

                if (lookupKey is null || columnIndex >= lookupKey.Values.Length)
                    return null;

                ColumnValue point = lookupKey.Values[columnIndex];
                return new ColumnScanBounds
                {
                    Lower = point,
                    LowerInclusive = true,
                    Upper = point,
                    UpperInclusive = true,
                };
            }

            case QueryPlanStepType.RangeScanFromIndex:
            {
                ColumnValue? lower = GetBoundComponent(scanStep.FromBound, columnIndex);
                ColumnValue? upper = GetBoundComponent(scanStep.ToBound, columnIndex);

                if (lower is null && upper is null)
                    return null;

                int fromBoundLength = scanStep.FromBound?.Values.Length ?? 0;
                int toBoundLength = scanStep.ToBound?.Values.Length ?? 0;

                // A composite bound's exclusivity applies only to its *terminal* component:
                // a scan bounded above by < (5,10) still contains rows with a = 5 (e.g.
                // (5,9)), so for every non-terminal component the effective per-column bound
                // is inclusive on both sides. Treating a non-terminal upper component as
                // exclusive would wrongly absorb predicates like "a < 5" (computed max = 4)
                // and return rows for an unsatisfiable conjunction such as a = 5 AND a < 5.
                bool lowerInclusive = columnIndex < fromBoundLength - 1 || scanStep.FromInclusive;
                bool upperInclusive = columnIndex < toBoundLength - 1 || scanStep.ToInclusive;

                // The bounds are in the key order of the index. A descending column holds its high
                // value in the start bound and its low value in the end bound, so the value range of
                // the column swaps them back.
                if (index.DirectionAt(columnIndex) == OrderType.Descending)
                {
                    (lower, upper) = (upper, lower);
                    (lowerInclusive, upperInclusive) = (upperInclusive, lowerInclusive);
                }

                return new ColumnScanBounds
                {
                    Lower = lower,
                    LowerInclusive = lowerInclusive,
                    Upper = upper,
                    UpperInclusive = upperInclusive,
                };
            }

            default:
                return null;
        }
    }

    private static ColumnValue? GetBoundComponent(CompositeColumnValue? bound, int columnIndex)
    {
        if (bound is null || bound.Values.Length <= columnIndex)
            return null;

        return bound.Values[columnIndex];
    }

    private static bool IsComparisonAbsorbed(AnalyzedComparison comparison, ColumnScanBounds bounds)
    {
        // A scan of the NULL key returns rows that satisfy no comparison with a value. The per-type
        // ranges below would read the NULL bound as an open side and absorb a comparison that every
        // value satisfies, such as a >= with the smallest value of the type.
        if (bounds.Lower?.Type == ColumnType.Null || bounds.Upper?.Type == ColumnType.Null)
            return false;

        return comparison.Constant.Type switch
        {
            ColumnType.Integer64 => IsIntegerComparisonAbsorbed(comparison, bounds),
            ColumnType.Bool => IsBoolComparisonAbsorbed(comparison, bounds),
            ColumnType.Float64 => IsFloatComparisonAbsorbed(comparison, bounds),
            ColumnType.String or ColumnType.Id => IsPointComparisonAbsorbed(comparison, bounds),
            _ => false,
        };
    }

    private static bool IsIntegerComparisonAbsorbed(AnalyzedComparison comparison, ColumnScanBounds bounds)
    {
        if (!TryGetIntegerRange(bounds, out long min, out long max))
            return false;

        long constant = comparison.Constant.LongValue;

        return comparison.Operator switch
        {
            "=" => min == max && min == constant,
            ">=" => min >= constant,
            ">" => min > constant,
            "<=" => max <= constant,
            "<" => max < constant,
            "!=" => constant < min || constant > max,
            _ => false,
        };
    }

    private static bool IsBoolComparisonAbsorbed(AnalyzedComparison comparison, ColumnScanBounds bounds)
    {
        if (!TryGetBoolRange(bounds, out int min, out int max))
            return false;

        int constant = comparison.Constant.BoolValue ? 1 : 0;

        return comparison.Operator switch
        {
            "=" => min == max && min == constant,
            ">=" => min >= constant,
            ">" => min > constant,
            "<=" => max <= constant,
            "<" => max < constant,
            "!=" => constant < min || constant > max,
            _ => false,
        };
    }

    private static bool IsFloatComparisonAbsorbed(AnalyzedComparison comparison, ColumnScanBounds bounds)
    {
        if (!TryGetFloatRange(bounds, out double min, out double max))
            return false;

        double constant = comparison.Constant.FloatValue;

        return comparison.Operator switch
        {
            "=" => min == max && min == constant,
            ">=" => min >= constant,
            ">" => min > constant,
            "<=" => max <= constant,
            "<" => max < constant,
            "!=" => constant < min || constant > max,
            _ => false,
        };
    }

    private static bool IsPointComparisonAbsorbed(AnalyzedComparison comparison, ColumnScanBounds bounds)
    {
        if (comparison.Operator != "=")
            return false;

        if (bounds.Lower is null
            || bounds.Upper is null
            || !bounds.LowerInclusive
            || !bounds.UpperInclusive)
            return false;

        // Mixed types occur legitimately: with two equalities on an Id column, one constant may
        // have coerced to Id (driving the point bounds) while an uncoercible literal stayed
        // String. ColumnValue.CompareTo throws on a type mismatch, so treat it as not absorbed —
        // the residual filter then correctly yields zero rows for the unsatisfiable conjunction.
        if (bounds.Lower.Type != bounds.Upper.Type || bounds.Lower.Type != comparison.Constant.Type)
            return false;

        return bounds.Lower.CompareTo(bounds.Upper) == 0
            && bounds.Lower.CompareTo(comparison.Constant) == 0;
    }

    private static bool TryGetIntegerRange(ColumnScanBounds bounds, out long min, out long max)
    {
        min = long.MinValue;
        max = long.MaxValue;

        if (bounds.Lower is { Type: ColumnType.Integer64 } lower)
        {
            min = lower.LongValue;
            if (!bounds.LowerInclusive)
            {
                if (min == long.MaxValue)
                    return false;

                min++;
            }
        }

        if (bounds.Upper is { Type: ColumnType.Integer64 } upper)
        {
            max = upper.LongValue;
            if (!bounds.UpperInclusive)
            {
                if (max == long.MinValue)
                    return false;

                max--;
            }
        }

        return bounds.Lower is not null || bounds.Upper is not null;
    }

    private static bool TryGetFloatRange(ColumnScanBounds bounds, out double min, out double max)
    {
        min = double.NegativeInfinity;
        max = double.PositiveInfinity;

        if (bounds.Lower is { Type: ColumnType.Float64 } lower)
        {
            min = lower.FloatValue;
            if (!bounds.LowerInclusive)
                min = Math.BitIncrement(min);
        }

        if (bounds.Upper is { Type: ColumnType.Float64 } upper)
        {
            max = upper.FloatValue;
            if (!bounds.UpperInclusive)
                max = Math.BitDecrement(max);
        }

        return bounds.Lower is not null || bounds.Upper is not null;
    }

    private static bool TryGetBoolRange(ColumnScanBounds bounds, out int min, out int max)
    {
        min = 0;
        max = 1;

        if (bounds.Lower is { Type: ColumnType.Bool } lower)
        {
            min = lower.BoolValue ? 1 : 0;
            if (!bounds.LowerInclusive)
            {
                if (min == 1)
                    return false;

                min = 1;
            }
        }

        if (bounds.Upper is { Type: ColumnType.Bool } upper)
        {
            max = upper.BoolValue ? 1 : 0;
            if (!bounds.UpperInclusive)
            {
                if (max == 0)
                    return false;

                max = 0;
            }
        }

        return bounds.Lower is not null || bounds.Upper is not null;
    }
}
