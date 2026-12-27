/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;
using CamusDB.Core.Statistics.Models;


namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Per-predicate selectivity estimator using equi-depth histograms and NDV counts from
/// StatisticsManager. Replaces the fixed FilterSelectivity = 0.10 constant in CostEstimator
/// when stats are available.
///
/// Selectivity strategy:
///   1. Run <see cref="PredicateAnalyzer.Analyze"/> to get indexable comparisons and IN-list predicates.
///   2. For each comparison, estimate selectivity using NDV or histogram bucket data.
///   3. Multiply per-column selectivities (column independence assumption).
///   4. Fall back to <see cref="FallbackSelectivity"/> (0.10) when no stats are available.
///
/// An equality reads the share of its value when the statistics list the value as a common one, and
/// the distinct count for the other values. For range predicates the histogram is always used.
///
/// <para><b>Tracing.</b> Every entry point takes an optional <see cref="EstimateTrace"/>. When it
/// is given, each factor the estimate multiplied is recorded as an <see cref="EstimateFactor"/>
/// with its rule (<see cref="EstimateRule"/>) and the inputs the rule read; when it is null, the
/// shipped default, nothing is recorded or allocated. Only <c>EXPLAIN (ANALYZE)</c> passes a
/// trace, and the plan-quality harness reads it to attribute each estimate error to its rule.</para>
/// </summary>
internal static class CardinalityEstimator
{
    internal const double FallbackSelectivity = 0.10;

    /// <summary>
    /// Estimates the overall filter selectivity of <paramref name="predicate"/> using histogram
    /// and NDV statistics from <paramref name="stats"/>: the comparisons and <c>IN</c> lists
    /// (<see cref="EstimatePredicateSelectivity"/>) times each pattern predicate among the residual
    /// conjuncts (<see cref="PatternSelectivity"/>). Any other residual conjunct is not priced.
    /// Falls back to <see cref="FallbackSelectivity"/> when nothing in the predicate can be priced.
    ///
    /// <para><paramref name="parameters"/> are the values of the statement's placeholders and of its
    /// clock calls. The argument is required, so that no caller drops them by accident: a placeholder
    /// with no value is not a constant, and the whole filter then falls back to a tenth of the table,
    /// for a value that holds most of the rows and for one that holds none. Pass null only where no
    /// statement exists.</para>
    /// </summary>
    public static double EstimateFilterSelectivity(
        NodeAst predicate,
        Dictionary<string, ColumnValue>? parameters,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace = null)
    {
        PredicateAnalysis analysis = PredicateAnalyzer.Analyze(predicate, parameters);
        // Estimate over constants in the column's own type, so a Float64 literal on an Integer64
        // column is compared against the histogram in the histogram's domain.
        analysis = PredicateAnalyzer.CoerceConstantsForColumns(analysis, table);

        double sel = 1.0;
        bool priced = false;

        if (analysis.IndexableComparisons.Count > 0 || analysis.InListComparisons.Count > 0)
        {
            sel = EstimatePredicateSelectivity(
                analysis.IndexableComparisons,
                analysis.InListComparisons,
                database, table, stats, trace);
            priced = true;
        }

        sel *= PatternConjunctsSelectivity(analysis.ResidualConjuncts, parameters, database, table, stats, out int unrecognized, trace);
        if (unrecognized < analysis.ResidualConjuncts.Count)
            priced = true;

        if (priced)
            return Clamp(sel);

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.FilterFallback,
            Stage = EstimateStage.Comparison,
            Selectivity = FallbackSelectivity,
            Raw = FallbackSelectivity,
        });
        return FallbackSelectivity;
    }

    /// <summary>
    /// The selectivity of the pattern predicates among <paramref name="residual"/>
    /// (<see cref="PredicateAnalyzer.TryAnalyzePattern"/>), as one product. The patterns on one
    /// column are priced together over the histogram's bucket bounds, a bound counting when it
    /// satisfies every one of them: two patterns on one column are seldom independent
    /// (<c>note LIKE '%(voice)%' AND note LIKE '%(uncredited)%'</c> both hold on the value
    /// <c>(voice) (uncredited)</c>), and the product of their shares would price the pair at a
    /// tenth of its rows. A column with one pattern predicate takes
    /// <see cref="PatternSelectivity"/>, which reads a prefix as a range.
    /// <paramref name="unrecognized"/> counts the residual conjuncts that are not patterns.
    /// </summary>
    internal static double PatternConjunctsSelectivity(
        IReadOnlyList<NodeAst> residual,
        Dictionary<string, ColumnValue>? parameters,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        out int unrecognized,
        EstimateTrace? trace = null)
    {
        unrecognized = 0;
        Dictionary<string, List<AnalyzedPattern>>? byColumn = null;

        foreach (NodeAst conjunct in residual)
        {
            if (!PredicateAnalyzer.TryAnalyzePattern(conjunct, parameters, out AnalyzedPattern? pattern))
            {
                unrecognized++;
                continue;
            }

            byColumn ??= new(StringComparer.OrdinalIgnoreCase);
            string column = StripAliasPrefix(pattern!.ColumnName);
            if (!byColumn.TryGetValue(column, out List<AnalyzedPattern>? group))
                byColumn[column] = group = [];

            group.Add(pattern);
        }

        if (byColumn is null)
            return 1.0;

        double sel = 1.0;
        foreach ((string column, List<AnalyzedPattern> group) in byColumn)
        {
            if (group.Count == 1)
            {
                sel *= PatternSelectivity(group[0], database, table, stats, trace);
                continue;
            }

            ColumnHistogram? hist = stats.GetColumnHistogram(database, table, column);
            if (hist is null || hist.TotalRows <= 0 || hist.Buckets.Count == 0)
            {
                foreach (AnalyzedPattern pattern in group)
                {
                    double value = pattern.Negated ? 1.0 - FallbackSelectivity : FallbackSelectivity;
                    sel *= value;
                    trace?.Factors.Add(new EstimateFactor
                    {
                        Rule = EstimateRule.LikeFallback,
                        Stage = EstimateStage.Pattern,
                        Column = column,
                        Selectivity = value,
                        Raw = FallbackSelectivity,
                        Negated = pattern.Negated,
                    });
                }
                continue;
            }

            double joint = JointPatternFraction(hist, group);
            sel *= joint;
            trace?.Factors.Add(new EstimateFactor
            {
                Rule = EstimateRule.LikeJoint,
                Stage = EstimateStage.Pattern,
                Column = column,
                Selectivity = joint,
                Raw = joint,
                Rows = hist.TotalRows,
                Buckets = hist.Buckets.Count,
                Values = group.Count,
            });
        }

        return Clamp(sel);
    }

    /// <summary>
    /// The share of the rows whose bucket bound satisfies every pattern predicate of
    /// <paramref name="group"/> (a bound satisfies a predicate when one of its patterns matches,
    /// or none does for a negated one); half a bucket when no bound does.
    /// </summary>
    private static double JointPatternFraction(ColumnHistogram hist, List<AnalyzedPattern> group)
    {
        double matched = 0;
        long previous = 0;

        foreach (ColumnHistogramBucket bucket in hist.Buckets)
        {
            long rows = bucket.CumulativeRows - previous;
            previous = bucket.CumulativeRows;

            if (rows <= 0 || bucket.UpperBound is not { Type: ColumnType.String, StrValue: { } text })
                continue;

            bool all = true;
            foreach (AnalyzedPattern predicate in group)
            {
                bool any = false;
                foreach (string pattern in predicate.Patterns)
                {
                    if (LikeMatcher.MatchesForEstimate(text, pattern, predicate.IgnoreCase))
                    {
                        any = true;
                        break;
                    }
                }

                if (any == predicate.Negated)
                {
                    all = false;
                    break;
                }
            }

            if (all)
                matched += rows;
        }

        return Math.Max(matched, hist.TotalRows / (2.0 * hist.Buckets.Count)) / hist.TotalRows;
    }

    /// <summary>
    /// Selectivity of a pattern predicate (<see cref="AnalyzedPattern"/>) from the column's
    /// histogram, where the flat fallback priced every pattern at a tenth of the rows and the join
    /// search then could not tell <c>name LIKE '%An%'</c> from <c>title LIKE 'Kung Fu Panda%'</c>.
    /// A single pattern with a fixed prefix and nothing but a trailing wildcard after it is the
    /// range of the prefix, <c>[prefix, next(prefix))</c>, read like any range; with more literal
    /// text after the prefix (<c>'USA:% 200%'</c>) the range is scaled by the share of the bucket
    /// bounds inside it that match the whole pattern. Any other pattern, and an <c>OR</c> chain of
    /// patterns, is the share of the histogram's bucket bounds that match, each bound weighted by
    /// its bucket's rows: the bounds are the values at every hundredth rank of the sorted column,
    /// a sample that a pattern unrelated to the sort order hits in proportion, and a heavy value
    /// that fills whole buckets weighs in with all of them. No matching bound estimates half a
    /// bucket. A pattern without a wildcard is an equality. <c>ILIKE</c> uses the sample only,
    /// because the histogram's order is case-sensitive. Without a histogram,
    /// <see cref="FallbackSelectivity"/>. <c>NOT</c> takes the complement.
    /// </summary>
    internal static double PatternSelectivity(
        AnalyzedPattern pattern,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace = null)
    {
        string columnName = StripAliasPrefix(pattern.ColumnName);
        ColumnHistogram? hist = stats.GetColumnHistogram(database, table, columnName);

        double sel;
        EstimateRule rule;
        if (hist is null || hist.TotalRows <= 0 || hist.Buckets.Count == 0)
        {
            sel = FallbackSelectivity;
            rule = EstimateRule.LikeFallback;
        }
        else if (pattern.Patterns.Count == 1)
        {
            sel = SinglePatternFraction(hist, stats.GetColumnNdv(database, table, columnName), pattern.Patterns[0], pattern.IgnoreCase, out rule);
        }
        else
        {
            sel = MatchingBoundsFraction(hist, pattern.Patterns, pattern.IgnoreCase);
            rule = EstimateRule.LikeBounds;
        }

        sel = Clamp(sel);
        double result = pattern.Negated ? 1.0 - sel : sel;

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = rule,
            Stage = EstimateStage.Pattern,
            Column = columnName,
            Selectivity = result,
            Raw = sel,
            Negated = pattern.Negated,
            Rows = hist?.TotalRows,
            Buckets = hist?.Buckets.Count,
            Values = pattern.Patterns.Count,
        });

        return result;
    }

    private static double SinglePatternFraction(ColumnHistogram hist, long? ndv, string pattern, bool ignoreCase, out EstimateRule rule)
    {
        // The fixed prefix ends at the first character that is not a plain literal. An escape counts, so
        // a prefix never holds the character after an escape with the escape still in it.
        int wildcard = pattern.AsSpan().IndexOfAny('%', '_', '\\');

        if (wildcard < 0 && !ignoreCase)
        {
            rule = EstimateRule.LikeEquality;
            ScalarBound value = new() { Type = ColumnType.String, StrValue = pattern };
            return EqualitySelectivity(value, hist, ndv, EqualityDistribution(hist, ndv));
        }

        if (wildcard <= 0 || ignoreCase)
        {
            rule = EstimateRule.LikeBounds;
            return MatchingBoundsFraction(hist, [pattern], ignoreCase);
        }

        string prefix = pattern[..wildcard];
        ScalarBound lo = new() { Type = ColumnType.String, StrValue = prefix };
        ScalarBound? hi = PrefixUpperBound(prefix);
        double range = hist.RangeFraction(lo, loInclusive: true, hi, hiInclusive: false);

        if (wildcard == pattern.Length - 1 && pattern[wildcard] == '%')
        {
            rule = EstimateRule.LikePrefix;
            return range;
        }

        rule = EstimateRule.LikePrefixScaled;
        return range * MatchingBoundsShare(hist, pattern, lo, hi);
    }

    /// <summary>
    /// The share of the rows whose bucket bound matches one of <paramref name="patterns"/>; half a
    /// bucket when no bound matches.
    /// </summary>
    private static double MatchingBoundsFraction(ColumnHistogram hist, IReadOnlyList<string> patterns, bool ignoreCase)
    {
        double matched = 0;
        long previous = 0;

        foreach (ColumnHistogramBucket bucket in hist.Buckets)
        {
            long rows = bucket.CumulativeRows - previous;
            previous = bucket.CumulativeRows;

            if (rows <= 0 || bucket.UpperBound is not { Type: ColumnType.String, StrValue: { } text })
                continue;

            foreach (string pattern in patterns)
            {
                if (LikeMatcher.MatchesForEstimate(text, pattern, ignoreCase))
                {
                    matched += rows;
                    break;
                }
            }
        }

        return Math.Max(matched, hist.TotalRows / (2.0 * hist.Buckets.Count)) / hist.TotalRows;
    }

    /// <summary>
    /// Among the bucket bounds inside <c>[lo, hi)</c>, the share of their rows whose bound matches
    /// <paramref name="pattern"/>, at least half a bucket; 1 when no bound lies in the range (the
    /// range is narrower than a bucket, and the range fraction stands alone).
    /// </summary>
    private static double MatchingBoundsShare(ColumnHistogram hist, string pattern, ScalarBound lo, ScalarBound? hi)
    {
        double matched = 0;
        double candidates = 0;
        long previous = 0;

        foreach (ColumnHistogramBucket bucket in hist.Buckets)
        {
            long rows = bucket.CumulativeRows - previous;
            previous = bucket.CumulativeRows;

            if (rows <= 0 || bucket.UpperBound is not { Type: ColumnType.String, StrValue: { } text } bound)
                continue;

            if (bound.CompareTo(lo) < 0 || (hi is not null && bound.CompareTo(hi) >= 0))
                continue;

            candidates += rows;
            if (LikeMatcher.MatchesForEstimate(text, pattern, ignoreCase: false))
                matched += rows;
        }

        if (candidates <= 0)
            return 1.0;

        return Math.Min(1.0, Math.Max(matched, hist.TotalRows / (2.0 * hist.Buckets.Count)) / candidates);
    }

    /// <summary>
    /// The smallest string above every string that starts with <paramref name="prefix"/>, in the
    /// ordinal order of the histogram: the prefix with its last character raised by one. Null when
    /// that character cannot be raised, which leaves the range open above.
    /// </summary>
    private static ScalarBound? PrefixUpperBound(string prefix)
    {
        char last = prefix[^1];
        if (last == char.MaxValue)
            return null;

        return new ScalarBound { Type = ColumnType.String, StrValue = string.Concat(prefix.AsSpan(0, prefix.Length - 1), new string((char)(last + 1), 1)) };
    }

    /// <summary>
    /// Estimates selectivity for a pre-analyzed set of comparisons and IN-list predicates.
    ///
    /// For equality comparisons whose columns form a prefix of a composite index, uses
    /// <c>KeyNdv</c> for that tuple instead of the column-independence product — corrects
    /// the common over-selectivity from correlated columns (e.g. city+zip, tenant+user).
    /// For unindexed correlated columns, column independence is kept (see <see cref="TryApplyCompositeKeyNdv"/>).
    /// </summary>
    public static double EstimatePredicateSelectivity(
        IReadOnlyList<AnalyzedComparison> comparisons,
        IReadOnlyList<AnalyzedInList> inLists,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace = null)
    {
        double sel = 1.0;

        // Try composite-key NDV for correlated equality columns before independence loop.
        HashSet<string>? compositeHandled = TryApplyCompositeKeyNdv(
            comparisons, database, table, stats, ref sel, trace);

        // Group same-column range comparisons to avoid double-counting. A two-sided range
        // "x > lo AND x < hi" is two AnalyzedComparisons on the same column; multiplying
        // their individual selectivities treats them as independent events and under-estimates
        // the intersection. Call EstimateRangeFraction(lo, hi) once instead.
        //
        // Only pairs of a lower bound (>/>=) and an upper bound (</<=) are merged here;
        // single one-sided bounds, equalities, and ≠ comparisons remain in the independence loop.
        HashSet<string>? rangePairHandled = null;

        // Bucket comparisons by column → tightest lower bound and tightest upper bound.
        // "x > 5 AND x > 10" must keep > 10 (the larger lower bound); "x < 20 AND x <= 15"
        // must keep <= 15 (the smaller upper bound). On an equal value the exclusive form is
        // tighter than the inclusive one. Keeping merely the FIRST bound per side would
        // silently widen the range and overestimate cardinality.
        Dictionary<string, (ScalarBound? lo, bool loInc, ScalarBound? hi, bool hiInc)>? rangePairs = null;
        foreach (AnalyzedComparison c in comparisons)
        {
            bool isLo = c.Operator is ">" or ">=";
            bool isHi = c.Operator is "<" or "<=";
            if (!isLo && !isHi) continue;

            // Skip columns already handled by composite-KeyNdv (they are equalities, so
            // this branch is unreachable for them, but guard anyway for clarity).
            if (compositeHandled?.Contains(c.ColumnName) == true) continue;

            rangePairs ??= new(StringComparer.OrdinalIgnoreCase);
            if (!rangePairs.TryGetValue(c.ColumnName, out var pair))
                pair = (null, false, null, false);

            ScalarBound? bound = TryGetBound(c.Constant);
            if (bound is null)
            {
                rangePairs[c.ColumnName] = pair;
                continue;
            }

            bool inclusive = c.Operator is ">=" or "<=";

            if (isLo)
            {
                int cmp = pair.lo is null ? 1 : bound.CompareTo(pair.lo);
                if (cmp > 0 || (cmp == 0 && !inclusive))
                    pair = (bound, inclusive, pair.hi, pair.hiInc);
            }
            else
            {
                int cmp = pair.hi is null ? -1 : bound.CompareTo(pair.hi);
                if (cmp < 0 || (cmp == 0 && !inclusive))
                    pair = (pair.lo, pair.loInc, bound, inclusive);
            }

            rangePairs[c.ColumnName] = pair;
        }

        if (rangePairs is not null)
        {
            foreach (KeyValuePair<string, (ScalarBound? lo, bool loInc, ScalarBound? hi, bool hiInc)> kv in rangePairs)
            {
                // Only merge when BOTH bounds are present — that is the two-sided case.
                // A single one-sided bound is left for the independence loop below.
                if (kv.Value.lo is null || kv.Value.hi is null) continue;

                sel *= EstimateRangeFraction(
                    kv.Value.lo, kv.Value.loInc, kv.Value.hi, kv.Value.hiInc,
                    kv.Key, database, table, stats, trace);
                rangePairHandled ??= new(StringComparer.OrdinalIgnoreCase);
                rangePairHandled.Add(kv.Key);
            }
        }

        foreach (AnalyzedComparison c in comparisons)
        {
            // Skip equality comparisons already priced by the composite KeyNdv path.
            if (c.Operator == "=" && compositeHandled?.Contains(c.ColumnName) == true)
                continue;
            // Skip range comparisons already merged into a two-sided range fraction above.
            if ((c.Operator is ">" or ">=" or "<" or "<=") && rangePairHandled?.Contains(c.ColumnName) == true)
                continue;
            sel *= SingleComparisonSelectivity(c.Operator, c.Constant, c.ColumnName, database, table, stats, trace);
        }

        foreach (AnalyzedInList inList in inLists)
            sel *= InListSelectivity(inList, database, table, stats, trace);

        return Clamp(sel);
    }

    /// <summary>
    /// Finds the longest composite-index prefix that is fully covered by equality comparisons in
    /// <paramref name="comparisons"/>, looks up <c>KeyNdv</c> for that prefix, and multiplies
    /// its selectivity (1 / <c>KeyNdv</c>) into <paramref name="sel"/>.
    ///
    /// Returns the set of column names already priced (so the caller's independence loop can skip
    /// them), or null when no qualifying composite key path was found.
    ///
    /// Known limitation: for correlated columns that are NOT covered by a composite index the
    /// independence assumption is kept, which may over-estimate selectivity.
    /// </summary>
    private static HashSet<string>? TryApplyCompositeKeyNdv(
        IReadOnlyList<AnalyzedComparison> comparisons,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        ref double sel,
        EstimateTrace? trace)
    {
        if (table.Indexes is null) return null;

        // Collect columns that appear as equality predicates — these are the candidates.
        var equalityCols = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (AnalyzedComparison c in comparisons)
            if (c.Operator == "=") equalityCols.Add(c.ColumnName);

        if (equalityCols.Count < 2) return null; // single-column conjuncts get no benefit

        // Find the composite index whose prefix is longest and fully covered by equality cols.
        int bestPrefixLen = 1; // must reach ≥ 2 to apply
        string[]? bestIndexCols = null;

        foreach (KeyValuePair<string, TableIndexSchema> kv in table.Indexes)
        {
            TableIndexSchema idx = kv.Value;
            if (!SchemaElementStateRules.IsReadable(idx)) continue;
            if (idx.Columns is not { Length: >= 2 }) continue; // skip single-column indexes

            int prefixLen = 0;
            foreach (string col in idx.Columns)
            {
                if (!equalityCols.Contains(col)) break;
                prefixLen++;
            }

            if (prefixLen >= 2 && prefixLen > bestPrefixLen)
            {
                bestPrefixLen = prefixLen;
                bestIndexCols = idx.Columns;
            }
        }

        if (bestIndexCols is null) return null;

        string[] prefixCols = bestIndexCols[..bestPrefixLen];
        long? keyNdv = stats.GetKeyNdv(database, table, prefixCols);
        if (keyNdv is not > 0) return null;

        double value = Math.Min(1.0, 1.0 / keyNdv.Value);
        sel *= value;
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.CompositeKeyNdv,
            Stage = EstimateStage.Comparison,
            Column = string.Join(",", prefixCols),
            Selectivity = value,
            Raw = value,
            Ndv = keyNdv,
            Values = prefixCols.Length,
        });
        return new HashSet<string>(prefixCols, StringComparer.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Estimates the fraction of rows satisfying <c>loBound &lt; col &lt;= hiBound</c> using
    /// the equi-depth histogram for <paramref name="columnName"/>. Either bound may be null
    /// (open range). Returns <see cref="FallbackSelectivity"/> when no histogram is available.
    /// </summary>
    public static double EstimateRangeFraction(
        ScalarBound? loBound,
        ScalarBound? hiBound,
        string columnName,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats)
        => EstimateRangeFraction(loBound, loInclusive: false, hiBound, hiInclusive: true,
            columnName, database, table, stats);

    /// <summary>
    /// Inclusivity-aware variant: an inclusive lower bound keeps the equality mass at
    /// <paramref name="loBound"/> and an exclusive upper bound drops the mass at
    /// <paramref name="hiBound"/> (see <see cref="ColumnHistogram.RangeFraction(ScalarBound?, bool, ScalarBound?, bool)"/>).
    /// <paramref name="stage"/> labels the recorded factor with where the range came from: a
    /// filter comparison, or the bounds of an index scan.
    /// </summary>
    public static double EstimateRangeFraction(
        ScalarBound? loBound,
        bool loInclusive,
        ScalarBound? hiBound,
        bool hiInclusive,
        string columnName,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace = null,
        EstimateStage stage = EstimateStage.Comparison)
    {
        columnName = StripAliasPrefix(columnName);
        ColumnHistogram? hist = stats.GetColumnHistogram(database, table, columnName);
        if (hist is null || hist.TotalRows == 0)
        {
            trace?.Factors.Add(new EstimateFactor
            {
                Rule = EstimateRule.RangeFallback,
                Stage = stage,
                Column = columnName,
                Selectivity = FallbackSelectivity,
                Raw = FallbackSelectivity,
            });
            return FallbackSelectivity;
        }

        double value = Clamp(hist.RangeFraction(loBound, loInclusive, hiBound, hiInclusive));
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.RangeHistogram,
            Stage = stage,
            Column = columnName,
            Selectivity = value,
            Raw = value,
            Rows = hist.TotalRows,
            Buckets = hist.Buckets.Count,
        });
        return value;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Join cardinality estimation
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Estimates the output row count of an equi-join using NDV statistics.
    ///   |A ⋈ B| ≈ |A| × |B| / max(NDV_A.key, NDV_B.key)
    ///
    /// FK-aware: when the join key is unique on one side that side contributes ≤1 match per row
    /// on the other side → cardinality ≈ the other side's row count, times the share of the unique
    /// side's table that reaches the join (<see cref="KeptShare"/>): the one match of a row exists
    /// only when a filter of the unique side kept it. Uniqueness is detected
    /// from the table's index descriptors (<see cref="IndexType.Unique"/>; covers both PK and UNIQUE).
    /// A single-column key with a histogram on both sides, unique on neither, uses the value
    /// distributions (<see cref="JoinKeyDistribution"/>), so two columns skewed on the same values
    /// multiply as they do in the data. Falls back to |A| × |B| × <see cref="FallbackSelectivity"/>
    /// when no stats are available.
    /// </summary>
    /// <param name="leftRows">Estimated row count of the left (probe) input, after its filters.</param>
    /// <param name="rightRows">Estimated row count of the right (build/inner) input, after its filter.</param>
    /// <param name="rightKeyColumns">Unqualified join-key column names on the right side.</param>
    /// <param name="rightTable">Right table descriptor (may be null for derived sources).</param>
    /// <param name="leftKeyColumns">Unqualified join-key column names on the left side.</param>
    /// <param name="leftTable">Left table descriptor (may be null for complex left subtrees).</param>
    /// <param name="database">Database descriptor used for stats cache key.</param>
    /// <param name="stats">Statistics manager; may be null when no stats are loaded.</param>
    /// <param name="leftIsJoinResult">
    /// True when the left input is a join and <paramref name="leftTable"/> is the base table that
    /// the left key comes from. A key that is unique in that table is not unique in the join: an
    /// earlier join can repeat each of its rows. The unique-left shortcut then does not apply, and
    /// the key's distinct count (the table row count, for a unique key) enters the NDV formula.
    /// </param>
    /// <param name="trace">Receives the formula, the inputs and the factor of this estimate, or null.</param>
    public static long EstimateJoinCardinality(
        long leftRows,
        long rightRows,
        IReadOnlyList<string> rightKeyColumns,
        TableDescriptor? rightTable,
        IReadOnlyList<string> leftKeyColumns,
        TableDescriptor? leftTable,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        bool leftIsJoinResult = false,
        EstimateTrace? trace = null)
    {
        // A NULL key matches nothing: each side keeps the share of its rows that hold a key.
        double leftKeyed = NonNullFraction(leftTable, leftKeyColumns, database, stats);
        double rightKeyed = NonNullFraction(rightTable, rightKeyColumns, database, stats);

        if (trace is not null)
        {
            trace.RightRows = rightRows;
            trace.LeftKeyed = leftKeyed;
            trace.RightKeyed = rightKeyed;
        }

        // FK-aware: unique key on the right → at most 1 right match per keyed left row, and the
        // match is in the join only when the filter of the right side kept it.
        if (rightTable is not null && rightKeyColumns.Count > 0
            && IsJoinKeyUnique(rightTable, rightKeyColumns))
        {
            double kept = KeptShare(rightRows, rightTable, database, stats);
            long rows = Math.Max(1, (long)(leftRows * leftKeyed * kept));
            if (trace is not null)
            {
                trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.JoinUniqueRight, Stage = EstimateStage.Join, Selectivity = leftKeyed * kept, Raw = kept, Keyed = leftKeyed });
                trace.Complete(EstimateFormula.JoinUniqueRight, leftRows, rows);
            }
            return rows;
        }

        // FK-aware: unique key on the left → at most 1 left match per keyed right row, and the
        // match is in the join only when the filters of the left side kept it.
        if (!leftIsJoinResult && leftTable is not null && leftKeyColumns.Count > 0
            && IsJoinKeyUnique(leftTable, leftKeyColumns))
        {
            double kept = KeptShare(leftRows, leftTable, database, stats);
            long rows = Math.Max(1, (long)(rightRows * rightKeyed * kept));
            if (trace is not null)
            {
                trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.JoinUniqueLeft, Stage = EstimateStage.Join, Selectivity = rightKeyed * kept, Raw = kept, Keyed = rightKeyed });
                trace.Complete(EstimateFormula.JoinUniqueLeft, leftRows, rows);
            }
            return rows;
        }

        // NDV-based: |A ⋈ B| ≈ |A| × |B| / max(NDV_A, NDV_B).
        if (stats is not null)
        {
            long? ndvRight = GetJoinKeyNdv(database, rightTable, rightKeyColumns, stats);
            long? ndvLeft  = leftIsJoinResult
                ? KeyDistinctCount(leftTable, leftKeyColumns, TableRowCount(leftTable, database, stats), database, stats)
                : GetJoinKeyNdv(database, leftTable, leftKeyColumns, stats);

            // Neither key is unique (both shortcuts above failed), so a single-column key on each
            // side with a histogram gets the skew-aware estimate, the same one the join-order
            // search uses, so that EXPLAIN and the search agree on a join of two skewed columns.
            if (ndvLeft is { } left && ndvRight is { } right
                && leftKeyColumns.Count == 1 && rightKeyColumns.Count == 1
                && leftTable is not null && rightTable is not null
                && SkewedDistribution(leftTable, leftKeyColumns[0], left, database, stats) is { } leftDistribution
                && SkewedDistribution(rightTable, rightKeyColumns[0], right, database, stats) is { } rightDistribution
                && JoinKeyDistribution.JoinSelectivity(leftDistribution, rightDistribution) is { } selectivity)
            {
                long rows = Math.Max(1, (long)((double)leftRows * leftKeyed * rightRows * rightKeyed * selectivity));
                if (trace is not null)
                {
                    long skewNdv = Math.Max(left, right);
                    trace.Factors.Add(new EstimateFactor
                    {
                        Rule = EstimateRule.JoinSkewPair,
                        Stage = EstimateStage.Join,
                        Selectivity = selectivity,
                        Raw = selectivity,
                        Textbook = skewNdv > 0 ? 1.0 / skewNdv : 0.0,
                        Keyed = leftKeyed * rightKeyed,
                        Ndv = skewNdv,
                    });
                    trace.Complete(EstimateFormula.JoinProduct, leftRows, rows);
                }
                return rows;
            }

            long maxNdv = Math.Max(ndvLeft ?? 0L, ndvRight ?? 0L);
            if (maxNdv > 0)
            {
                long rows = Math.Max(1, (long)((double)leftRows * leftKeyed * rightRows * rightKeyed / maxNdv));
                if (trace is not null)
                {
                    double raw = 1.0 / maxNdv;
                    trace.Factors.Add(new EstimateFactor
                    {
                        Rule = JoinKeyRule(leftTable, leftKeyColumns, rightTable, rightKeyColumns),
                        Stage = EstimateStage.Join,
                        Selectivity = raw,
                        Raw = raw,
                        Divided = true,
                        Keyed = leftKeyed * rightKeyed,
                        Ndv = maxNdv,
                    });
                    trace.Complete(EstimateFormula.JoinProduct, leftRows, rows);
                }
                return rows;
            }
        }

        // Fallback: fixed selectivity.
        long fallbackRows = Math.Max(1, (long)((double)leftRows * rightRows * FallbackSelectivity));
        if (trace is not null)
        {
            // The fallback formula multiplies no non-null share.
            trace.LeftKeyed = 1.0;
            trace.RightKeyed = 1.0;
            trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.JoinFallback, Stage = EstimateStage.Join, Selectivity = FallbackSelectivity, Raw = FallbackSelectivity });
            trace.Complete(EstimateFormula.JoinProduct, leftRows, fallbackRows);
        }
        return fallbackRows;
    }

    /// <summary>
    /// The share of the rows of <paramref name="table"/> that a join input of <paramref name="rows"/>
    /// rows holds, when the input reads that one table: its filters, its index bounds and a LIMIT
    /// keep this share. A row of the other join input finds its one match in a unique key of the
    /// table with this probability, which is the estimate
    /// <c>otherRows × rows / tableRows</c> the join-order search gives a unique side. 1 when the
    /// table has no row count, so the estimate is then the one made without the share.
    /// </summary>
    private static double KeptShare(long rows, TableDescriptor table, DatabaseDescriptor database, StatisticsManager? stats)
    {
        if (stats?.GetRowCountEstimate(database, table) is not { } tableRows || tableRows <= 0 || rows >= tableRows)
            return 1.0;

        return (double)Math.Max(0L, rows) / tableRows;
    }

    /// <summary>
    /// The rule of a textbook join selectivity: <see cref="EstimateRule.JoinUniqueKey"/> when one
    /// side's key covers a unique index (its distinct count is then its row count), else
    /// <see cref="EstimateRule.JoinTextbook"/>. Called only when a trace needs the label.
    /// </summary>
    private static EstimateRule JoinKeyRule(TableDescriptor? leftTable, IReadOnlyList<string> leftKeyColumns, TableDescriptor? rightTable, IReadOnlyList<string> rightKeyColumns) =>
        (leftTable is not null && IsJoinKeyUnique(leftTable, leftKeyColumns))
        || (rightTable is not null && IsJoinKeyUnique(rightTable, rightKeyColumns))
            ? EstimateRule.JoinUniqueKey
            : EstimateRule.JoinTextbook;

    /// <summary>
    /// Selectivity of an equi-join between two tables on the key columns of each side:
    /// <c>1 / max(ndvLeft, ndvRight)</c>, or <see cref="FallbackSelectivity"/> when neither side
    /// has a count. The distinct-value count of a side is its table row count when its key
    /// columns cover a unique index, else its column or composite-key NDV.
    ///
    /// <para>A single-column key with a histogram on both sides, unique on neither, is estimated
    /// from the two value distributions instead (<see cref="JoinKeyDistribution.JoinSelectivity"/>):
    /// the values common on both sides multiply, which the distinct counts alone cannot show.
    /// A unique side needs no histogram, because each of its values matches once whatever the
    /// skew of the other side; the distinct-count formula is then exact.</para>
    ///
    /// <para>The inputs are the tables and columns that the conjuncts name, never the shape of a
    /// join tree, so every plan for one set of tables gets the same estimate. The join-order
    /// enumerator needs that: it compares plans for a set and reuses the row estimate of the set.
    /// A unique side gives the standard estimate <c>leftRows × filteredRightRows / rightTableRows</c>;
    /// a scan filter on the unique side reduces it.</para>
    /// </summary>
    /// <param name="leftTable">Left table; null for a derived source, whose side then has no count.</param>
    /// <param name="leftKeyColumns">Bare key columns of the left side, in conjunct order.</param>
    /// <param name="leftTableRows">Unfiltered row count of the left table.</param>
    /// <param name="rightTable">Right table; null for a derived source.</param>
    /// <param name="rightKeyColumns">Bare key columns of the right side, paired with the left ones.</param>
    /// <param name="rightTableRows">Unfiltered row count of the right table.</param>
    /// <param name="database">Database descriptor used for the stats cache key.</param>
    /// <param name="stats">Statistics manager; may be null when no stats are loaded.</param>
    /// <param name="leftKeys">The known values of the left key column, read at plan time (<see cref="PlanTimeLeafLookup"/>), or null.</param>
    /// <param name="rightKeys">The known values of the right key column, or null.</param>
    /// <param name="trace">Receives the one factor of this selectivity, or null.</param>
    internal static double EstimateEquiJoinSelectivity(
        TableDescriptor? leftTable,
        IReadOnlyList<string> leftKeyColumns,
        long leftTableRows,
        TableDescriptor? rightTable,
        IReadOnlyList<string> rightKeyColumns,
        long rightTableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        IReadOnlyList<ColumnValue>? leftKeys = null,
        IReadOnlyList<ColumnValue>? rightKeys = null,
        EstimateTrace? trace = null)
    {
        // A NULL key matches nothing: the selectivity carries the share of each side's rows that
        // hold a key, because the statistics below describe the rows that hold one.
        double keyed = NonNullFraction(leftTable, leftKeyColumns, database, stats)
            * NonNullFraction(rightTable, rightKeyColumns, database, stats);

        // Known keys on one side: the join keeps, for each key, the other column's share of that
        // key, and the mean of those shares is the selectivity (the row count of the known side is
        // the number of keys, so the product gives the sum of the shares).
        if (leftKeyColumns.Count == 1 && rightKeyColumns.Count == 1 && stats is not null)
        {
            if (leftKeys is { Count: > 0 } && rightTable is not null
                && stats.GetColumnHistogram(database, rightTable, rightKeyColumns[0]) is { } rightHistogram
                && KeyShareSelectivity(rightHistogram, leftKeys) is { } leftShare)
            {
                return KnownKeysSelectivity(leftShare, keyed, leftKeys.Count, rightKeyColumns[0], trace);
            }

            if (rightKeys is { Count: > 0 } && leftTable is not null
                && stats.GetColumnHistogram(database, leftTable, leftKeyColumns[0]) is { } leftHistogram
                && KeyShareSelectivity(leftHistogram, rightKeys) is { } rightShare)
            {
                return KnownKeysSelectivity(rightShare, keyed, rightKeys.Count, leftKeyColumns[0], trace);
            }
        }

        long? ndvLeft = KeyDistinctCount(leftTable, leftKeyColumns, leftTableRows, database, stats);
        long? ndvRight = KeyDistinctCount(rightTable, rightKeyColumns, rightTableRows, database, stats);

        if (ndvLeft is { } left && ndvRight is { } right
            && leftKeyColumns.Count == 1 && rightKeyColumns.Count == 1
            && leftTable is not null && rightTable is not null
            && !IsJoinKeyUnique(leftTable, leftKeyColumns) && !IsJoinKeyUnique(rightTable, rightKeyColumns)
            && SkewedDistribution(leftTable, leftKeyColumns[0], left, database, stats) is { } leftDistribution
            && SkewedDistribution(rightTable, rightKeyColumns[0], right, database, stats) is { } rightDistribution
            && JoinKeyDistribution.JoinSelectivity(leftDistribution, rightDistribution) is { } selectivity)
        {
            double value = selectivity * keyed;
            if (trace is not null)
            {
                long skewNdv = Math.Max(left, right);
                trace.Factors.Add(new EstimateFactor
                {
                    Rule = EstimateRule.JoinSkewPair,
                    Stage = EstimateStage.Join,
                    Column = leftKeyColumns[0],
                    Selectivity = value,
                    Raw = selectivity,
                    Textbook = skewNdv > 0 ? 1.0 / skewNdv : 0.0,
                    Keyed = keyed,
                    Ndv = skewNdv,
                });
            }
            return value;
        }

        long maxNdv = Math.Max(ndvLeft ?? 0L, ndvRight ?? 0L);

        if (maxNdv > 0)
        {
            double raw = 1.0 / maxNdv;
            double value = raw * keyed;
            trace?.Factors.Add(new EstimateFactor
            {
                Rule = JoinKeyRule(leftTable, leftKeyColumns, rightTable, rightKeyColumns),
                Stage = EstimateStage.Join,
                Column = leftKeyColumns.Count == 1 ? leftKeyColumns[0] : string.Join(",", leftKeyColumns),
                Selectivity = value,
                Raw = raw,
                Keyed = keyed,
                Ndv = maxNdv,
            });
            return value;
        }

        double fallbackValue = FallbackSelectivity * keyed;
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.JoinFallback,
            Stage = EstimateStage.Join,
            Selectivity = fallbackValue,
            Raw = FallbackSelectivity,
            Keyed = keyed,
        });
        return fallbackValue;
    }

    /// <summary>The selectivity of a join through keys known at plan time, recorded as one factor.</summary>
    private static double KnownKeysSelectivity(double share, double keyed, int keys, string column, EstimateTrace? trace)
    {
        double value = share * keyed;
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.JoinKnownKeys,
            Stage = EstimateStage.Join,
            Column = column,
            Selectivity = value,
            Raw = share,
            Keyed = keyed,
            Values = keys,
        });
        return value;
    }

    /// <summary>
    /// The share of the rows of <paramref name="table"/> that hold a value in every column of
    /// <paramref name="keyColumns"/>: the product of the columns' non-null shares as the last
    /// <c>ANALYZE</c> counted them (<see cref="StatisticsManager.GetColumnNullFraction"/>). A row
    /// with a NULL key joins nothing and probes nothing, so a join estimate and a probe count scale
    /// by this share; the histogram and distinct count of a column describe its non-null rows only.
    /// 1 when the table, the statistics or the count is unknown, the assumption made before the
    /// count existed.
    /// </summary>
    internal static double NonNullFraction(
        TableDescriptor? table,
        IReadOnlyList<string> keyColumns,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (table is null || stats is null)
            return 1.0;

        double keyed = 1.0;
        foreach (string column in keyColumns)
        {
            if (stats.GetColumnNullFraction(database, table, column) is { } nullFraction)
                keyed *= 1.0 - Math.Clamp(nullFraction, 0.0, 1.0);
        }

        return keyed;
    }

    /// <summary>
    /// The mean share of the rows of <paramref name="histogram"/>'s column behind the values
    /// <paramref name="keys"/>, each read with <see cref="ColumnHistogram.EqualityFraction"/> (a
    /// common value by its counted rows, a heavy value of an older histogram by its whole buckets,
    /// a rare one by its bucket's density) and floored at one row.
    /// This is the selectivity of a join through keys read at plan time
    /// (<see cref="PlanTimeLeafLookup"/>): <c>keys.Count × rightRows × share</c> is the sum of the
    /// rows behind the keys. Null when the histogram is empty or no key has a value.
    /// </summary>
    internal static double? KeyShareSelectivity(ColumnHistogram histogram, IReadOnlyList<ColumnValue> keys)
    {
        if (histogram.TotalRows <= 0 || histogram.Buckets.Count == 0)
            return null;

        double floor = 1.0 / histogram.TotalRows;
        double sum = 0.0;
        int counted = 0;

        foreach (ColumnValue key in keys)
        {
            if (TryGetBound(key) is not { } bound)
                continue;

            sum += Math.Max(floor, histogram.EqualityFraction(bound));
            counted++;
        }

        return counted == 0 ? null : Math.Min(1.0, sum / counted);
    }

    /// <summary>
    /// The value distribution of one join-key column, for an estimate that multiplies the
    /// distributions of several equal columns (<see cref="JoinKeyDistribution"/>): uniform over
    /// the table rows for a unique key, the histogram's heavy values plus a uniform residual for
    /// a column with a histogram and a distinct count, uniform over the distinct count for a
    /// column with a count and no histogram, and null when the column has no count at all.
    /// </summary>
    internal static JoinKeyDistribution? EstimateJoinKeyDistribution(
        TableDescriptor? table,
        string keyColumn,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (table is null)
            return null;

        if (IsJoinKeyUnique(table, [keyColumn]))
            return JoinKeyDistribution.Uniform(Math.Max(1L, tableRows));

        long? distinct = stats is null ? null : GetJoinKeyNdv(database, table, [keyColumn], stats);
        if (distinct is not { } d || d <= 0)
            return null;

        return SkewedDistribution(table, keyColumn, d, database, stats) ?? JoinKeyDistribution.Uniform(d);
    }

    /// <summary>
    /// The histogram-based distribution of a non-unique column, or null when the column has no
    /// histogram. A column whose histogram shows no heavy value gets a distribution too: its
    /// join with a skewed column still differs from the textbook estimate, because the heavy
    /// values of the other side meet its residual at an average frequency.
    /// </summary>
    private static JoinKeyDistribution? SkewedDistribution(
        TableDescriptor table,
        string keyColumn,
        long distinct,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        ColumnHistogram? histogram = stats?.GetColumnHistogram(database, table, keyColumn);
        return histogram is null ? null : JoinKeyDistribution.FromHistogram(histogram, distinct);
    }

    /// <summary>
    /// The distinct count of <paramref name="keyColumns"/> in <paramref name="table"/>: the table row
    /// count when the columns cover a unique index, else the column or composite-key NDV, else null.
    /// </summary>
    internal static long? EstimateKeyDistinctCount(
        TableDescriptor? table,
        IReadOnlyList<string> keyColumns,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats) =>
        KeyDistinctCount(table, keyColumns, tableRows, database, stats);

    /// <summary>
    /// The distinct count of the first <paramref name="boundColumns"/> key columns of
    /// <paramref name="index"/> in <paramref name="table"/>, for the price of an index probe that binds
    /// them; null when no statistic gives one. One column takes the rule of
    /// <see cref="EstimateKeyDistinctCount"/>.
    ///
    /// <para>For more columns the answer is the largest of the counts known for a part of the prefix: each
    /// column alone and each shorter prefix. A set of columns has at least as many distinct values as any
    /// part of it, so this holds when <c>ANALYZE</c> counted no composite value, and it keeps a sampled
    /// count of a longer prefix from falling below a shorter one. <see cref="EstimateKeyDistinctCount"/>
    /// falls back to the smallest column count instead, which is the safe side for the size of a join and
    /// far too low for a probe: a warehouse and an item would count as the ten warehouses.</para>
    /// </summary>
    internal static long? EstimatePrefixDistinctCount(
        TableDescriptor table,
        TableIndexSchema index,
        int boundColumns,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        string[] prefix = index.Columns[..boundColumns];

        if (prefix.Length == 1)
            return KeyDistinctCount(table, prefix, tableRows, database, stats);

        if (IsJoinKeyUnique(table, prefix))
            return Math.Max(1L, tableRows);

        if (stats is null)
            return null;

        long? distinct = null;

        for (int i = 0; i < prefix.Length; i++)
        {
            distinct = Larger(distinct, stats.GetColumnNdv(database, table, prefix[i]));

            if (i > 0)
                distinct = Larger(distinct, stats.GetKeyNdv(database, table, prefix[..(i + 1)]));
        }

        return distinct;

        static long? Larger(long? a, long? b) => a is null || b > a ? b ?? a : a;
    }

    /// <summary>
    /// The distinct count of the values of <paramref name="columns"/> taken together, for the number of
    /// probes the rows of a left input make; null when it is unknown. One column takes the rule of
    /// <see cref="EstimateKeyDistinctCount"/>. More columns take the composite count when there is one, and
    /// otherwise the product of the column counts, limited to the table's rows: the count when the columns
    /// are independent. It is the high side on purpose. A count that is too low makes a probe per row look
    /// like a few probes, and the join would then run many more than it was priced for.
    /// </summary>
    internal static long? EstimateTupleDistinctCount(
        TableDescriptor table,
        IReadOnlyList<string> columns,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (columns.Count == 1 || IsJoinKeyUnique(table, columns))
            return KeyDistinctCount(table, columns, tableRows, database, stats);

        if (stats is null)
            return null;

        if (stats.GetKeyNdv(database, table, columns) is { } composite)
            return composite;

        double product = 1.0;

        foreach (string column in columns)
        {
            if (stats.GetColumnNdv(database, table, column) is not { } distinct)
                return null;

            product *= Math.Max(1L, distinct);
        }

        return (long)Math.Min(product, Math.Max(1L, tableRows));
    }

    private static long TableRowCount(TableDescriptor? table, DatabaseDescriptor database, StatisticsManager stats) =>
        (table is not null ? stats.GetRowCountEstimate(database, table) : null) ?? CostEstimator.DefaultTableRowCount;

    private static long? KeyDistinctCount(
        TableDescriptor? table,
        IReadOnlyList<string> keyColumns,
        long tableRows,
        DatabaseDescriptor database,
        StatisticsManager? stats)
    {
        if (table is null || keyColumns.Count == 0)
            return null;

        if (IsJoinKeyUnique(table, keyColumns))
            return Math.Max(1L, tableRows);

        return stats is null ? null : GetJoinKeyNdv(database, table, keyColumns, stats);
    }

    /// <summary>
    /// Returns true when <paramref name="keyColumns"/> constrain <em>every</em> column of some
    /// public unique index (or the PK, stored as <see cref="IndexType.Unique"/>) on
    /// <paramref name="table"/> — i.e. the index's columns are a subset of the join key.
    ///
    /// Uniqueness guarantees ≤1 match per row only when the join binds the whole unique key; a
    /// join on a proper <em>prefix</em> of a composite unique index (e.g. <c>(tenant_id)</c> of a
    /// <c>UNIQUE(tenant_id, email)</c>) is NOT unique and must fall through to the NDV estimate.
    /// Column order is irrelevant to uniqueness, so set-containment is the correct test.
    /// </summary>
    private static bool IsJoinKeyUnique(TableDescriptor table, IReadOnlyList<string> keyColumns)
    {
        if (table.Indexes is null || keyColumns.Count == 0) return false;

        var keySet = new HashSet<string>(keyColumns, StringComparer.OrdinalIgnoreCase);
        foreach (KeyValuePair<string, TableIndexSchema> kv in table.Indexes)
        {
            TableIndexSchema idx = kv.Value;
            if (idx.Type != IndexType.Unique) continue;
            if (!SchemaElementStateRules.IsReadable(idx)) continue;
            if (idx.Columns is { Length: > 0 } && Array.TrueForAll(idx.Columns, keySet.Contains))
                return true;
        }
        return false;
    }

    /// <summary>
    /// Looks up NDV for <paramref name="keyColumns"/> on <paramref name="table"/>.
    /// For multi-column keys: tries composite KeyNdv first, falls back to min of per-column NDVs.
    /// Returns null when stats are unavailable.
    /// </summary>
    private static long? GetJoinKeyNdv(
        DatabaseDescriptor database,
        TableDescriptor? table,
        IReadOnlyList<string> keyColumns,
        StatisticsManager stats)
    {
        if (table is null || keyColumns.Count == 0) return null;

        if (keyColumns.Count == 1)
            return stats.GetColumnNdv(database, table, keyColumns[0]);

        // Multi-column key: composite NDV preferred; fall back to min of individual NDVs.
        long? keyNdv = stats.GetKeyNdv(database, table, keyColumns);
        if (keyNdv is not null) return keyNdv;

        long? minNdv = null;
        foreach (string col in keyColumns)
        {
            long? ndv = stats.GetColumnNdv(database, table, col);
            if (ndv is not null)
                minNdv = minNdv is null ? ndv : Math.Min(minNdv.Value, ndv.Value);
        }
        return minNdv;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Internal helpers
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Estimates output rows for an IN-list index scan.
    /// <list type="bullet">
    ///   <item>Point lookups (the seek key is the whole key of a unique index): at most one match
    ///     per value → <c>min(n, trc)</c>.</item>
    ///   <item>Range seeks with stats: per-value equality selectivity summed across the list
    ///     (via histogram / NDV) × <paramref name="prefixSelectivity"/> × trc.</item>
    ///   <item>Range seeks without stats: conservative heuristic
    ///     (<see cref="FallbackSelectivity"/> per value × <paramref name="prefixSelectivity"/> × trc).</item>
    /// </list>
    /// <paramref name="prefixSelectivity"/> is the share of the table that the equality prefix of
    /// the seeks keeps (<see cref="CostEstimator.EstimateInListScanRows"/>), 1 when the list column
    /// leads the index. The list column and the prefix are taken as independent.
    /// Always returns at least 1 for a non-empty list. When given, <paramref name="trace"/>
    /// receives the whole estimate of the scan: its formula, the table rows and the one list factor
    /// (the capped sum; the per-value equalities inside the list are not recorded one by one).
    /// </summary>
    internal static long EstimateInListRows(
        string columnName,
        IReadOnlyList<ColumnValue> values,
        bool isUnique,
        long trc,
        DatabaseDescriptor database,
        TableDescriptor? table,
        StatisticsManager? stats,
        EstimateTrace? trace = null,
        double prefixSelectivity = 1.0)
    {
        int n = values.Count;
        if (n == 0) return 0L;

        string colKey = StripAliasPrefix(columnName);

        if (isUnique)
        {
            long uniqueRows = Math.Min(n, trc);
            if (trace is not null)
            {
                double share = trc > 0 ? (double)uniqueRows / trc : 1.0;
                trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.InListUnique, Stage = EstimateStage.Index, Column = colKey, Selectivity = share, Raw = share, Values = n });
                trace.Complete(EstimateFormula.Fixed, trc, uniqueRows);
            }
            return uniqueRows;
        }

        if (stats is not null && table is not null)
        {
            ColumnHistogram? hist = stats.GetColumnHistogram(database, table, colKey);
            long? ndv = stats.GetColumnNdv(database, table, colKey);
            JoinKeyDistribution? distribution = EqualityDistribution(hist, ndv);

            double sel = Math.Min(1.0, SumOfEqualities(values, hist, ndv, distribution));
            long rows = Math.Max(1L, (long)(trc * prefixSelectivity * sel));
            if (trace is not null)
            {
                trace.Factors.Add(new EstimateFactor
                {
                    Rule = EstimateRule.InList,
                    Stage = EstimateStage.Index,
                    Column = colKey,
                    Selectivity = sel,
                    Raw = sel,
                    Ndv = ndv,
                    Rows = hist?.TotalRows,
                    Buckets = hist?.Buckets.Count,
                    Values = n,
                });
                trace.Complete(EstimateFormula.Product, trc, rows);
            }
            return rows;
        }

        // Conservative no-stats heuristic: FallbackSelectivity per value.
        double heuristicSel = Math.Min(1.0, n * FallbackSelectivity);
        long heuristicRows = Math.Max(1L, (long)(trc * prefixSelectivity * heuristicSel));
        if (trace is not null)
        {
            trace.Factors.Add(new EstimateFactor { Rule = EstimateRule.InListFallback, Stage = EstimateStage.Index, Column = colKey, Selectivity = heuristicSel, Raw = heuristicSel, Values = n });
            trace.Complete(EstimateFormula.Product, trc, heuristicRows);
        }
        return heuristicRows;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Private helpers
    // ─────────────────────────────────────────────────────────────────────────

    private static double SingleComparisonSelectivity(
        string op,
        ColumnValue constant,
        string columnName,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace)
    {
        columnName = StripAliasPrefix(columnName);
        ColumnHistogram? hist = stats.GetColumnHistogram(database, table, columnName);
        long? ndv = stats.GetColumnNdv(database, table, columnName);
        ScalarBound? bound = TryGetBound(constant);

        switch (op)
        {
            case AnalyzedComparison.IsNullOperator:
                return NullSelectivity(columnName, database, table, stats, trace, EstimateStage.Comparison);

            case "=":
                return EqualitySelectivity(bound, hist, ndv, EqualityDistribution(hist, ndv), trace, columnName);

            case "!=":
            {
                double equality = EqualitySelectivity(bound, hist, ndv, EqualityDistribution(hist, ndv));
                double value = Clamp(1.0 - equality);
                trace?.Factors.Add(new EstimateFactor
                {
                    Rule = EstimateRule.NotEqual,
                    Stage = EstimateStage.Comparison,
                    Column = columnName,
                    Selectivity = value,
                    Raw = value,
                    Alternative = equality,
                    Ndv = ndv,
                    Rows = hist?.TotalRows,
                });
                return value;
            }

            case ">":
            case ">=":
                // ">=" carries the equality mass at the bound; on a skewed low-NDV column
                // that mass can be most of the table, so dropping it flips scan decisions.
                if (bound is not null && hist is not null && hist.TotalRows > 0)
                    return RangeSelectivity(hist, hist.RangeFraction(bound, loInclusive: op == ">=", null, hiInclusive: true), columnName, trace);
                return RangeFallback(columnName, trace);

            case "<":
            case "<=":
                // "<" must exclude the equality mass at the bound (cumulative is ≤-based).
                if (bound is not null && hist is not null && hist.TotalRows > 0)
                    return RangeSelectivity(hist, hist.RangeFraction(null, loInclusive: false, bound, hiInclusive: op == "<="), columnName, trace);
                return RangeFallback(columnName, trace);

            default:
                return RangeFallback(columnName, trace);
        }
    }

    /// <summary>
    /// The share of the rows whose <paramref name="column"/> is NULL, as the last <c>ANALYZE</c> counted
    /// them. The histogram and the distinct count describe the rows with a value, so neither can price
    /// the NULL key. Without a count, <see cref="FallbackSelectivity"/>, which an equality with no
    /// statistics takes, so <c>col IS NULL</c> and <c>col = v</c> then get the same plan.
    /// </summary>
    private static double NullSelectivity(
        string column,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace,
        EstimateStage stage)
    {
        double? counted = stats.GetColumnNullFraction(database, table, column);
        double value = counted is { } share ? Clamp(share) : FallbackSelectivity;

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = counted is null ? EstimateRule.EqualityFallback : EstimateRule.NullShare,
            Stage = stage,
            Column = column,
            Selectivity = value,
            Raw = value,
        });
        return value;
    }

    /// <summary>A one-sided range read from the histogram, clamped and recorded.</summary>
    private static double RangeSelectivity(ColumnHistogram hist, double fraction, string columnName, EstimateTrace? trace)
    {
        double value = Clamp(fraction);
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.RangeHistogram,
            Stage = EstimateStage.Comparison,
            Column = columnName,
            Selectivity = value,
            Raw = value,
            Rows = hist.TotalRows,
            Buckets = hist.Buckets.Count,
        });
        return value;
    }

    /// <summary>The fallback selectivity of a comparison without a histogram or a constant, recorded.</summary>
    private static double RangeFallback(string columnName, EstimateTrace? trace)
    {
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.RangeFallback,
            Stage = EstimateStage.Comparison,
            Column = columnName,
            Selectivity = FallbackSelectivity,
            Raw = FallbackSelectivity,
        });
        return FallbackSelectivity;
    }

    /// <summary>
    /// The value distribution that prices an equality on a column: its heavy values and the
    /// residual (<see cref="JoinKeyDistribution.FromHistogram"/>), when the column has both a
    /// histogram and a distinct count. Built once per column, so an <c>IN</c> list prices every
    /// value against one distribution.
    /// </summary>
    private static JoinKeyDistribution? EqualityDistribution(ColumnHistogram? hist, long? ndv) =>
        hist is not null && ndv is > 0 ? JoinKeyDistribution.FromHistogram(hist, ndv.Value) : null;

    /// <summary>The unrecorded equality selectivity; see the full overload.</summary>
    private static double EqualitySelectivity(ScalarBound? bound, ColumnHistogram? hist, long? ndv, JoinKeyDistribution? distribution) =>
        EqualitySelectivity(bound, hist, ndv, distribution, trace: null, column: null);

    /// <summary>
    /// The share of the rows that hold <paramref name="value"/> in the index key column
    /// <paramref name="column"/>, by the rule the filter estimate uses for <c>column = value</c>, when
    /// the column's statistics tell its values apart: the value is heavy, or the column has heavy
    /// values and the value takes the residual share. An index scan and a filter on the same
    /// equality must give the same estimate, or the planner prices a common value and a rare one
    /// alike when it prices the index, and the join-order search starts from that number.
    ///
    /// <para>A NULL value is the key of <c>column IS NULL</c> and always gets a share
    /// (<see cref="NullSelectivity"/>), so no caller prices it by distinct count.</para>
    ///
    /// <para>Returns null when the statistics give every value the same share: no distinct count,
    /// no histogram, or no heavy value on the column. The caller then keeps its own
    /// distinct-count form, which divides the rows instead of multiplying by the inverse (see
    /// <see cref="EstimateFactor.Divided"/>). <paramref name="trace"/> receives the factor, with the
    /// <see cref="EstimateStage.Index"/> stage, only when the result is not null.</para>
    /// </summary>
    internal static double? IndexKeyEqualitySelectivity(
        ColumnValue value,
        string column,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace)
    {
        if (TryGetBound(value) is not { } bound)
            return NullSelectivity(column, database, table, stats, trace, EstimateStage.Index);

        long? ndv = stats.GetColumnNdv(database, table, column);
        if (ndv is not > 0)
            return null;

        ColumnHistogram? hist = stats.GetColumnHistogram(database, table, column);
        if (hist is null || hist.TotalRows <= 0)
            return null;

        JoinKeyDistribution? distribution = EqualityDistribution(hist, ndv);
        if (distribution is not { HeavyValues.Count: > 0 } && !hist.IsHeavyValue(bound))
            return null;

        return EqualitySelectivity(bound, hist, ndv, distribution, trace, column, EstimateStage.Index);
    }

    /// <summary>
    /// Estimates selectivity for <c>col = constant</c>. A heavy value, one of the most common
    /// values <c>ANALYZE</c> kept or one that fills whole buckets of the column's histogram
    /// (<see cref="ColumnHistogram.IsHeavyValue"/>), takes the share the statistics counted for
    /// it: the distinct count alone prices the popular values of a skewed column like its rare
    /// ones, a cast note that a tenth of the rows carry at one row in ten thousand, and a join
    /// search then starts from that filter. Any other value takes the residual of the
    /// distribution: the rows that no heavy value holds, spread over the remaining distinct
    /// values, the model the join estimate uses (<see cref="JoinKeyDistribution"/>), floored at
    /// one row because a list that names every value leaves no residual and the value may have
    /// arrived after the statistics; with no heavy value that is <c>1 / NDV</c>. Without a
    /// distinct count the containing bucket's density stands in; without a histogram or a count,
    /// <see cref="FallbackSelectivity"/>.
    ///
    /// <para>For a trace, the branch the estimator did not take is computed too and recorded as
    /// the factor's alternative (the histogram share next to a distinct-count estimate, and the
    /// reverse); without a trace the histogram is read no more than it was. <paramref name="stage"/>
    /// is the stage of the recorded factor: a filter comparison, or the key of an index scan
    /// (<see cref="IndexKeyEqualitySelectivity"/>).</para>
    /// </summary>
    private static double EqualitySelectivity(
        ScalarBound? bound,
        ColumnHistogram? hist,
        long? ndv,
        JoinKeyDistribution? distribution,
        EstimateTrace? trace,
        string? column,
        EstimateStage stage = EstimateStage.Comparison)
    {
        EstimateRule rule;
        double value;
        double? alternative = null;

        // NULL bound means the constant is SQL NULL.  col = NULL is UNKNOWN in 3VL → 0 rows.
        // Guard this before the NDV branch so we don't return 1/NDV for a NULL constant.
        // (PredicateAnalyzer currently emits IS NULL rather than = NULL, so this is latent.)
        if (bound is null)
        {
            rule = EstimateRule.EqualityNull;
            value = 0.0;
        }
        // 1. A heavy value: its own share of the rows, from the statistics that counted it.
        else if (hist is not null && hist.TotalRows > 0 && hist.IsHeavyValue(bound))
        {
            rule = EstimateRule.EqualityHeavy;
            value = Math.Min(1.0, hist.EqualityFraction(bound));
            if (trace is not null && ndv is > 0)
            {
                alternative = distribution is { HeavyValues.Count: > 0 }
                    ? Math.Min(1.0, Math.Max(1.0 / hist.TotalRows, distribution.ResidualFraction / distribution.ResidualDistinct))
                    : Math.Min(1.0, 1.0 / ndv.Value);
            }
        }
        // 2. NDV: the residual share over the residual distinct values when the column has heavy
        //    values (at least one row: the value may be newer than the statistics), else 1/NDV.
        else if (ndv is > 0)
        {
            if (distribution is { HeavyValues.Count: > 0 })
            {
                double oneRow = hist is { TotalRows: > 0 } ? 1.0 / hist.TotalRows : 0.0;
                rule = EstimateRule.EqualityResidual;
                value = Math.Min(1.0, Math.Max(oneRow, distribution.ResidualFraction / distribution.ResidualDistinct));
            }
            else
            {
                rule = EstimateRule.EqualityNdv;
                value = Math.Min(1.0, 1.0 / ndv.Value);
            }

            if (trace is not null && hist is not null && hist.TotalRows > 0)
            {
                alternative = IsOutsideHistogramDomain(hist, bound)
                    ? Math.Min(1.0, 1.0 / hist.TotalRows)
                    : Math.Min(1.0, Math.Max(hist.EqualityFraction(bound), 1.0 / hist.TotalRows));
            }
        }
        // 3. Histogram bucket, no distinct count: rows-in-bucket / totalRows / distinct-in-bucket.
        else if (hist is not null && hist.TotalRows > 0)
        {
            // Out-of-domain: equality on a value above every bucket (or below the observed
            // minimum) matches ~nothing — estimate one row rather than last-bucket density.
            if (IsOutsideHistogramDomain(hist, bound))
            {
                rule = EstimateRule.EqualityOutOfDomain;
                value = Math.Min(1.0, 1.0 / hist.TotalRows);
            }
            else
            {
                rule = EstimateRule.EqualityBucket;
                value = Math.Min(1.0, Math.Max(hist.EqualityFraction(bound), 1.0 / hist.TotalRows));
            }
        }
        else
        {
            rule = EstimateRule.EqualityFallback;
            value = FallbackSelectivity;
        }

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = rule,
            Stage = stage,
            Column = column,
            Selectivity = value,
            Raw = value,
            Alternative = alternative,
            Ndv = ndv,
            Rows = hist?.TotalRows,
            Buckets = hist?.Buckets.Count,
        });

        return value;
    }

    /// <summary>
    /// The sum of the equality selectivities of the values of an IN list; each value contributes
    /// independently. A list whose values are not known (<see cref="UnknownValueList"/>) takes the average
    /// share of a value for each of them, because no value can be looked up in the statistics.
    /// </summary>
    private static double SumOfEqualities(
        IReadOnlyList<ColumnValue> values,
        ColumnHistogram? hist,
        long? ndv,
        JoinKeyDistribution? distribution)
    {
        if (values is UnknownValueList)
            return values.Count * (ndv is > 0 ? 1.0 / ndv.Value : FallbackSelectivity);

        double total = 0.0;
        foreach (ColumnValue val in values)
            total += EqualitySelectivity(TryGetBound(val), hist, ndv, distribution);

        return total;
    }

    private static double InListSelectivity(
        AnalyzedInList inList,
        DatabaseDescriptor database,
        TableDescriptor table,
        StatisticsManager stats,
        EstimateTrace? trace)
    {
        if (inList.Values.Count == 0)
            return 0.0;

        // A list on a joined table carries its alias ("k.keyword"); the statistics are keyed by
        // the bare column name, as for a single comparison.
        string columnName = StripAliasPrefix(inList.ColumnName);
        ColumnHistogram? hist = stats.GetColumnHistogram(database, table, columnName);
        long? ndv = stats.GetColumnNdv(database, table, columnName);
        JoinKeyDistribution? distribution = EqualityDistribution(hist, ndv);

        double value = Math.Min(1.0, SumOfEqualities(inList.Values, hist, ndv, distribution));
        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.InList,
            Stage = EstimateStage.Comparison,
            Column = columnName,
            Selectivity = value,
            Raw = value,
            Ndv = ndv,
            Rows = hist?.TotalRows,
            Buckets = hist?.Buckets.Count,
            Values = inList.Values.Count,
        });
        return value;
    }

    // True when the value lies outside the histogram's observed [min, max] domain: above the
    // last bucket's upper bound, or (when the histogram records MinValue) below the minimum.
    private static bool IsOutsideHistogramDomain(ColumnHistogram hist, ScalarBound bound)
    {
        if (hist.Buckets.Count == 0)
            return false;

        if (hist.MinValue is not null && bound.CompareTo(hist.MinValue) < 0)
            return true;

        ColumnHistogramBucket last = hist.Buckets[^1];
        return last.UpperBound is not null && bound.CompareTo(last.UpperBound) > 0;
    }

    private static ScalarBound? TryGetBound(ColumnValue val) =>
        val.Type is ColumnType.Null ? null : ScalarBound.FromColumnValue(val);

    private static double Clamp(double v) => Math.Max(0.0, Math.Min(1.0, v));

    // The share of a range comparison with no statistics, as in PostgreSQL (DEFAULT_INEQ_SEL).
    private const double DefaultRangeSelectivity = 1.0 / 3.0;

    // The share of IS NULL with no statistics: few columns are mostly NULL.
    private const double DefaultNullSelectivity = 0.005;

    // AND/OR chains are rebalanced by the parser, so a real predicate is far below this depth. A deeper
    // tree gets the fallback for the rest instead of a deeper walk.
    private const int MaxDefaultSelectivityDepth = 64;

    /// <summary>
    /// The selectivity of <paramref name="predicate"/> when its columns have no statistics, such as the
    /// columns of a <c>LATERAL</c> body: a fixed share for each comparison (a third for a range,
    /// <see cref="FallbackSelectivity"/> for an equality, the rest for an inequality), combined through
    /// <c>AND</c> (product), <c>OR</c> (<c>a + b − ab</c>) and <c>NOT</c> (<c>1 − a</c>). Any other node
    /// gets <see cref="FallbackSelectivity"/>. Null and a <c>TRUE</c> literal give 1.
    ///
    /// <para><see cref="EstimateFilterSelectivity"/> gives one <see cref="FallbackSelectivity"/> to a whole
    /// predicate that it cannot price. That suits a scan of a table, whose filter usually keeps a small part
    /// of the rows, but a filter on a computed column often keeps most of them
    /// (<c>WHERE NOT (v.z1 &lt; 4 AND v.z2 &lt; 4)</c>), and the comparisons tell how much.</para>
    /// </summary>
    internal static double DefaultPredicateSelectivity(NodeAst? predicate, EstimateTrace? trace = null)
    {
        if (predicate is null || IsTrueLiteral(predicate))
            return 1.0;

        double sel = Clamp(DefaultSelectivityOf(predicate, 0));

        trace?.Factors.Add(new EstimateFactor
        {
            Rule = EstimateRule.PredicateDefault,
            Stage = EstimateStage.Comparison,
            Selectivity = sel,
            Raw = sel,
        });

        return sel;
    }

    private static double DefaultSelectivityOf(NodeAst node, int depth)
    {
        if (depth > MaxDefaultSelectivityDepth)
            return FallbackSelectivity;

        switch (node.nodeType)
        {
            case NodeType.ExprAnd when node.leftAst is not null && node.rightAst is not null:
                return DefaultSelectivityOf(node.leftAst, depth + 1) * DefaultSelectivityOf(node.rightAst, depth + 1);

            case NodeType.ExprOr when node.leftAst is not null && node.rightAst is not null:
            {
                double a = DefaultSelectivityOf(node.leftAst, depth + 1);
                double b = DefaultSelectivityOf(node.rightAst, depth + 1);
                return a + b - a * b;
            }

            case NodeType.ExprNot when node.leftAst is not null:
                return 1.0 - DefaultSelectivityOf(node.leftAst, depth + 1);

            case NodeType.ExprEquals:
                return FallbackSelectivity;

            case NodeType.ExprNotEquals:
                return 1.0 - FallbackSelectivity;

            case NodeType.ExprLessThan or NodeType.ExprGreaterThan
                or NodeType.ExprLessEqualsThan or NodeType.ExprGreaterEqualsThan:
                return DefaultRangeSelectivity;

            case NodeType.ExprIsNull:
                return DefaultNullSelectivity;

            case NodeType.ExprIsNotNull:
                return 1.0 - DefaultNullSelectivity;

            default:
                return IsTrueLiteral(node) ? 1.0 : FallbackSelectivity;
        }
    }

    /// <summary>
    /// The share of a join range with no statistics: the rows of one side whose column falls between a lower and
    /// an upper bound that the other side gives, as PostgreSQL prices it (<c>DEFAULT_RANGE_INEQ_SEL</c>).
    /// </summary>
    internal const double RangeJoinSelectivity = 0.005;

    /// <summary>
    /// Finds the join ranges among the non-equality conjuncts of a join: a column of one of
    /// <paramref name="rangeAliases"/> with a lower and an upper bound that do not read its own table, such as
    /// <c>n.n &gt;= s.lo AND n.n &lt;= s.hi</c> or <c>n.n BETWEEN s.lo AND s.hi</c>. All bounds of one column make
    /// one range, so <c>n.n &gt;= s.a AND n.n &gt;= s.b AND n.n &lt;= s.c</c> is one range. Returns the ranges
    /// and the conjuncts that are in no range.
    ///
    /// <para>The callers price each range at <see cref="RangeJoinSelectivity"/> and keep their own fallback for
    /// the other conjuncts. A range keeps only the rows between its bounds, but a fallback for each bound
    /// multiplies two shares that are not independent: the product of 0.1 for each bound puts a range of four
    /// bounds at 0.0001, and one 0.1 for the whole predicate puts it at a tenth of the other side.</para>
    /// </summary>
    /// <param name="conjuncts">The conjuncts of the join, without its equalities.</param>
    /// <param name="rangeAliases">The tables whose columns can be the column of a range.</param>
    internal static (int Ranges, int Others) CountJoinRanges(IReadOnlyList<NodeAst> conjuncts, IReadOnlyList<string> rangeAliases)
    {
        // The bounds of each column, by its qualified name, in the order the columns first appear.
        List<(string Column, bool Lower, bool Upper, List<int> Conjuncts)> columns = [];

        void AddBound(string column, bool lower, bool upper, int conjunct)
        {
            for (int i = 0; i < columns.Count; i++)
            {
                if (!string.Equals(columns[i].Column, column, StringComparison.OrdinalIgnoreCase))
                    continue;

                (string name, bool l, bool u, List<int> list) = columns[i];
                list.Add(conjunct);
                columns[i] = (name, l || lower, u || upper, list);
                return;
            }

            columns.Add((column, lower, upper, [conjunct]));
        }

        for (int i = 0; i < conjuncts.Count; i++)
        {
            NodeAst c = conjuncts[i];

            switch (c.nodeType)
            {
                case NodeType.ExprGreaterThan or NodeType.ExprGreaterEqualsThan
                    or NodeType.ExprLessThan or NodeType.ExprLessEqualsThan
                    when c.leftAst is not null && c.rightAst is not null:
                {
                    bool greater = c.nodeType is NodeType.ExprGreaterThan or NodeType.ExprGreaterEqualsThan;

                    // column > bound is a lower bound; bound > column is an upper bound.
                    if (RangeColumnOf(c.leftAst, c.rightAst, null, rangeAliases) is { } leftColumn)
                        AddBound(leftColumn, lower: greater, upper: !greater, i);

                    if (RangeColumnOf(c.rightAst, c.leftAst, null, rangeAliases) is { } rightColumn)
                        AddBound(rightColumn, lower: !greater, upper: greater, i);

                    break;
                }

                case NodeType.ExprBetween when c.leftAst is not null && c.extendedOne is not null && c.extendedTwo is not null:
                    if (RangeColumnOf(c.leftAst, c.extendedOne, c.extendedTwo, rangeAliases) is { } betweenColumn)
                        AddBound(betweenColumn, lower: true, upper: true, i);
                    break;
            }
        }

        bool[] covered = new bool[conjuncts.Count];
        int ranges = 0;

        foreach ((_, bool lower, bool upper, List<int> members) in columns)
        {
            if (!lower || !upper || members.TrueForAll(m => covered[m]))
                continue;

            ranges++;
            foreach (int m in members)
                covered[m] = true;
        }

        int others = 0;
        foreach (bool c in covered)
        {
            if (!c)
                others++;
        }

        return (ranges, others);
    }

    /// <summary>
    /// The qualified name of <paramref name="column"/> when it is a column of one of <paramref name="aliases"/> and
    /// no bound reads that table; null otherwise.
    /// </summary>
    private static string? RangeColumnOf(NodeAst column, NodeAst bound, NodeAst? secondBound, IReadOnlyList<string> aliases)
    {
        if (column.nodeType != NodeType.Identifier || column.yytext is not { } name)
            return null;

        foreach (string alias in aliases)
        {
            if (name.Length > alias.Length + 1
                && name[alias.Length] == '.'
                && name.StartsWith(alias, StringComparison.OrdinalIgnoreCase)
                && !ReadsAlias(bound, alias)
                && (secondBound is null || !ReadsAlias(secondBound, alias)))
                return name;
        }

        return null;
    }

    /// <summary>True when <paramref name="node"/> names a column of <paramref name="alias"/>. Iterative.</summary>
    private static bool ReadsAlias(NodeAst node, string alias)
    {
        Stack<NodeAst> pending = new();
        pending.Push(node);

        while (pending.Count > 0)
        {
            NodeAst n = pending.Pop();

            if (n.nodeType == NodeType.Identifier && n.yytext is { } name
                && name.Length > alias.Length + 1
                && name[alias.Length] == '.'
                && name.StartsWith(alias, StringComparison.OrdinalIgnoreCase))
                return true;

            if (n.leftAst is not null) pending.Push(n.leftAst);
            if (n.rightAst is not null) pending.Push(n.rightAst);
            if (n.extendedOne is not null) pending.Push(n.extendedOne);
            if (n.extendedTwo is not null) pending.Push(n.extendedTwo);
            if (n.extendedThree is not null) pending.Push(n.extendedThree);
            if (n.extendedFour is not null) pending.Push(n.extendedFour);
            if (n.extendedFive is not null) pending.Push(n.extendedFive);
            if (n.extendedSix is not null) pending.Push(n.extendedSix);
            if (n.extendedSeven is not null) pending.Push(n.extendedSeven);
        }

        return false;
    }

    private static bool IsTrueLiteral(NodeAst node) =>
        ReferenceEquals(node, NodeAst.True)
        || (node.nodeType == NodeType.Bool && string.Equals(node.yytext, "true", StringComparison.OrdinalIgnoreCase));

    // Strips a table-alias prefix ("alias.column" → "column") so that stats lookups work
    // regardless of whether a column name was extracted from a qualified (join-context)
    // or unqualified (single-table) identifier.
    private static string StripAliasPrefix(string columnName)
    {
        int dot = columnName.IndexOf('.');
        return dot > 0 ? columnName[(dot + 1)..] : columnName;
    }
}
