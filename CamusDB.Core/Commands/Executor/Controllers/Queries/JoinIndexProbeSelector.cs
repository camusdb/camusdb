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
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Selects the index that an index nested-loop join probes, and how many of its leading key columns
/// the probe binds. The plan builder (<see cref="JoinQueryPlanner"/>, through
/// <see cref="JoinEquiJoinAnalyzer"/>) and the join-order search (<see cref="JoinEnumerator"/>) both select here, so the search prices the
/// probe that the plan runs.
///
/// <para><b>What binds a key column.</b> A join equality <c>right.col = left.col</c>, or an equality of
/// the right column with a constant, from the pushed right filter or from the <c>ON</c>. A join equality
/// wins over a constant on the same column. The bound columns must be the first key columns of the
/// index with no gap, and at least one of them must come from a join equality: a probe bound by
/// constants only would read the same rows for each left row.</para>
///
/// <para><b>Which index is a candidate.</b> It must be readable, with no expression key part. A unique
/// index has no entry for a row with a NULL in a key column, so a probe that binds only a prefix of one
/// requires NOT NULL on each later key column
/// (<see cref="IndexScanSelector.UniqueIndexHoldsEveryQualifyingRow"/>). The join would lose the row
/// otherwise, because no residual predicate can restore a row that the probe does not return.</para>
///
/// <para><b>Order of preference.</b></para>
/// <list type="number">
///   <item>A unique index with every key column bound: at most one row for each probe. The narrowest
///   wins.</item>
///   <item>The index with the most bound columns; then a unique index; then the narrowest; then the
///   index of the first join equality in the <c>ON</c>.</item>
///   <item>One exception to the second rule: an index with fewer bound columns wins when the statistics
///   of both show that it returns fewer rows for each probe. Two bound columns with few distinct values
///   (a tenant and a status) return far more rows than one selective column.</item>
/// </list>
///
/// <para>An index hint on the right table (<c>@{FORCE_INDEX=name}</c>) limits the choice to that index
/// when the join can probe it. The hint has no effect on a join that cannot.</para>
/// </summary>
internal static class JoinIndexProbeSelector
{
    /// <summary>
    /// One index that the join can probe: the number of leading key columns it binds, and the position in
    /// the bindings of its first join equality.
    /// </summary>
    private readonly record struct Candidate(TableIndexSchema Index, int BoundColumns, int FirstLeftBinding)
    {
        public bool IsUnique => Index.Type == IndexType.Unique;

        public bool IsPointLookup => IsUnique && BoundColumns == Index.Columns.Length;
    }

    /// <summary>
    /// Selects the index for <paramref name="bindings"/>, or returns false when no index of the right
    /// table can be probed. <paramref name="bindings"/> holds the join equalities in <c>ON</c> order,
    /// then the constants: the first binding of a column is the one the probe uses.
    /// <paramref name="database"/> and <paramref name="stats"/> serve the exception to the
    /// most-bound-columns rule only, and can be null.
    /// </summary>
    public static bool TrySelect(
        BoundTableSource right,
        IReadOnlyList<IndexProbeKeyPart> bindings,
        DatabaseDescriptor? database,
        StatisticsManager? stats,
        out JoinEquiJoinIndexMatch match)
    {
        match = null!;
        TableDescriptor table = right.Table;

        if (bindings.Count == 0)
            return false;

        if (right.Source.ForcedIndexName is { } forcedName
            && table.Indexes.TryGetValue(forcedName, out TableIndexSchema? forcedIndex)
            && TryBind(table, forcedIndex, bindings, out Candidate forced))
        {
            match = new JoinEquiJoinIndexMatch(forced.Index, PartsOf(forced, bindings), forced: true);
            return true;
        }

        Candidate? pointLookup = null;
        List<Candidate>? prefixes = null;

        foreach (TableIndexSchema index in table.Indexes.Values)
        {
            if (!TryBind(table, index, bindings, out Candidate candidate))
                continue;

            if (candidate.IsPointLookup)
            {
                if (pointLookup is not { } current || IsNarrower(candidate, current))
                    pointLookup = candidate;
            }
            else
            {
                (prefixes ??= []).Add(candidate);
            }
        }

        Candidate? selected = pointLookup ?? (prefixes is null ? null : SelectPrefix(table, prefixes, database, stats));

        if (selected is not { } best)
            return false;

        match = new JoinEquiJoinIndexMatch(best.Index, PartsOf(best, bindings));
        return true;
    }

    /// <summary>
    /// Adds the equalities of <paramref name="predicate"/> that fix a column of <paramref name="right"/>
    /// to a constant. The constants go through the steps that a scan of the table applies to its filter:
    /// parameters resolve to their values and each constant converts to the type of its column. A
    /// constant that is NULL, or that keeps another type, cannot address a key and is left out. Its
    /// predicate still runs as a filter.
    /// </summary>
    public static void CollectConstants(
        BoundTableSource right,
        NodeAst? predicate,
        Dictionary<string, ColumnValue>? parameters,
        List<IndexProbeKeyPart> bindings)
    {
        if (predicate is null)
            return;

        PredicateAnalysis analysis = JoinEnumerator.StripAliasPrefix(PredicateAnalyzer.Analyze(predicate, parameters), right.Alias);

        if (analysis.IndexableComparisons.Count == 0)
            return;

        analysis = PredicateAnalyzer.CoerceConstantsForColumns(analysis, right.Table);

        foreach (AnalyzedComparison comparison in analysis.IndexableComparisons)
        {
            if (comparison.Operator != "=" || comparison.Constant.Type == ColumnType.Null)
                continue;

            foreach (TableColumnSchema column in right.Layout.Columns ?? [])
            {
                if (column.Type == comparison.Constant.Type
                    && string.Equals(column.Name, comparison.ColumnName, StringComparison.OrdinalIgnoreCase)
                    && SchemaElementStateRules.IsReadable(column))
                {
                    bindings.Add(IndexProbeKeyPart.FromConstant(column.Name, comparison.Constant));
                    break;
                }
            }
        }
    }

    /// <summary>
    /// True when the table has an index with more than one key column. A constant can extend a probe key
    /// only there, so a caller skips the constants of any other table.
    /// </summary>
    public static bool HasMultiColumnIndex(TableDescriptor table)
    {
        foreach (TableIndexSchema index in table.Indexes.Values)
        {
            if (index.Columns.Length > 1)
                return true;
        }

        return false;
    }

    /// <summary>
    /// Binds the leading key columns of <paramref name="index"/>, as many as <paramref name="bindings"/>
    /// has. False when the index cannot be probed; see the class summary for the rules.
    /// </summary>
    private static bool TryBind(TableDescriptor table, TableIndexSchema index, IReadOnlyList<IndexProbeKeyPart> bindings, out Candidate candidate)
    {
        candidate = default;

        // An index still being built online (Absent/DeleteOnly/WriteOnly or with non-Public key columns)
        // misses rows, so a probe of it would lose them.
        if (index.HasExpressions || !SchemaElementStateRules.IsReadableIndex(table.Schema, index))
            return false;

        int bound = 0;
        int firstLeftBinding = int.MaxValue;

        while (bound < index.Columns.Length && FindBinding(bindings, index.Columns[bound]) is var position and >= 0)
        {
            if (bindings[position].IsLeftBound)
                firstLeftBinding = Math.Min(firstLeftBinding, position);

            bound++;
        }

        if (firstLeftBinding == int.MaxValue)
            return false;

        if (!IndexScanSelector.UniqueIndexHoldsEveryQualifyingRow(table, index, byColumn: null, bound))
            return false;

        candidate = new Candidate(index, bound, firstLeftBinding);
        return true;
    }

    private static int FindBinding(IReadOnlyList<IndexProbeKeyPart> bindings, string column)
    {
        for (int i = 0; i < bindings.Count; i++)
        {
            if (string.Equals(bindings[i].RightColumn, column, StringComparison.OrdinalIgnoreCase))
                return i;
        }

        return -1;
    }

    private static IndexProbeKeyPart[] PartsOf(in Candidate candidate, IReadOnlyList<IndexProbeKeyPart> bindings)
    {
        IndexProbeKeyPart[] parts = new IndexProbeKeyPart[candidate.BoundColumns];

        for (int i = 0; i < parts.Length; i++)
            parts[i] = bindings[FindBinding(bindings, candidate.Index.Columns[i])];

        return parts;
    }

    /// <summary>
    /// The best of the candidates that read a range. The structural rules pick one index for each number
    /// of bound columns, and the row estimates then compare only those: from the most bound columns
    /// down, an index with fewer replaces the choice when it returns fewer rows for each probe.
    /// </summary>
    private static Candidate SelectPrefix(TableDescriptor table, List<Candidate> candidates, DatabaseDescriptor? database, StatisticsManager? stats)
    {
        int most = 0;
        foreach (Candidate candidate in candidates)
            most = Math.Max(most, candidate.BoundColumns);

        Candidate best = BestWithBoundColumns(candidates, most)!.Value;

        if (database is null || stats is null || candidates.Count == 1)
            return best;

        double? bestMatches = CostEstimator.KnownMatchesPerProbe(table, best.Index, best.BoundColumns, database, stats);

        for (int bound = most - 1; bound > 0 && bestMatches is not null; bound--)
        {
            if (BestWithBoundColumns(candidates, bound) is not { } other)
                continue;

            if (CostEstimator.KnownMatchesPerProbe(table, other.Index, bound, database, stats) is { } matches && matches < bestMatches.Value)
            {
                best = other;
                bestMatches = matches;
            }
        }

        return best;
    }

    private static Candidate? BestWithBoundColumns(List<Candidate> candidates, int bound)
    {
        Candidate? best = null;

        foreach (Candidate candidate in candidates)
        {
            if (candidate.BoundColumns != bound)
                continue;

            if (best is not { } current
                || (candidate.IsUnique != current.IsUnique ? candidate.IsUnique : IsNarrower(candidate, current)))
                best = candidate;
        }

        return best;
    }

    /// <summary>
    /// The tie rule between two indexes of one kind: fewer key columns, then the earlier join equality in
    /// the <c>ON</c>. On a full tie the first index of the catalog stays.
    /// </summary>
    private static bool IsNarrower(in Candidate candidate, in Candidate current) =>
        candidate.Index.Columns.Length != current.Index.Columns.Length
            ? candidate.Index.Columns.Length < current.Index.Columns.Length
            : candidate.FirstLeftBinding < current.FirstLeftBinding;
}
