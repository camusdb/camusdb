/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Numerics;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Statistics;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// System-R–style bottom-up dynamic program that selects the cheapest left-deep order for an
/// inner-join tree. For each subset of tables it keeps the cheapest plan, built from the cheapest
/// plan of the subset without one table plus one join step.
///
/// <para>The search runs over a <see cref="JoinGraph"/>, so tables connect through conjuncts,
/// not through whole <c>ON</c> clauses, and the cross-table conjuncts of <c>WHERE</c> count too.
/// A step is a candidate only when the new table connects to the tables before it; the DP never
/// costs a cross product. The winning order is built through <see cref="JoinGraph.BuildTree"/>,
/// which puts each conjunct at the join where its last table enters.</para>
///
/// <para>Cost model:</para>
/// <list type="bullet">
///   <item>First table: the cost of the scan that the builder makes for it (a full scan with the
///   pushed filter in memory, or an index range or IN-list scan when the access-path optimizer
///   would build one).</item>
///   <item>Join step: <see cref="CostEstimator.JoinStepCost"/>, with the operator that the builder
///   selects for the conjuncts that the step attaches. The right input of a join is read with a
///   full scan, so its read cost is its table row count, whatever filter it has. A hash step counts
///   the size of its left input, which is the intermediate result of the steps before it, so the
///   total of a plan is the scan costs plus the size of each intermediate result. An index-lookup
///   step counts one probe for each distinct left key and the rows each probe returns
///   (<see cref="IndexLookupProfile"/>, built once for each set of predicates that can drive a
///   lookup, see <see cref="StepOperatorSource"/>). The distinct keys of a step are bounded by the
///   smallest estimate of any subset of its left tables that contains the key's table, or a table
///   with a column equal to the key (<see cref="CostInputs.MinRowsContaining"/>): a join after that table multiplies its rows,
///   and the memo answers the repeats.</item>
///   <item>Builder agreement: <see cref="EstimateSteps"/> hands the builder the left rows, right
///   rows and right read cost of each join, and the builder selects the operator from them through
///   <see cref="CostEstimator.SelectJoinStepOperator"/>, the rule the step cost uses. The plan
///   therefore has the operators the order was costed with (merge join excepted: the builder can
///   still prefer it, and the DP does not model it).</item>
///   <item>Ties: candidates are tried from the last declared table to the first, and a candidate
///   replaces the current best only when it is strictly cheaper. The declared order is the first
///   candidate for each prefix set, so two orders of equal cost keep the order the user wrote.</item>
/// </list>
///
/// <para>Row estimates: <see cref="EstimateSubsetRows"/> gives one estimate for each subset of
/// tables, from the subset alone. A dynamic program over subsets is correct only when "the best
/// plan for set S" has one meaning, which needs the same row estimate for every plan of S.</para>
///
/// <para>Scope and fallbacks:</para>
/// <list type="bullet">
///   <item>Left-deep plans only.</item>
///   <item>Inner joins only. When <see cref="JoinGraph.TryBuild"/> refuses the tree (an outer
///   join, a subquery in an <c>ON</c>, an identifier it cannot resolve), the heuristic
///   <see cref="JoinOrderOptimizer"/> plans it with whole predicates.</item>
///   <item>A volatile <c>ON</c> conjunct sets an order boundary: no order joins another table
///   between the tables of its scope (see <see cref="JoinGraph"/>).</item>
///   <item>At most <see cref="MaxTablesForEnumeration"/> tables, and at most
///   <see cref="MaxCostedStepsForEnumeration"/> costed steps: the search visits only the subsets
///   an order can reach, and a join whose reachable subsets exceed the budget gets the greedy
///   order of <see cref="GreedyOrder"/> instead. A wider join, and a query whose predicates need a
///   cross product, go to the heuristic, which repairs an avoidable cross product
///   (<see cref="JoinOrderOptimizer.ChooseWithGraph"/>).</item>
///   <item>Merge join and interesting orders are not modeled.</item>
/// </list>
///
/// <para>Gated by <see cref="CamusDBOptions.CostBasedJoinOrderEnabled"/> (default true). With the
/// flag off the planner uses the heuristic only.</para>
/// </summary>
internal static class JoinEnumerator
{
    /// <summary>
    /// The widest join the search plans: the subset masks of the row estimates are <c>int</c>s,
    /// so a leaf is a bit below the sign. A wider join takes the heuristic order.
    /// </summary>
    internal const int MaxTablesForEnumeration = 30;

    /// <summary>
    /// Up to this many leaves the row estimate of every subset is computed up front, 2^n values
    /// in one array: cheaper than estimating the reachable subsets one by one while the array is
    /// small. Above it the search estimates each subset when it first reaches it.
    /// </summary>
    private const int MaxTablesForDenseEstimates = 12;

    /// <summary>
    /// The join steps the dynamic program may cost for one query before it stops and the greedy
    /// order of <see cref="GreedyOrder"/> takes over. The count depends only on the join graph,
    /// so the same query takes the same path every time. A step costs well under a microsecond;
    /// the budget keeps the search at tens of milliseconds on the widest joins. A star of 17
    /// tables around one center reaches about 65,000 subsets and costs about half a million
    /// steps, inside the budget; a star of 20 would not be.
    /// </summary>
    internal const long MaxCostedStepsForEnumeration = 2_000_000;

    /// <summary>
    /// One edge that names a table, seen from that table as the right input of a step: whether the
    /// builder can use the edge as a hash or merge key, and then the bit of its right column among the
    /// index columns of the leaf; zero for an expression or a column in no index, which no probe binds.
    /// </summary>
    private readonly record struct StepEdge(ulong Mask, bool EquiKey, ulong Column);

    /// <summary>
    /// One predicate that can bind a key column of an index probe into a leaf: the leaves that must be in
    /// the tree before it applies (none for a pushed filter), and the number of its column among the
    /// index columns of the leaf.
    /// </summary>
    private readonly record struct ProbeBinding(ulong Mask, int Column, IndexProbeKeyPart Part);

    /// <summary>
    /// Which operators the builder can use for one step: whether a conjunct is an equi-key, the index
    /// probe it would run (null when it has none), and the leaves whose rows bound the distinct keys of
    /// that probe, as a mask; zero when not known.
    /// </summary>
    private readonly record struct StepOperators(bool EquiKey, IndexLookupProfile? IndexLookup, ulong KeyLeaves);

    /// <summary>
    /// One priced probe: its profile (null when no index can be probed), the leaves that bound its distinct
    /// keys, the index columns it binds, one bit each, and whether an index hint forces it.
    /// </summary>
    private readonly record struct PricedProbe(IndexLookupProfile? Lookup, ulong KeyLeaves, ulong Columns, bool Forced);

    /// <summary>What <see cref="StepOperatorSource"/> reads to price a probe, one instance for each graph.</summary>
    private sealed record ProbePricing(
        JoinGraph Graph,
        BoundSelectQuery Bound,
        DatabaseDescriptor Database,
        StatisticsManager Stats,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? LeafKeys,
        IReadOnlyDictionary<(int Leaf, string Column), ulong> ClassLeaves);

    /// <summary>
    /// The operators the builder can use when one leaf joins the leaves before it, for any set of those
    /// leaves. A probe of an index with several key columns can take each column from another conjunct, so
    /// the choice depends on all the conjuncts that a step attaches and not on one of them. The choice is
    /// the builder's own (<see cref="JoinIndexProbeSelector.TrySelect"/>).
    ///
    /// <para>The search asks for one leaf many times, once for each set of leaves before it, but only the
    /// first available predicate of each index column matters. The answers are kept by that set of
    /// predicates (<see cref="answers"/>), so a table that many others join on one column prices one probe
    /// for each of them and not one for each subset. A repeated question allocates nothing.</para>
    /// </summary>
    private sealed class StepOperatorSource(BoundTableSource? table, ProbePricing pricing)
    {
        /// <summary>One bit for each binding in the key of <see cref="answers"/>; later bindings are not priced.</summary>
        private const int MaxBindings = 64;

        private readonly List<StepEdge> edges = [];

        /// <summary>
        /// The join equalities in pool order, which is the order they have in the <c>ON</c> of a step, then
        /// the constants (<see cref="AddConstants"/>): the order <see cref="JoinIndexProbeSelector"/> expects.
        /// </summary>
        private readonly List<ProbeBinding> bindings = [];

        private readonly Dictionary<ulong, PricedProbe> answers = [];

        /// <summary>The key columns of the table's indexes, numbered; null for a table with no index or a derived table.</summary>
        private readonly Dictionary<string, int>? indexColumns = table is null ? null : NumberIndexColumns(table.Table);

        /// <summary>True when a constant can extend a probe key of this leaf.</summary>
        public bool TakesConstants => table is not null && JoinIndexProbeSelector.HasMultiColumnIndex(table.Table);

        /// <summary>Adds an edge; <paramref name="equiKeyColumn"/> is its right column, null when the edge is no equi-key.</summary>
        public void AddEdge(ulong mask, string? equiKeyColumn)
        {
            ulong column = equiKeyColumn is not null && indexColumns is not null && indexColumns.TryGetValue(equiKeyColumn, out int number)
                ? 1UL << number
                : 0;

            edges.Add(new StepEdge(mask, equiKeyColumn is not null, column));
        }

        public void AddEquality(ulong mask, NodeAst conjunct)
        {
            if (table is not null && JoinEquiJoinAnalyzer.TryMatchProbeEquality(conjunct, table, pricing.Bound, out IndexProbeKeyPart part))
                Add(mask, part);
        }

        /// <summary>
        /// Adds the constants that <paramref name="predicate"/> fixes columns of the leaf to. Called after
        /// every join equality of the leaf was added, because an equality wins over a constant on the same
        /// column and the first binding of a column is the one a probe uses.
        /// </summary>
        public void AddConstants(ulong mask, NodeAst? predicate, Dictionary<string, ColumnValue>? parameters)
        {
            List<IndexProbeKeyPart> constants = [];
            JoinIndexProbeSelector.CollectConstants(table!, predicate, parameters, constants);

            foreach (IndexProbeKeyPart part in constants)
                Add(mask, part);
        }

        private void Add(ulong mask, IndexProbeKeyPart part)
        {
            if (indexColumns is not null && indexColumns.TryGetValue(part.RightColumn, out int column) && bindings.Count < MaxBindings)
                bindings.Add(new ProbeBinding(mask, column, part));
        }

        /// <summary>
        /// The operators of the step that adds this leaf and gives <paramref name="union"/>: the conjuncts
        /// that the step attaches are the ones that name the leaf and lie inside the union. A probe that an
        /// index hint forces leaves no equi-key, because the builder then runs the probe whatever a hash
        /// join would cost.
        /// </summary>
        public StepOperators Of(ulong union)
        {
            bool equiKey = false;

            foreach (StepEdge edge in edges)
                equiKey |= edge.EquiKey && (edge.Mask & ~union) == 0;

            ulong available = 0;
            ulong columns = 0;
            bool leftBound = false;

            for (int i = 0; i < bindings.Count; i++)
            {
                ProbeBinding binding = bindings[i];
                ulong column = 1UL << binding.Column;

                if ((binding.Mask & ~union) != 0 || (columns & column) != 0)
                    continue;

                columns |= column;
                available |= 1UL << i;
                leftBound |= binding.Part.IsLeftBound;
            }

            if (!leftBound)
                return new StepOperators(equiKey, null, 0);

            if (!answers.TryGetValue(available, out PricedProbe answer))
                answers[available] = answer = Price(available);

            IndexLookupProfile? lookup = answer.Lookup;

            // An equality on a column the probe does not bind is not part of the kept answer, because its
            // column can be in no index and then has no bit in the key of the answer.
            if (lookup is { } probe && HasResidualEquality(union, answer.Columns))
                lookup = probe with { ResidualEquality = true };

            return new StepOperators(equiKey && !answer.Forced, lookup, answer.KeyLeaves);
        }

        private bool HasResidualEquality(ulong union, ulong boundColumns)
        {
            foreach (StepEdge edge in edges)
            {
                if (edge.EquiKey && (edge.Mask & ~union) == 0 && (edge.Column & boundColumns) == 0)
                    return true;
            }

            return false;
        }

        private PricedProbe Price(ulong available)
        {
            List<IndexProbeKeyPart> parts = new(BitOperations.PopCount(available));

            for (; available != 0; available &= available - 1)
                parts.Add(bindings[BitOperations.TrailingZeroCount(available)].Part);

            if (!JoinIndexProbeSelector.TrySelect(table!, parts, pricing.Database, pricing.Stats, out JoinEquiJoinIndexMatch match))
                return default;

            List<JoinProbeLeftKey> leftKeys = [];
            ulong keyLeaves = ulong.MaxValue;
            ulong columns = 0;

            foreach (IndexProbeKeyPart part in match.KeyParts)
            {
                columns |= 1UL << indexColumns![part.RightColumn];

                if (part.LeftLookupColumn is not { } lookup)
                    continue;

                // The left column is qualified; its table bounds the distinct keys.
                int dot = lookup.IndexOf('.');
                string alias = dot > 0 ? lookup[..dot] : "";
                string column = dot > 0 ? lookup[(dot + 1)..] : lookup;
                TableDescriptor? leftTable = dot > 0 ? FindTableDescriptor(alias, pricing.Bound) : null;
                leftKeys.Add(new JoinProbeLeftKey(alias, leftTable, column));

                // A leaf bounds the distinct keys when one row of it fixes the value of every left column
                // of the key: the leaf of the column, or a leaf with a column equal to it.
                int leaf = leftTable is not null ? pricing.Graph.LeafOf(alias) : -1;
                ulong leaves = 0;
                if (leaf >= 0 && !pricing.ClassLeaves.TryGetValue((leaf, column.ToLowerInvariant()), out leaves))
                    leaves = 1UL << leaf;

                keyLeaves &= leaves;
            }

            IndexLookupProfile profile = CostEstimator.EstimateIndexLookupProfile(
                table!.Table, match.Index, match.KeyParts.Count, leftKeys, pricing.Database, pricing.Stats,
                leftKeys.Count == 1 ? KnownKeys(pricing.LeafKeys, leftKeys[0].Alias, leftKeys[0].Column) : null);

            return new PricedProbe(profile, keyLeaves, columns, match.Forced);
        }

        /// <summary>
        /// Numbers the distinct key columns of the table's indexes. A column past the bits of the column
        /// mask gets no number, and its predicates are then not priced.
        /// </summary>
        private static Dictionary<string, int>? NumberIndexColumns(TableDescriptor descriptor)
        {
            Dictionary<string, int>? numbers = null;

            foreach (TableIndexSchema index in descriptor.Indexes.Values)
            {
                foreach (string column in index.Columns)
                {
                    numbers ??= new(StringComparer.OrdinalIgnoreCase);
                    if (numbers.Count < MaxBindings)
                        numbers.TryAdd(column, numbers.Count);
                }
            }

            return numbers;
        }
    }

    /// <summary>
    /// The inputs of the cost model for one graph, computed once and shared by the dynamic program
    /// and <see cref="EstimateSteps"/>, so the estimates that the builder receives are the ones the
    /// order was chosen with.
    /// </summary>
    private sealed class CostInputs
    {
        /// <summary>Cost of the scan when the leaf is the first input: the builder can use an index leaf there.</summary>
        public required double[] FirstLeafCost { get; init; }

        /// <summary>
        /// Cost of reading the leaf as the right input of a join. A hash or nested-loop join reads
        /// its right table through the same index leaf the leaf would get as the first input
        /// (<c>JoinQueryPlanner.AttachRightAccessPath</c>), so this is the same cost as
        /// <see cref="FirstLeafCost"/>: the index cost when the pushed filter drives an index, the
        /// table's row count otherwise.
        /// </summary>
        public required double[] RightScanCost { get; init; }

        /// <summary>Rows the leaf returns after its pushed filter.</summary>
        public required double[] LeafRows { get; init; }

        /// <summary>
        /// Row estimate of each subset, from <see cref="EstimateSubsetRows"/>, or null when the
        /// inputs serve a cache replay. The dynamic program reads every subset, so it gets the
        /// dense array; a replay reads only the prefixes of one known order, so it computes those
        /// alone through <see cref="RowsOf"/> instead of all 2^n.
        /// </summary>
        public required double[]? SubsetRows { get; init; }

        /// <summary>The selectivity model <see cref="EstimateMaskRows"/> reads for one subset.</summary>
        public required SelectivityModel Selectivity { get; init; }

        /// <summary>The operators each leaf allows as the right input of a step, by leaf index.</summary>
        public required StepOperatorSource[] StepOperators { get; init; }

        /// <summary>
        /// How each leaf's rows were estimated, by leaf index, when the planner traces estimates;
        /// null otherwise, and then no step records a trace either. An entry is null for a leaf whose
        /// rows need no explanation beyond its count.
        /// </summary>
        public EstimateTrace?[]? LeafTraces { get; init; }

        /// <summary>
        /// The row estimate of the subset <paramref name="mask"/>: from the dense array when there is
        /// one, otherwise computed alone. Both use <see cref="EstimateMaskRows"/>, so the value is the
        /// same bit for bit.
        /// </summary>
        public double RowsOf(int mask) =>
            SubsetRows is { } dense ? dense[mask] : EstimateMaskRows(mask, LeafRows, Selectivity, [], []);

        /// <summary><see cref="RowsOf(int)"/> with scratch lists a caller that loops reuses.</summary>
        public double RowsOf(int mask, List<long?> counts, List<int> members) =>
            SubsetRows is { } dense ? dense[mask] : EstimateMaskRows(mask, LeafRows, Selectivity, counts, members);

        /// <summary>
        /// For each leaf, the smallest row estimate over the subsets that contain it, indexed by
        /// subset mask (<see cref="MinRowsContaining"/>); built from the dense array on the first
        /// request for the leaf, so a leaf that drives no lookup costs nothing.
        /// </summary>
        private double[]?[]? minRowsContaining;

        /// <summary>
        /// The smallest row estimate of any subset of <paramref name="mask"/> that contains
        /// <paramref name="leaf"/>: a bound on the distinct rows of the leaf's table, and so on the
        /// distinct keys of any of its columns, in the join of <paramref name="mask"/>. A join step
        /// multiplies the rows of the tables before it but adds no row of theirs, so the rows of
        /// one table that an intermediate result still holds are at most the size of the smallest
        /// join of a subset that includes the table. Positive infinity (no bound) without the dense
        /// array: the bound reads every subset, and the sparse search estimates only the subsets it
        /// reaches.
        /// </summary>
        public double MinRowsContaining(int mask, int leaf)
        {
            if (SubsetRows is not { } rows)
                return double.PositiveInfinity;

            minRowsContaining ??= new double[LeafRows.Length][];
            double[] table = minRowsContaining[leaf] ??= MinRowsContainingTable(rows, LeafRows.Length, leaf);
            return table[mask];
        }
    }

    /// <summary>
    /// For each mask, the minimum of <paramref name="rows"/> over the subsets of the mask that
    /// contain <paramref name="leaf"/>; positive infinity for a mask without the leaf. One pass
    /// for each other leaf <c>i</c>, over the masks that hold both leaves (the sub-masks of the
    /// rest, enumerated downward): after it, an entry holds the minimum over the subsets that
    /// differ from its mask in the leaves passed so far. Internal for tests.
    /// </summary>
    internal static double[] MinRowsContainingTable(double[] rows, int n, int leaf)
    {
        double[] table = new double[rows.Length];
        int leafBit = 1 << leaf;
        int all = (1 << n) - 1;

        for (int mask = 0; mask < table.Length; mask++)
            table[mask] = (mask & leafBit) != 0 ? rows[mask] : double.PositiveInfinity;

        for (int i = 0; i < n; i++)
        {
            if (i == leaf)
                continue;

            int bit = 1 << i;
            int both = leafBit | bit;
            int rest = all & ~both;

            for (int sub = rest; ; sub = (sub - 1) & rest)
            {
                int mask = sub | both;
                if (table[mask ^ bit] < table[mask])
                    table[mask] = table[mask ^ bit];

                if (sub == 0)
                    break;
            }
        }

        return table;
    }

    /// <summary>
    /// The cheapest plan the search found for one reachable subset, with the subset's row
    /// estimate, computed once when the subset is first reached and read by every step that
    /// extends it.
    /// </summary>
    private struct Subplan
    {
        public double Cost;
        public int BackLeft;
        public int BackLeaf;
        public double Rows;
    }

    /// <summary>
    /// The inputs of a subset row estimate that do not depend on the subset: the pair and edge
    /// groups with their selectivities, and the column equivalence classes. Built once per plan by
    /// <see cref="BuildSelectivityGroups"/>.
    /// </summary>
    /// <param name="GroupFactors">The recorded factor of each group, parallel to <paramref name="Groups"/>; null when the planner does not trace estimates.</param>
    private sealed record SelectivityModel(
        List<(ulong Mask, double Selectivity)> Groups,
        List<EquivalenceClass> Classes,
        Dictionary<(int Leaf, string Column), ulong> ClassLeaves,
        List<EstimateFactor>? GroupFactors = null);

    /// <summary>
    /// Returns the cheapest left-deep join tree for <paramref name="root"/>, the filter that stays
    /// after its last join, and the estimates of each join for the builder. When the search
    /// exceeds <see cref="MaxCostedStepsForEnumeration"/> steps, the tree is the greedy order of
    /// <see cref="GreedyOrder"/>, costed the same way. Falls back to
    /// <see cref="JoinOrderOptimizer"/> when the graph refuses the tree, when it has more than
    /// <see cref="MaxTablesForEnumeration"/> tables, or when no order avoids a cross product.
    /// </summary>
    /// <param name="leafParameters">
    /// The statement's parameters, clock values included, or null. A leaf filter on a placeholder or
    /// on <c>now()</c> is costed as the index leaf the builder will make from the same values.
    /// </param>
    /// <param name="leafKeys">
    /// The rows that the filters of small dimension leaves keep, read at plan time
    /// (<see cref="PlanTimeLeafLookup"/>), by alias; or null. A leaf with an entry is estimated at
    /// its kept rows, and a probe through one of its key columns at the keys' own shares of the
    /// probed column.
    /// </param>
    /// <param name="traceEstimates">
    /// True to record how each leaf and each join was estimated (<see cref="JoinStepEstimate.Trace"/>),
    /// for <c>EXPLAIN (ANALYZE)</c>; the normal path passes false and allocates nothing for it.
    /// </param>
    public static JoinOrderChoice Enumerate(
        QuerySource root,
        BoundSelectQuery bound,
        JoinPredicatePushdown.Result pushdown,
        DatabaseDescriptor database,
        StatisticsManager stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? leafParameters = null,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys = null,
        bool traceEstimates = false,
        bool keepBoundedLeaves = false)
    {
        JoinGraph? graph = JoinGraph.TryBuild(root, bound, pushdown.PostJoinConjuncts);

        if (graph is null)
            return JoinOrderOptimizer.ChooseWithGraph(root, bound, pushdown, graph: null);

        if (graph.LeafCount <= 1)
            return JoinOrderChoice.WholePredicate(root, pushdown);

        if (graph.LeafCount > MaxTablesForEnumeration)
            return JoinOrderOptimizer.ChooseWithGraph(root, bound, pushdown, graph);

        CostInputs inputs = ComputeCostInputs(graph, bound, pushdown, database, stats, options, leafParameters,
            denseSubsets: graph.LeafCount <= MaxTablesForDenseEstimates, leafKeys: leafKeys, traceEstimates: traceEstimates, keepBoundedLeaves: keepBoundedLeaves);
        long budget = stats.JoinSearchStepBudgetForTesting ?? MaxCostedStepsForEnumeration;
        int[]? order = FindCheapestOrder(graph, inputs, budget, out long costedSteps, out bool overBudget);
        bool greedy = false;

        if (overBudget)
        {
            order = GreedyOrder(graph, inputs, ref costedSteps);
            greedy = order is not null;
        }

        // The fallbacks keep the count: the search ran, and its work is what the count reports.
        if (order is null)
            return JoinOrderOptimizer.ChooseWithGraph(root, bound, pushdown, graph) with { CostedJoinSteps = costedSteps };

        // A wrong conjunct count keeps the original tree: a conjunct evaluated zero or two times
        // changes the rows.
        QuerySource? tree = graph.BuildTree(order);

        return tree is null
            ? JoinOrderChoice.WholePredicate(root, pushdown) with { CostedJoinSteps = costedSteps }
            : JoinOrderChoice.CostBased(tree, graph, EstimateSteps(graph, order, tree, inputs), costedSteps, greedy);
    }

    /// <summary>
    /// The estimates of each join of <paramref name="tree"/>, a tree that
    /// <see cref="JoinGraph.BuildTree"/> built for <paramref name="order"/>: the rows of its left
    /// input (the subset estimate of the tables before it), the rows and the read cost of its right
    /// input, and the operator the dynamic program costed. The builder selects the operator from the
    /// same numbers through the same rule (<see cref="CostEstimator.SelectJoinStepOperator"/>), so
    /// the plan has the operators the order was chosen for. The plan-cache replay of a cost-based
    /// order calls this too, so a hit gets the operators of the miss; it passes the distinct-key
    /// bounds the miss stored (<paramref name="keyRowsBounds"/>, one for each join of the spine,
    /// bottom first), because the bound reads the estimate of every subset and a replay estimates
    /// only the prefixes of its order.
    /// </summary>
    internal static IReadOnlyDictionary<JoinSource, JoinStepEstimate> EstimateSteps(
        JoinGraph graph,
        IReadOnlyList<int> order,
        QuerySource tree,
        BoundSelectQuery bound,
        JoinPredicatePushdown.Result pushdown,
        DatabaseDescriptor database,
        StatisticsManager stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? leafParameters = null,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys = null,
        IReadOnlyList<double>? keyRowsBounds = null,
        bool traceEstimates = false,
        bool keepBoundedLeaves = false) =>
        EstimateSteps(graph, order, tree,
            ComputeCostInputs(graph, bound, pushdown, database, stats, options, leafParameters, denseSubsets: false, leafKeys: leafKeys, traceEstimates: traceEstimates, keepBoundedLeaves: keepBoundedLeaves),
            keyRowsBounds);

    /// <param name="keyRowsBounds">
    /// The distinct-key bound of each step, from the plan cache, or null to read it from
    /// <paramref name="inputs"/> (positive infinity without the dense array). A list whose length is
    /// not the number of steps is ignored.
    /// </param>
    private static IReadOnlyDictionary<JoinSource, JoinStepEstimate> EstimateSteps(
        JoinGraph graph,
        IReadOnlyList<int> order,
        QuerySource tree,
        CostInputs inputs,
        IReadOnlyList<double>? keyRowsBounds = null)
    {
        // The joins of the left spine, bottom first: join k adds order[k].
        List<JoinSource> joins = [];
        QuerySource current = tree;

        while (current is JoinSource join)
        {
            joins.Add(join);
            current = join.Left;
        }

        joins.Reverse();

        Dictionary<JoinSource, JoinStepEstimate> steps = new(joins.Count, ReferenceEqualityComparer.Instance);
        IReadOnlyList<double>? cachedBounds = keyRowsBounds is { } list && list.Count == order.Count - 1 ? list : null;
        int prefix = 1 << order[0];

        for (int k = 1; k < order.Count && k - 1 < joins.Count; k++)
        {
            int leaf = order[k];
            (bool equiKey, IndexLookupProfile? indexLookup, ulong keyLeaves) = inputs.StepOperators[leaf].Of((ulong)(prefix | (1 << leaf)));
            double keyRows = cachedBounds is not null ? cachedBounds[k - 1] : KeyRowsBound(inputs, keyLeaves, prefix);
            indexLookup = ApplyKeyRowsBound(indexLookup, keyRows);

            double leftRows = inputs.RowsOf(prefix);
            double rightRows = inputs.LeafRows[leaf];
            double rightScanCost = inputs.RightScanCost[leaf];

            steps[joins[k - 1]] = new JoinStepEstimate(
                leftRows,
                rightRows,
                rightScanCost,
                indexLookup,
                CostEstimator.SelectJoinStepOperator(leftRows, rightRows, rightScanCost, equiKey, indexLookup),
                inputs.RowsOf(prefix | (1 << leaf)),
                keyRows,
                inputs.LeafTraces is null ? null : DescribeSubset(graph, inputs, prefix | (1 << leaf), leaf, prefix));

            prefix |= 1 << leaf;
        }

        return steps;
    }

    /// <summary>
    /// The trace of one subset estimate, for a join step that adds <paramref name="stepLeaf"/> to
    /// the tables of <paramref name="prefix"/>: the leaves of the subset with their own traces, the
    /// groups the subset covers with their factors, and the column classes over its members with
    /// their pair selectivities, in the order <see cref="EstimateMaskRows"/> multiplies them. The
    /// dominant rule is the smallest factor the step brought in (a group or a class pair that names
    /// the new leaf); a step that brought none is a cross product.
    /// </summary>
    private static EstimateTrace DescribeSubset(JoinGraph graph, CostInputs inputs, int mask, int stepLeaf, int prefix)
    {
        SelectivityModel selectivity = inputs.Selectivity;
        EstimateTrace trace = new()
        {
            Formula = EstimateFormula.JoinSearch,
            Mask = (ulong)mask,
            StepLeaf = stepLeaf,
            BaseRows = inputs.RowsOf(prefix),
            RightRows = inputs.LeafRows[stepLeaf],
            Estimate = inputs.RowsOf(mask),
            Leaves = [],
            Groups = [],
            Classes = [],
        };

        for (int leaf = 0; leaf < inputs.LeafRows.Length; leaf++)
        {
            if ((mask & (1 << leaf)) == 0)
                continue;

            trace.Leaves.Add(new EstimateLeafTrace
            {
                Leaf = leaf,
                Alias = graph.Leaves[leaf].Alias,
                Rows = inputs.LeafRows[leaf],
                Trace = inputs.LeafTraces![leaf],
            });
        }

        EstimateRule dominant = EstimateRule.JoinCross;
        double smallest = double.PositiveInfinity;
        ulong stepBit = 1UL << stepLeaf;

        for (int g = 0; g < selectivity.Groups.Count; g++)
        {
            (ulong groupMask, _) = selectivity.Groups[g];
            if ((groupMask & ~(ulong)mask) != 0)
                continue;

            EstimateFactor factor = selectivity.GroupFactors![g];
            trace.Groups.Add(new EstimateGroupTrace { Mask = groupMask, Factor = factor });

            if ((groupMask & stepBit) != 0 && factor.Selectivity < smallest)
            {
                smallest = factor.Selectivity;
                dominant = factor.Rule;
            }
        }

        foreach (EquivalenceClass equivalence in selectivity.Classes)
        {
            List<EstimateClassMember> members = [];
            List<int> positions = [];
            for (int member = 0; member < equivalence.Leaves.Count; member++)
            {
                (int leaf, long? distinct, bool skewed, double nonNull) = equivalence.Leaves[member];
                if ((mask & (1 << leaf)) == 0)
                    continue;

                members.Add(new EstimateClassMember { Leaf = leaf, Distinct = distinct, Skewed = skewed, NonNull = nonNull });
                positions.Add(member);
            }

            if (members.Count < 2)
                continue;

            List<EstimateClassPair>? pairs = null;
            if (equivalence.PairSelectivity is { } matrix)
            {
                pairs = [];
                for (int i = 0; i < positions.Count; i++)
                {
                    for (int j = i + 1; j < positions.Count; j++)
                    {
                        EstimateRule rule = equivalence.PairRules?[positions[i], positions[j]] ?? EstimateRule.ClassPairTextbook;
                        double sel = matrix[positions[i], positions[j]];
                        pairs.Add(new EstimateClassPair
                        {
                            I = i,
                            J = j,
                            Rule = rule,
                            Selectivity = sel,
                            Textbook = equivalence.PairTextbook?[positions[i], positions[j]] ?? sel,
                        });

                        bool namesStep = members[i].Leaf == stepLeaf || members[j].Leaf == stepLeaf;
                        if (namesStep && sel < smallest)
                        {
                            smallest = sel;
                            dominant = rule;
                        }
                    }
                }
            }
            else if (dominant == EstimateRule.JoinCross)
            {
                // A class without a pair matrix prices the new member at 1 / d or the fallback.
                bool anyCount = false;
                foreach (EstimateClassMember m in members)
                    anyCount |= m.Distinct is > 0;
                dominant = anyCount ? EstimateRule.ClassTextbook : EstimateRule.ClassFallback;
            }

            trace.Classes.Add(new EstimateClassTrace { Members = members, Pairs = pairs });
        }

        trace.Rule = dominant;
        return trace;
    }

    /// <param name="denseSubsets">
    /// True to estimate every subset up front, for the dynamic program and for the distinct-key
    /// bound of the lookup steps. False above the dense cap, where the search estimates each subset
    /// it reaches, and for a cache replay, which reads only the n prefixes of its order, which
    /// <see cref="CostInputs.RowsOf"/> then computes one by one.
    /// </param>
    private static CostInputs ComputeCostInputs(
        JoinGraph graph,
        BoundSelectQuery bound,
        JoinPredicatePushdown.Result pushdown,
        DatabaseDescriptor database,
        StatisticsManager stats,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? leafParameters = null,
        bool denseSubsets = true,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys = null,
        bool traceEstimates = false,
        bool keepBoundedLeaves = false)
    {
        int n = graph.LeafCount;

        double[] firstLeafCost = new double[n];
        double[] rightScanCost = new double[n];
        double[] leafRows = new double[n];
        EstimateTrace?[]? leafTraces = traceEstimates ? new EstimateTrace?[n] : null;

        for (int i = 0; i < n; i++)
        {
            string alias = graph.Leaves[i].Alias;
            EstimateTrace? leafTrace = traceEstimates ? new EstimateTrace() : null;
            EstimateLeaf(alias, pushdown, bound, database, stats, out firstLeafCost[i], out long rows, options, leafParameters, leafTrace, keepBoundedLeaves);

            // The rows a plan-time lookup counted are the rows; the scan still costs its read.
            if (leafKeys is not null && leafKeys.TryGetValue(alias, out PlanTimeLeafKeys? known))
            {
                rows = Math.Max(1L, known.RowCount);
                if (leafTrace is not null)
                {
                    leafTrace = new EstimateTrace { Rule = EstimateRule.LeafLookup };
                    leafTrace.Complete(EstimateFormula.Fixed, rows, rows);
                }
            }

            leafRows[i] = rows;
            rightScanCost[i] = firstLeafCost[i];
            if (leafTraces is not null)
                leafTraces[i] = leafTrace;
        }

        SelectivityModel selectivity = BuildSelectivityGroups(graph, bound, database, stats, leafKeys, traceEstimates);

        return new CostInputs
        {
            FirstLeafCost = firstLeafCost,
            RightScanCost = rightScanCost,
            LeafRows = leafRows,
            SubsetRows = denseSubsets ? EstimateAllSubsets(n, leafRows, selectivity) : null,
            Selectivity = selectivity,
            StepOperators = BuildStepOperators(new ProbePricing(graph, bound, database, stats, leafKeys, selectivity.ClassLeaves), pushdown, leafParameters),
            LeafTraces = leafTraces,
        };
    }

    /// <summary>The known values of <paramref name="column"/> of the leaf <paramref name="alias"/>, or null.</summary>
    private static IReadOnlyList<ColumnValue>? KnownKeys(IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys, string alias, string column) =>
        leafKeys is not null && leafKeys.TryGetValue(alias, out PlanTimeLeafKeys? keys) ? keys.ValuesOf(column) : null;

    /// <summary>
    /// Runs the dynamic program and returns the leaf order of the cheapest plan, or null when no
    /// order avoids a cross product. A subset that breaks an order boundary of the graph
    /// (<see cref="JoinGraph.RespectsBoundaries"/>) is never a plan, so no order crosses one.
    /// Internal for tests.
    /// </summary>
    internal static int[]? FindCheapestOrder(
        JoinGraph graph,
        BoundSelectQuery bound,
        JoinPredicatePushdown.Result pushdown,
        DatabaseDescriptor database,
        StatisticsManager stats,
        CamusDBOptions options) =>
        FindCheapestOrder(graph, ComputeCostInputs(graph, bound, pushdown, database, stats, options), MaxCostedStepsForEnumeration, out _, out _);

    /// <summary>
    /// The dynamic program over left-deep orders, over the subsets an order can reach only: a
    /// subset of size <c>k</c> is a candidate when some reachable subset of size <c>k − 1</c>
    /// extends it through an edge, so the work is the number of (left subset, right leaf) pairs
    /// that connect, not <c>n · 2^n</c>. The candidates of a size are costed in ascending mask
    /// order and the leaves of each from the last declared to the first, with a strict comparison,
    /// so the declared order is the first candidate of each set and wins a tie; that is the order
    /// of a walk over all masks, so the plan is the one that walk would find. <paramref
    /// name="costedSteps"/> is the number of join steps costed, which depends only on the graph and
    /// so repeats between runs of the same query. The search stops and sets <paramref
    /// name="overBudget"/> when the count passes <paramref name="maxCostedSteps"/>; null then, as
    /// when no order avoids a cross product. A subset that breaks an order boundary of the graph
    /// (<see cref="JoinGraph.RespectsBoundaries"/>) is never a plan, so no order crosses one.
    /// </summary>
    private static int[]? FindCheapestOrder(JoinGraph graph, CostInputs inputs, long maxCostedSteps, out long costedSteps, out bool overBudget)
    {
        costedSteps = 0;
        overBudget = false;
        int n = graph.LeafCount;
        Dictionary<int, Subplan> best = new();
        List<int> level = new(n);
        List<int> nextLevel = [];
        HashSet<int> reached = [];
        List<long?> counts = [];
        List<int> members = [];

        for (int i = 0; i < n; i++)
        {
            if (!graph.RespectsBoundaries(1UL << i))
                continue;

            int mask = 1 << i;
            best[mask] = new Subplan { Cost = inputs.FirstLeafCost[i], BackLeaf = i, Rows = inputs.RowsOf(mask, counts, members) };
            level.Add(mask);
        }

        for (int k = 2; k <= n; k++)
        {
            reached.Clear();

            foreach (int left in level)
            {
                for (int bit = 0; bit < n; bit++)
                {
                    int leafBit = 1 << bit;
                    if ((left & leafBit) != 0 || !graph.Connects((ulong)left, bit))
                        continue;

                    int mask = left | leafBit;
                    if (graph.RespectsBoundaries((ulong)mask))
                        reached.Add(mask);
                }
            }

            nextLevel.Clear();
            nextLevel.AddRange(reached);
            nextLevel.Sort();

            foreach (int mask in nextLevel)
            {
                Subplan plan = new() { Cost = double.PositiveInfinity };

                for (int bit = n - 1; bit >= 0; bit--)
                {
                    int leafBit = 1 << bit;
                    if ((mask & leafBit) == 0)
                        continue;

                    int left = mask ^ leafBit;
                    if (!best.TryGetValue(left, out Subplan leftPlan))
                        continue;

                    if (!graph.Connects((ulong)left, bit))
                        continue;

                    (bool equiKey, IndexLookupProfile? indexLookup, ulong keyLeaves) = inputs.StepOperators[bit].Of((ulong)mask);
                    costedSteps++;
                    double total = leftPlan.Cost + CostEstimator.JoinStepCost(
                        leftPlan.Rows, inputs.LeafRows[bit], inputs.RightScanCost[bit], equiKey,
                        ApplyKeyRowsBound(indexLookup, KeyRowsBound(inputs, keyLeaves, left)));

                    if (total < plan.Cost)
                    {
                        plan.Cost = total;
                        plan.BackLeft = left;
                        plan.BackLeaf = bit;
                    }
                }

                // Every reached mask has a reachable left that connects, so the cost is finite.
                plan.Rows = inputs.RowsOf(mask, counts, members);
                best[mask] = plan;

                if (costedSteps > maxCostedSteps)
                {
                    overBudget = true;
                    return null;
                }
            }

            (level, nextLevel) = (nextLevel, level);
        }

        int full = (1 << n) - 1;
        if (!best.TryGetValue(full, out Subplan root))
            return null;

        int[] order = new int[n];
        int current = full;
        Subplan step = root;

        for (int position = n - 1; position >= 1; position--)
        {
            order[position] = step.BackLeaf;
            current = step.BackLeft;
            step = best[current];
        }

        order[0] = step.BackLeaf;
        return order;
    }

    /// <summary>
    /// A left-deep order built one table at a time, for a join whose search passed its step
    /// budget: the first table is the one with the fewest rows after its filter, and each step
    /// adds the connected table that gives the smallest estimated result, on a tie the cheaper
    /// step, on a tie the first declared. A selective table joins early and the intermediate
    /// results stay small, which is what the full search optimizes for; the order it finds is not
    /// guaranteed cheapest. A start that reaches a dead end (an order boundary, or an edge of
    /// three tables that no remaining table satisfies) is given up for the next smallest start.
    /// Null when no start reaches every table: no order avoids a cross product. Each candidate it
    /// weighs is one costed step, added to <paramref name="costedSteps"/>.
    /// </summary>
    private static int[]? GreedyOrder(JoinGraph graph, CostInputs inputs, ref long costedSteps)
    {
        int n = graph.LeafCount;
        List<long?> counts = [];
        List<int> members = [];

        int[] starts = new int[n];
        double[] startRows = new double[n];
        for (int i = 0; i < n; i++)
        {
            starts[i] = i;
            startRows[i] = inputs.LeafRows[i];
        }
        // Fewest rows first; Array.Sort is not stable, so the declared index breaks the tie.
        Array.Sort(starts, (a, b) => startRows[a] != startRows[b] ? startRows[a].CompareTo(startRows[b]) : a.CompareTo(b));

        int[] order = new int[n];

        foreach (int start in starts)
        {
            if (!graph.RespectsBoundaries(1UL << start))
                continue;

            int mask = 1 << start;
            order[0] = start;
            int count = 1;
            double rows = inputs.RowsOf(mask, counts, members);

            while (count < n)
            {
                int bestLeaf = -1;
                double bestRows = double.PositiveInfinity;
                double bestCost = double.PositiveInfinity;

                for (int leaf = 0; leaf < n; leaf++)
                {
                    int leafBit = 1 << leaf;
                    if ((mask & leafBit) != 0 || !graph.Connects((ulong)mask, leaf))
                        continue;

                    int union = mask | leafBit;
                    if (!graph.RespectsBoundaries((ulong)union))
                        continue;

                    (bool equiKey, IndexLookupProfile? indexLookup, ulong keyLeaves) = inputs.StepOperators[leaf].Of((ulong)union);
                    costedSteps++;
                    double stepCost = CostEstimator.JoinStepCost(rows, inputs.LeafRows[leaf], inputs.RightScanCost[leaf], equiKey,
                        ApplyKeyRowsBound(indexLookup, KeyRowsBound(inputs, keyLeaves, mask)));
                    double resultRows = inputs.RowsOf(union, counts, members);

                    if (resultRows < bestRows || (resultRows == bestRows && stepCost < bestCost))
                    {
                        bestLeaf = leaf;
                        bestRows = resultRows;
                        bestCost = stepCost;
                    }
                }

                if (bestLeaf < 0)
                    break;

                mask |= 1 << bestLeaf;
                order[count++] = bestLeaf;
                rows = bestRows;
            }

            if (count == n)
                return order;
        }

        return null;
    }

    /// <summary>
    /// The rows that bound the distinct keys of a lookup step from its left input: the keys of the
    /// left columns are at most the distinct rows, in the join of <paramref name="leftMask"/>, of a
    /// table with a column equal to each of them, their own table included (<paramref name="keyLeaves"/>,
    /// read through <see cref="CostInputs.MinRowsContaining"/>). Positive infinity when no such table is
    /// known or the inputs have no dense array. Without the bound, a left input that a later join
    /// multiplied (the cast rows of a movie, once for each of its companies) counts every repeated
    /// key as a probe, and the memo that answers the repeats is priced as if each read the store;
    /// a hash join over the whole right table then looks cheaper than the few probes the step
    /// makes.
    /// </summary>
    private static double KeyRowsBound(CostInputs inputs, ulong keyLeaves, int leftMask)
    {
        double rows = double.PositiveInfinity;
        ulong leaves = keyLeaves & (ulong)leftMask;
        while (leaves != 0)
        {
            int leaf = BitOperations.TrailingZeroCount(leaves);
            leaves &= leaves - 1;
            rows = Math.Min(rows, inputs.MinRowsContaining(leftMask, leaf));
        }

        return rows;
    }

    /// <summary>
    /// <paramref name="lookup"/> with the rows of its key's table in the left input bounded by
    /// <see cref="KeyRowsBound"/> (<see cref="IndexLookupProfile.LeftKeyRows"/>), when that is below
    /// the bound the profile carries; the profile unchanged otherwise. The step cost scales the bound
    /// by the column's non-NULL share and estimates the distinct keys among those rows.
    /// </summary>
    private static IndexLookupProfile? ApplyKeyRowsBound(IndexLookupProfile? lookup, double keyRows)
    {
        if (lookup is not { } probe || double.IsPositiveInfinity(keyRows))
            return lookup;

        return keyRows < probe.LeftKeyRows ? probe with { LeftKeyRows = keyRows } : lookup;
    }

    /// <summary>
    /// The operators of each leaf (<see cref="StepOperatorSource"/>) from the conjuncts of the graph and
    /// the filters pushed to the leaves. The checks are the builder's own
    /// (<see cref="JoinEquiJoinAnalyzer.TryExtractEquiKeys"/>,
    /// <see cref="JoinEquiJoinAnalyzer.TryMatchProbeEquality"/> and
    /// <see cref="JoinIndexProbeSelector.CollectConstants"/>), one conjunct at a time, which is what they do
    /// over a combined <c>ON</c>. A conjunct on one leaf stays in the <c>ON</c> where it was written, so it
    /// gives a constant from the join that attaches it.
    /// </summary>
    private static StepOperatorSource[] BuildStepOperators(
        ProbePricing pricing,
        JoinPredicatePushdown.Result pushdown,
        Dictionary<string, ColumnValue>? leafParameters)
    {
        JoinGraph graph = pricing.Graph;
        int n = graph.LeafCount;
        StepOperatorSource[] operators = new StepOperatorSource[n];
        BoundJoinRightSource[] rights = new BoundJoinRightSource[n];

        for (int i = 0; i < n; i++)
        {
            rights[i] = BoundSourceCatalog.FindJoinRightSource(pricing.Bound, graph.Leaves[i].Node);
            operators[i] = new StepOperatorSource(rights[i].Table, pricing);
        }

        foreach (JoinGraph.Conjunct conjunct in graph.Conjuncts)
        {
            if (!conjunct.IsEdge)
                continue;

            bool isEquality = conjunct.Node.nodeType == NodeType.ExprEquals;

            for (ulong mask = conjunct.Mask; mask != 0; mask &= mask - 1)
            {
                int leaf = BitOperations.TrailingZeroCount(mask);

                operators[leaf].AddEdge(conjunct.Mask, isEquality
                    && JoinEquiJoinAnalyzer.TryExtractEquiKeys(rights[leaf], conjunct.Node, pricing.Bound, out IReadOnlyList<JoinEquiKeyPair> keys)
                        ? keys[0].RightColumnName
                        : null);

                if (isEquality)
                    operators[leaf].AddEquality(conjunct.Mask, conjunct.Node);
            }
        }

        for (int i = 0; i < n; i++)
        {
            if (operators[i].TakesConstants && pushdown.ScanFiltersByAlias.TryGetValue(graph.Leaves[i].Alias, out NodeAst? filter))
                operators[i].AddConstants(0, filter, leafParameters);
        }

        foreach (JoinGraph.Conjunct conjunct in graph.Conjuncts)
        {
            if (conjunct.AliasCount == 1 && operators[BitOperations.TrailingZeroCount(conjunct.Mask)] is { TakesConstants: true } leaf)
                leaf.AddConstants(conjunct.AttachMask, conjunct.Node, leafParameters);
        }

        return operators;
    }

    // ─── Row estimate of a subset ────────────────────────────────────────────

    /// <summary>
    /// A set of equal columns: the columns that the equi-conjuncts of the pool join, closed over
    /// shared columns (<c>a.x = b.x</c> and <c>b.x = c.x</c> put <c>a.x</c>, <c>b.x</c> and
    /// <c>c.x</c> in one class). <see cref="Leaves"/> has one entry for each leaf with a column in
    /// the class, in leaf order, with that column's distinct count (null when unknown), whether
    /// its value distribution has heavy values, and the share of its rows that hold a value (a
    /// NULL key joins nothing, so a subset keeps that share of each member's rows).
    /// <see cref="PairSelectivity"/> is the skew-aware selectivity of each pair of members
    /// (<see cref="JoinKeyDistribution.JoinSelectivity"/>), indexed by position in
    /// <see cref="Leaves"/>; null when some member has no distribution, in which case the class
    /// uses the distinct counts alone.
    /// </summary>
    /// <param name="PairRules">The rule behind each pair selectivity, when the planner traces estimates; null otherwise.</param>
    /// <param name="PairTextbook">The textbook <c>1 / max(d)</c> of each pair, when the planner traces estimates; null otherwise.</param>
    private sealed record EquivalenceClass(
        IReadOnlyList<(int Leaf, long? DistinctCount, bool Skewed, double NonNullFraction)> Leaves,
        double[,]? PairSelectivity,
        EstimateRule[,]? PairRules = null,
        double[,]? PairTextbook = null);

    /// <summary>
    /// Returns one row estimate for each subset of the leaves, indexed by leaf mask. The estimate
    /// of a subset depends on the subset only, never on a join tree:
    /// <c>rows[S] = Π leafRows × Π selectivity(g) × Π classFactor(C, S)</c>, over each edge group
    /// <c>g</c> that lies inside <c>S</c> and each column class <c>C</c>.
    ///
    /// <list type="bullet">
    ///   <item>A <b>column class</b> with columns of three or more tables, or of three or more
    ///   columns, counts once for a subset, however many of its equalities the query writes. Over
    ///   the <c>k</c> tables of the subset that have a column in it, it gives <c>k − 1</c> factors:
    ///   <c>1 / d</c> for each table except the one with the smallest distinct count <c>d</c> (the
    ///   join of <c>k</c> tables on one value, when the smaller value sets are contained in the
    ///   larger). Without classes, a query that names one movie through six columns and writes all
    ///   fifteen equalities multiplies fifteen selectivities where five describe the result, and
    ///   every join of the plan looks almost empty. When every column of the class has a value
    ///   distribution (<see cref="CardinalityEstimator.EstimateJoinKeyDistribution"/>) and one of
    ///   the subset's columns has heavy values, the <c>k − 1</c> factors are instead the skew-aware
    ///   pair selectivities (<see cref="JoinKeyDistribution.JoinSelectivity"/>) between an
    ///   <b>anchor</b>, the skewed column with the fewest distinct values, and each other column:
    ///   values common in the anchor and in another column multiply as they do in the data. The
    ///   distinct-count factors are the special case with no heavy value. One pair at a time, never
    ///   the sum over the product of every column's frequency: the mean of a product of several
    ///   heavy-tailed frequencies is dominated by the few most common values, and a leaf filter
    ///   that excludes them (one keyword, one company) makes that estimate wrong by orders of
    ///   magnitude, which turned cheap index lookups into whole-table hash joins on the Join
    ///   Order Benchmark cliques.</item>
    ///   <item>The equi-conjuncts <c>x.c = y.d</c> whose class has those two columns only form one
    ///   <b>pair group</b> for each pair of tables, with one selectivity
    ///   (<see cref="CardinalityEstimator.EstimateEquiJoinSelectivity"/>), so a composite key uses
    ///   its composite distinct-value count and a skewed single-column key uses its histogram.</item>
    ///   <item>Every other edge (non-equi, an expression, three or more tables) is its own group with
    ///   <see cref="CardinalityEstimator.FallbackSelectivity"/>. Single-table conjuncts and constants
    ///   are not counted.</item>
    /// </list>
    ///
    /// <para>The distinct count of a column is its table row count when it covers a unique index,
    /// else its NDV. When no column of a class has a count, each factor is
    /// <see cref="CardinalityEstimator.FallbackSelectivity"/>; when only some have one, the others
    /// take the smallest known count.</para>
    ///
    /// <para>The values are doubles with no floor and no clamp, so a long chain cannot overflow
    /// a <see cref="long"/>; a caller that needs a row count floors and clamps it. Internal for
    /// tests.</para>
    /// </summary>
    internal static double[] EstimateSubsetRows(
        JoinGraph graph,
        IReadOnlyList<double> leafRows,
        BoundSelectQuery bound,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys = null)
    {
        return EstimateAllSubsets(graph.LeafCount, leafRows, BuildSelectivityGroups(graph, bound, database, stats, leafKeys, traceEstimates: false));
    }

    /// <summary>The estimate of every non-empty subset of <paramref name="n"/> leaves; index 0 is unused.</summary>
    private static double[] EstimateAllSubsets(int n, IReadOnlyList<double> leafRows, SelectivityModel selectivity)
    {
        double[] rows = new double[1 << n];
        List<long?> counts = [];
        List<int> members = [];

        for (int mask = 1; mask < rows.Length; mask++)
            rows[mask] = EstimateMaskRows(mask, leafRows, selectivity, counts, members);

        return rows;
    }

    /// <summary>
    /// The row estimate of one subset (see <see cref="EstimateSubsetRows"/>): the product of its
    /// leaf rows, then the selectivity of each group inside it, then the factor of each column
    /// class over its leaves. It reads no other subset, so any subset can be computed alone. The
    /// order of the products is fixed; the dense array and a single-mask call give the same double.
    /// <paramref name="counts"/> and <paramref name="members"/> are scratch space, reused across
    /// calls by a caller that loops.
    /// </summary>
    private static double EstimateMaskRows(
        int mask,
        IReadOnlyList<double> leafRows,
        SelectivityModel selectivity,
        List<long?> counts,
        List<int> members)
    {
        double estimate = 1.0;

        for (int leaf = 0; leaf < leafRows.Count; leaf++)
        {
            if ((mask & (1 << leaf)) != 0)
                estimate *= leafRows[leaf];
        }

        foreach ((ulong groupMask, double groupSelectivity) in selectivity.Groups)
        {
            if ((groupMask & ~(ulong)mask) == 0)
                estimate *= groupSelectivity;
        }

        foreach (EquivalenceClass equivalence in selectivity.Classes)
        {
            counts.Clear();
            members.Clear();

            double keyed = 1.0;
            for (int member = 0; member < equivalence.Leaves.Count; member++)
            {
                (int leaf, long? distinct, _, double nonNull) = equivalence.Leaves[member];
                if ((mask & (1 << leaf)) == 0)
                    continue;

                counts.Add(distinct);
                members.Add(member);
                keyed *= nonNull;
            }

            // The class joins its members only through the rows that hold a key in every member.
            if (counts.Count >= 2)
                estimate *= keyed;

            estimate *= ClassFactor(equivalence, members, counts);
        }

        return estimate;
    }

    /// <summary>
    /// The selectivity of one column class over the tables of a subset (<paramref name="members"/>
    /// are their positions in the class, <paramref name="counts"/> their distinct counts, in the
    /// same order). With the pair selectivities of the class and a skewed column in the subset, it
    /// is the product of the pair selectivity between the anchor, the skewed column with the
    /// fewest distinct values, and each other column. Otherwise it is <c>1 / d</c> for each column
    /// except the one with the smallest count. See <see cref="EstimateSubsetRows"/>.
    /// </summary>
    private static double ClassFactor(EquivalenceClass equivalence, List<int> members, List<long?> counts)
    {
        if (counts.Count < 2)
            return 1.0;

        if (equivalence.PairSelectivity is { } pairs)
        {
            int anchor = -1;
            long anchorDistinct = long.MaxValue;

            for (int i = 0; i < members.Count; i++)
            {
                long distinct = counts[i] is { } c && c > 0 ? c : long.MaxValue;
                if (equivalence.Leaves[members[i]].Skewed && distinct < anchorDistinct)
                {
                    anchor = i;
                    anchorDistinct = distinct;
                }
            }

            if (anchor >= 0)
            {
                double anchored = 1.0;
                for (int i = 0; i < members.Count; i++)
                {
                    if (i != anchor)
                        anchored *= pairs[members[anchor], members[i]];
                }

                return anchored;
            }
        }

        long? smallestKnown = null;
        foreach (long? count in counts)
        {
            if (count is { } c && c > 0 && (smallestKnown is null || c < smallestKnown))
                smallestKnown = c;
        }

        if (smallestKnown is null)
            return Math.Pow(CardinalityEstimator.FallbackSelectivity, counts.Count - 1);

        double factor = 1.0;
        bool skippedSmallest = false;

        foreach (long? count in counts)
        {
            long d = count is { } c && c > 0 ? c : smallestKnown.Value;

            if (!skippedSmallest && d == smallestKnown.Value)
            {
                skippedSmallest = true;
                continue;
            }

            factor /= d;
        }

        return factor;
    }

    /// <param name="traceEstimates">True to keep, next to each group and pair selectivity, the rule and inputs that produced it.</param>
    private static SelectivityModel BuildSelectivityGroups(
        JoinGraph graph,
        BoundSelectQuery bound,
        DatabaseDescriptor database,
        StatisticsManager? stats,
        IReadOnlyDictionary<string, PlanTimeLeafKeys>? leafKeys,
        bool traceEstimates)
    {
        List<(ulong Mask, double Selectivity)> groups = [];
        List<EstimateFactor>? groupFactors = traceEstimates ? [] : null;

        // Union-find over the columns of the equi-conjuncts, keyed by (leaf, column).
        Dictionary<(int Leaf, string Column), int> nodeOf = [];
        List<(int Leaf, string Column)> nodes = [];
        List<int> parent = [];

        int Node(JoinGraph.EquiSide side)
        {
            (int, string) key = (side.Leaf, side.Column.ToLowerInvariant());
            if (!nodeOf.TryGetValue(key, out int id))
            {
                id = nodes.Count;
                nodeOf[key] = id;
                nodes.Add((side.Leaf, side.Column));
                parent.Add(id);
            }
            return id;
        }

        int Find(int x)
        {
            while (parent[x] != x)
            {
                parent[x] = parent[parent[x]];
                x = parent[x];
            }
            return x;
        }

        List<(JoinGraph.EquiSide A, JoinGraph.EquiSide B)> equalities = [];

        // The conjuncts that are not column equalities, by the set of tables they name, in first-seen order.
        List<(ulong Mask, List<NodeAst> Conjuncts)>? nonEqui = null;

        foreach (JoinGraph.Conjunct conjunct in graph.Conjuncts)
        {
            if (!conjunct.IsEdge)
                continue;

            if (conjunct.Left is not { } a || conjunct.Right is not { } b)
            {
                nonEqui ??= [];
                int at = nonEqui.FindIndex(g => g.Mask == conjunct.Mask);
                if (at < 0)
                    nonEqui.Add((conjunct.Mask, [conjunct.Node]));
                else
                    nonEqui[at].Conjuncts.Add(conjunct.Node);
                continue;
            }

            equalities.Add((a, b));
            int ra = Find(Node(a));
            int rb = Find(Node(b));
            if (ra != rb)
                parent[Math.Max(ra, rb)] = Math.Min(ra, rb);
        }

        if (nonEqui is not null)
            AddNonEquiGroups(graph, nonEqui, groups, groupFactors);

        Dictionary<int, List<int>> membersOf = [];
        for (int i = 0; i < nodes.Count; i++)
        {
            int root = Find(i);
            if (!membersOf.TryGetValue(root, out List<int>? members))
                membersOf[root] = members = [];
            members.Add(i);
        }

        // The leaves of each column's class, by (leaf, lower-case column), for the distinct-key
        // bound of a lookup step: a column equal to the key bounds the key's values as well.
        Dictionary<(int Leaf, string Column), ulong> classLeaves = new(nodes.Count);
        foreach (List<int> members in membersOf.Values)
        {
            ulong leaves = 0;
            foreach (int member in members)
                leaves |= 1UL << nodes[member].Leaf;

            foreach (int member in members)
                classLeaves[(nodes[member].Leaf, nodes[member].Column.ToLowerInvariant())] = leaves;
        }

        // Two-column classes: equi-conjuncts grouped by their unordered pair of leaves, in pool order.
        List<(int Low, int High, List<string> LowColumns, List<string> HighColumns)> pairs = [];

        foreach ((JoinGraph.EquiSide a, JoinGraph.EquiSide b) in equalities)
        {
            if (membersOf[Find(nodeOf[(a.Leaf, a.Column.ToLowerInvariant())])].Count > 2)
                continue;

            (JoinGraph.EquiSide low, JoinGraph.EquiSide high) = a.Leaf < b.Leaf ? (a, b) : (b, a);

            int index = pairs.FindIndex(p => p.Low == low.Leaf && p.High == high.Leaf);
            if (index < 0)
            {
                pairs.Add((low.Leaf, high.Leaf, [], []));
                index = pairs.Count - 1;
            }

            (_, _, List<string> lowColumns, List<string> highColumns) = pairs[index];

            bool duplicate = false;
            for (int i = 0; i < lowColumns.Count; i++)
            {
                if (string.Equals(lowColumns[i], low.Column, StringComparison.OrdinalIgnoreCase)
                    && string.Equals(highColumns[i], high.Column, StringComparison.OrdinalIgnoreCase))
                {
                    duplicate = true;
                    break;
                }
            }

            if (!duplicate)
            {
                lowColumns.Add(low.Column);
                highColumns.Add(high.Column);
            }
        }

        foreach ((int low, int high, List<string> lowColumns, List<string> highColumns) in pairs)
        {
            TableDescriptor? lowTable = FindTableDescriptor(graph.Leaves[low].Alias, bound);
            TableDescriptor? highTable = FindTableDescriptor(graph.Leaves[high].Alias, bound);

            EstimateTrace? pairTrace = traceEstimates ? new EstimateTrace() : null;
            double selectivity = CardinalityEstimator.EstimateEquiJoinSelectivity(
                lowTable, lowColumns, TableRows(lowTable, database, stats),
                highTable, highColumns, TableRows(highTable, database, stats),
                database, stats,
                lowColumns.Count == 1 ? KnownKeys(leafKeys, graph.Leaves[low].Alias, lowColumns[0]) : null,
                highColumns.Count == 1 ? KnownKeys(leafKeys, graph.Leaves[high].Alias, highColumns[0]) : null,
                pairTrace);

            groups.Add(((1UL << low) | (1UL << high), selectivity));
            // The selectivity records exactly one factor; keep it next to the group.
            groupFactors?.Add(pairTrace!.Factors[0]);
        }

        // Larger classes: one entry for each leaf with a column in the class (its first column in
        // pool order), in leaf order, so the factor of a subset has one fixed evaluation order.
        List<EquivalenceClass> classes = [];

        foreach (List<int> members in membersOf.Values.OrderBy(m => m[0]))
        {
            if (members.Count <= 2)
                continue;

            SortedDictionary<int, (long? DistinctCount, JoinKeyDistribution? Distribution, ColumnHistogram? Histogram, IReadOnlyList<ColumnValue>? Keys, double NonNull)> byLeaf = [];
            foreach (int member in members)
            {
                (int leaf, string column) = nodes[member];
                if (byLeaf.ContainsKey(leaf))
                    continue;

                TableDescriptor? table = FindTableDescriptor(graph.Leaves[leaf].Alias, bound);
                long tableRows = TableRows(table, database, stats);
                byLeaf[leaf] = (
                    CardinalityEstimator.EstimateKeyDistinctCount(table, [column], tableRows, database, stats),
                    CardinalityEstimator.EstimateJoinKeyDistribution(table, column, tableRows, database, stats),
                    table is not null ? stats?.GetColumnHistogram(database, table, column) : null,
                    KnownKeys(leafKeys, graph.Leaves[leaf].Alias, column),
                    CardinalityEstimator.NonNullFraction(table, [column], database, stats));
            }

            List<(int Leaf, long? DistinctCount, bool Skewed, double NonNullFraction)> memberLeaves = new(byLeaf.Count);
            List<JoinKeyDistribution?> distributions = new(byLeaf.Count);
            List<ColumnHistogram?> histograms = new(byLeaf.Count);
            List<IReadOnlyList<ColumnValue>?> knownKeys = new(byLeaf.Count);
            foreach ((int leaf, (long? distinct, JoinKeyDistribution? distribution, ColumnHistogram? histogram, IReadOnlyList<ColumnValue>? keys, double nonNull)) in byLeaf)
            {
                memberLeaves.Add((leaf, distinct, distribution is { HeavyValues.Count: > 0 }, nonNull));
                distributions.Add(distribution);
                histograms.Add(histogram);
                knownKeys.Add(keys);
            }

            double[,]? pairMatrix = PairSelectivities(distributions, memberLeaves, histograms, knownKeys, traceEstimates,
                out EstimateRule[,]? pairRules, out double[,]? pairTextbook);
            classes.Add(new EquivalenceClass(memberLeaves, pairMatrix, pairRules, pairTextbook));
        }

        return new SelectivityModel(groups, classes, classLeaves, groupFactors);
    }

    /// <summary>
    /// The skew-aware selectivity of each pair of class members, or null when a member has no
    /// distribution. A pair whose distributions cannot be compared (heavy values of two types)
    /// takes the textbook <c>1 / max(d)</c>. A pair with the keys of one member known at plan time
    /// (<paramref name="knownKeys"/>) and a histogram on the other takes the mean share of those
    /// keys in the other column (<see cref="CardinalityEstimator.KeyShareSelectivity"/>).
    /// </summary>
    /// <param name="traceEstimates">True to fill <paramref name="rules"/> and <paramref name="textbook"/>; they are null otherwise.</param>
    private static double[,]? PairSelectivities(
        IReadOnlyList<JoinKeyDistribution?> distributions,
        IReadOnlyList<(int Leaf, long? DistinctCount, bool Skewed, double NonNullFraction)> leaves,
        IReadOnlyList<ColumnHistogram?> histograms,
        IReadOnlyList<IReadOnlyList<ColumnValue>?> knownKeys,
        bool traceEstimates,
        out EstimateRule[,]? rules,
        out double[,]? textbook)
    {
        rules = null;
        textbook = null;

        int count = distributions.Count;
        double[,] pairs = new double[count, count];

        for (int i = 0; i < count; i++)
        {
            if (distributions[i] is null)
                return null;
        }

        if (traceEstimates)
        {
            rules = new EstimateRule[count, count];
            textbook = new double[count, count];
        }

        for (int i = 0; i < count; i++)
        {
            for (int j = i + 1; j < count; j++)
            {
                double? skew = JoinKeyDistribution.JoinSelectivity(distributions[i]!, distributions[j]!);
                double selectivity = skew
                    ?? 1.0 / Math.Max(Math.Max(leaves[i].DistinctCount ?? 1L, leaves[j].DistinctCount ?? 1L), 1L);
                EstimateRule rule = skew is not null ? EstimateRule.ClassSkewPair : EstimateRule.ClassPairTextbook;

                if (knownKeys[i] is { Count: > 0 } keysOfI && histograms[j] is { } histogramJ
                    && CardinalityEstimator.KeyShareSelectivity(histogramJ, keysOfI) is { } shareInJ)
                {
                    selectivity = shareInJ;
                    rule = EstimateRule.ClassKnownKeys;
                }
                else if (knownKeys[j] is { Count: > 0 } keysOfJ && histograms[i] is { } histogramI
                    && CardinalityEstimator.KeyShareSelectivity(histogramI, keysOfJ) is { } shareInI)
                {
                    selectivity = shareInI;
                    rule = EstimateRule.ClassKnownKeys;
                }

                if (traceEstimates)
                {
                    rules![i, j] = rules[j, i] = rule;
                    textbook![i, j] = textbook[j, i] = 1.0 / Math.Max(Math.Max(leaves[i].DistinctCount ?? 1L, leaves[j].DistinctCount ?? 1L), 1L);
                }

                pairs[i, j] = selectivity;
                pairs[j, i] = selectivity;
            }
        }

        return pairs;
    }

    private static long TableRows(TableDescriptor? table, DatabaseDescriptor database, StatisticsManager? stats) =>
        (table is not null ? stats?.GetRowCountEstimate(database, table) : null) ?? CostEstimator.DefaultTableRowCount;

    // ─── Leaf cost ───────────────────────────────────────────────────────────

    /// <summary>
    /// Cost and output rows of the scan that the builder makes for one join input, with its
    /// pushed-down filter. <paramref name="cost"/> is what a step pays to read the input;
    /// <paramref name="card"/> is the number of rows the scan returns.
    /// </summary>
    /// <param name="trace">Receives how the rows were estimated, or null.</param>
    private static void EstimateLeaf(
        string alias,
        JoinPredicatePushdown.Result pushdown,
        BoundSelectQuery bound,
        DatabaseDescriptor database,
        StatisticsManager stats,
        out double cost,
        out long card,
        CamusDBOptions options,
        Dictionary<string, ColumnValue>? leafParameters,
        EstimateTrace? trace = null,
        bool keepBoundedLeaves = false)
    {
        TableDescriptor? table = FindTableDescriptor(alias, bound);

        // A function in FROM has no statistics, but with constant arguments its count is exact. A derived
        // table with a query has the estimate of its plan (DerivedTableRowEstimator).
        BoundDerivedTableSource? derived = table is null ? FindDerivedSource(alias, bound) : null;
        long tableRows = (table is not null
            ? stats.GetRowCountEstimate(database, table)
            : derived is not null ? DerivedTableRowEstimator.RowsOf(derived) : null) ?? CostEstimator.DefaultTableRowCount;

        pushdown.ScanFiltersByAlias.TryGetValue(alias, out NodeAst? filter);

        if (filter is null || table is null)
        {
            cost = tableRows;
            card = tableRows;
            if (trace is not null)
            {
                trace.Rule = table is not null ? EstimateRule.TableRows : DerivedTableRowEstimator.RuleOf(derived);
                trace.Complete(EstimateFormula.Fixed, tableRows, tableRows);
            }
            return;
        }

        // When CBO access-path selection is enabled, BuildJoinTree may emit an IndexRangeScanNode
        // instead of a TableScanNode. Mirror that decision here so the DP costs what is actually built.
        if (options.CostBasedAccessPathEnabled)
        {
            // The same parameters the builder's leaf analysis gets, so a placeholder is costed as the
            // index leaf the builder will make from it.
            PredicateAnalysis raw = PredicateAnalyzer.Analyze(filter, leafParameters);
            PredicateAnalysis analysis = JoinEnumerator.StripAliasPrefix(raw, alias);
            // Cost the leaf over the same coerced constants the builder will select with, so the
            // DP never costs an index shape the builder then refuses.
            analysis = PredicateAnalyzer.CoerceConstantsForColumns(analysis, table);

            if (analysis.IndexableComparisons.Count > 0 || analysis.InListComparisons.Count > 0)
            {
                QueryPlanStep? step = IndexScanSelector.TrySelectScan(table, analysis);
                if (step is { Type: QueryPlanStepType.RangeScanFromIndex } rStep
                    && (rStep.FromBound is not null || rStep.ToBound is not null))
                {
                    var candidate = (IndexRangeScanNode)QueryPlanner.ToScanNode(step.Value);

                    // Breakeven veto through the SAME decision the builder (TryBuildIndexLeaf)
                    // uses — a hand-rolled copy of the comparison can drift and make the DP cost
                    // a plan shape the builder then refuses to build.
                    if (!JoinLeafAccess.PrefersFullScan(candidate, tableRows, keepBoundedLeaves, options, stats, database, table))
                    {
                        long rangeRows = CostEstimator.EstimateRangeScanRows(candidate, tableRows, options, stats, database, table, trace);
                        cost = rangeRows * 2.0; // index entry + row fetch
                        card = rangeRows;
                        return;
                    }
                }

                // A full-key equality on a unique index, which the builder runs as the one-key range
                // [key, key]: one index entry and one row.
                if (step is { Type: QueryPlanStepType.QueryFromIndex })
                {
                    cost = 2.0;
                    card = 1;
                    return;
                }

                // IN-list leaf: same costing as TryBuildIndexLeaf uses.
                foreach (AnalyzedInList inList in analysis.InListComparisons)
                {
                    if (inList.Values.Count == 0) continue;

                    TableIndexSchema? bestIndex = IndexScanSelector.TryPickInListIndex(
                        table, inList.ColumnName, StringComparison.Ordinal, analysis, out _, out ColumnValue[] prefix);

                    if (bestIndex is null) continue;

                    IndexInListScanNode candidate = new(bestIndex, inList.ColumnName, inList.Values, prefix);

                    // The breakeven test must not leave factors in the trace of a list the leaf
                    // then rejects, so it runs untraced and the kept list is traced on its own.
                    long inListRows = CostEstimator.EstimateInListScanRows(candidate, tableRows, database, table, stats);
                    long inListBreakeven = (long)Math.Ceiling(tableRows * CostEstimator.BreakevenFraction);
                    if (JoinLeafAccess.ListPrefersFullScan(inListRows, inListBreakeven, keepBoundedLeaves)) continue;

                    if (trace is not null)
                        CostEstimator.EstimateInListScanRows(candidate, tableRows, database, table, stats, trace);

                    cost = inListRows * 2.0;
                    card = inListRows;
                    return;
                }
            }
        }

        double selectivity = CardinalityEstimator.EstimateFilterSelectivity(filter, leafParameters, database, table, stats, trace);
        long estimatedRows = Math.Max(1L, (long)(tableRows * selectivity));
        trace?.Complete(EstimateFormula.Product, tableRows, estimatedRows);

        // Full scan + residual ExecutionFilter (the physical plan BuildJoinTree produces when no
        // selective index scan is chosen).
        cost = tableRows;
        card = estimatedRows;
    }

    // ─── Shared utilities ────────────────────────────────────────────────────

    /// <summary>
    /// Returns a <see cref="PredicateAnalysis"/> where each comparison's column name has the
    /// <c>alias.</c> qualifier removed if present. The original <c>Conjunct</c> ASTs are
    /// preserved so residual evaluation still uses the original (possibly qualified) node text.
    /// </summary>
    internal static PredicateAnalysis StripAliasPrefix(PredicateAnalysis analysis, string alias)
    {
        string prefix = alias + ".";

        bool anyQualified =
            analysis.IndexableComparisons.Any(c => c.ColumnName.StartsWith(prefix, StringComparison.Ordinal))
            || analysis.InListComparisons.Any(c => c.ColumnName.StartsWith(prefix, StringComparison.Ordinal));

        if (!anyQualified)
            return analysis;

        List<AnalyzedComparison> stripped = new(analysis.IndexableComparisons.Count);
        foreach (AnalyzedComparison c in analysis.IndexableComparisons)
        {
            string col = c.ColumnName.StartsWith(prefix, StringComparison.Ordinal)
                ? c.ColumnName[prefix.Length..] : c.ColumnName;
            stripped.Add(col == c.ColumnName
                ? c : new AnalyzedComparison(col, c.Operator, c.Constant, c.Conjunct));
        }

        List<AnalyzedInList> strippedIn = new(analysis.InListComparisons.Count);
        foreach (AnalyzedInList il in analysis.InListComparisons)
        {
            string col = il.ColumnName.StartsWith(prefix, StringComparison.Ordinal)
                ? il.ColumnName[prefix.Length..] : il.ColumnName;
            strippedIn.Add(col == il.ColumnName ? il : il with { ColumnName = col });
        }

        return new PredicateAnalysis(stripped, analysis.ColumnComparisons, analysis.ResidualConjuncts, strippedIn);
    }

    // ─── Helpers ─────────────────────────────────────────────────────────────

    /// <summary>
    /// The factors of the conjuncts that are not column equalities, for each set of tables they name: one
    /// <see cref="CardinalityEstimator.RangeJoinSelectivity"/> for each range on a column of one of those tables
    /// (<see cref="CardinalityEstimator.CountJoinRanges"/>), and <see cref="CardinalityEstimator.FallbackSelectivity"/>
    /// for each other conjunct.
    /// </summary>
    private static void AddNonEquiGroups(
        JoinGraph graph,
        List<(ulong Mask, List<NodeAst> Conjuncts)> nonEqui,
        List<(ulong Mask, double Selectivity)> groups,
        List<EstimateFactor>? groupFactors)
    {
        List<string> aliases = [];

        foreach ((ulong mask, List<NodeAst> conjuncts) in nonEqui)
        {
            aliases.Clear();
            for (int leaf = 0; leaf < graph.Leaves.Count; leaf++)
            {
                if ((mask & (1UL << leaf)) != 0)
                    aliases.Add(graph.Leaves[leaf].Alias);
            }

            (int ranges, int others) = CardinalityEstimator.CountJoinRanges(conjuncts, aliases);

            for (int i = 0; i < ranges; i++)
            {
                groups.Add((mask, CardinalityEstimator.RangeJoinSelectivity));
                groupFactors?.Add(new EstimateFactor { Rule = EstimateRule.JoinRange, Stage = EstimateStage.Join, Selectivity = CardinalityEstimator.RangeJoinSelectivity, Raw = CardinalityEstimator.RangeJoinSelectivity });
            }

            for (int i = 0; i < others; i++)
            {
                groups.Add((mask, CardinalityEstimator.FallbackSelectivity));
                groupFactors?.Add(new EstimateFactor { Rule = EstimateRule.JoinNonEqui, Stage = EstimateStage.Join, Selectivity = CardinalityEstimator.FallbackSelectivity, Raw = CardinalityEstimator.FallbackSelectivity });
            }
        }
    }

    private static BoundDerivedTableSource? FindDerivedSource(string alias, BoundSelectQuery bound)
    {
        foreach (BoundDerivedTableSource src in bound.DerivedSources)
            if (src.Alias == alias)
                return src;

        return null;
    }

    private static TableDescriptor? FindTableDescriptor(string alias, BoundSelectQuery bound)
    {
        foreach (BoundTableSource src in bound.Sources)
            if (src.Alias == alias)
                return src.Table;

        return null;
    }
}
