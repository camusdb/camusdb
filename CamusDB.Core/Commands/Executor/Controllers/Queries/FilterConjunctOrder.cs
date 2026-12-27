/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// The two filters of a plan, each a conjunction in evaluation order, or null when it has no conjunct.
/// </summary>
/// <param name="Row">The conjuncts that read only the row. The scan evaluates them, or the last join.</param>
/// <param name="Subquery">
/// The first conjunct that holds a correlated subquery, and every conjunct that must run after it. They
/// run above the scan and the semi joins, because each evaluation can run a query.
/// </param>
internal readonly record struct ExecutionFilters(NodeAst? Row, NodeAst? Subquery)
{
    /// <summary>The two filters as one conjunction, in evaluation order.</summary>
    public NodeAst? Both()
    {
        if (Row is null || Subquery is null)
            return Row ?? Subquery;

        List<NodeAst> conjuncts = [];
        PredicateAnalyzer.CollectAndConjuncts(Row, conjuncts);
        PredicateAnalyzer.CollectAndConjuncts(Subquery, conjuncts);
        return PredicateAnalyzer.CombineConjuncts(conjuncts);
    }
}

/// <summary>
/// Puts the conjuncts of a WHERE in the order they are evaluated, and splits that order into the filter the
/// scan evaluates and the filter that runs subqueries (<see cref="ExecutionFilters"/>). An AND stops at its
/// first false side, so the order decides how many rows reach a correlated subquery, which can cost a query
/// for each row.
///
/// <para><b>The rules.</b></para>
/// <list type="number">
///   <item>A conjunct that reads only the row and cannot raise an error (<see cref="CannotFail"/>) runs
///   first. In that group, comparisons with a constant come first, then comparisons of two columns, then
///   IN lists, then the rest.</item>
///   <item>Every other conjunct keeps its written place among the others: one with a subquery, and one that
///   can raise an error (a division, a cast, a function call). A statement can write <c>b &lt;&gt; 0 AND
///   10 / b &gt; 1</c>, or test with a subquery before it divides, and the second conjunct must not run on a
///   row the first one drops. This also means that a division written after a subquery does not run before
///   it.</item>
///   <item>A conjunct with a call that can give a new value each time (<c>random()</c>, <c>gen_id()</c>) is a
///   barrier: no conjunct passes it in either direction, so the number of calls is the one the text
///   shows.</item>
/// </list>
///
/// <para>A conjunct that an index scan takes out of the filter runs before all of these, and one that became a
/// semi join runs after the row filter. The order changes no result row: a filter keeps a row only when every
/// conjunct is TRUE.</para>
///
/// <para>One instance orders the conjuncts of one filter of one plan.</para>
/// </summary>
internal sealed class FilterConjunctOrder
{
    private enum Placement : byte
    {
        First,
        AsWritten,
        Barrier,
    }

    private readonly record struct Entry(NodeAst Conjunct, Placement Placement);

    private static readonly Dictionary<string, ColumnValue> EmptyRow = new();

    private readonly NodeAst? written;

    private readonly ConditionalResultTypes.ColumnTypeLookup typeOf;

    private readonly Dictionary<string, ColumnValue>? parameters;

    private readonly HashSet<NodeAst> seen = new(ReferenceEqualityComparer.Instance);

    private readonly List<Entry> entries = [];

    private int asWritten;

    private bool hasBarrier;

    /// <param name="written">The predicate as written, which gives each conjunct its place, or null.</param>
    /// <param name="typeOf">The declared type of a column name, or null for a name it does not know.</param>
    /// <param name="parameters">The parameters of the statement.</param>
    public FilterConjunctOrder(NodeAst? written, ConditionalResultTypes.ColumnTypeLookup typeOf, Dictionary<string, ColumnValue>? parameters)
    {
        this.written = written;
        this.typeOf = typeOf;
        this.parameters = parameters;
    }

    /// <summary>Adds a conjunct the caller knows to read only the row and to raise no error.</summary>
    public void AddSafe(NodeAst conjunct)
    {
        if (seen.Add(conjunct))
            entries.Add(new Entry(conjunct, Placement.First));
    }

    /// <summary>Adds a conjunct and finds its place. The conjuncts of the first group keep the order of these calls.</summary>
    public void Add(NodeAst conjunct)
    {
        if (!seen.Add(conjunct))
            return;

        // A conjunct that cannot fail reads columns and constants only, so it holds no volatile call.
        Placement placement =
            CannotFail(conjunct, typeOf, parameters) ? Placement.First
            : ScalarFunctionEvaluator.ContainsPerCallVolatileFunction(conjunct) ? Placement.Barrier
            : Placement.AsWritten;

        if (placement == Placement.AsWritten)
            asWritten++;
        else if (placement == Placement.Barrier)
            hasBarrier = true;

        entries.Add(new Entry(conjunct, placement));
    }

    /// <summary>The conjuncts in evaluation order.</summary>
    public List<NodeAst> ToList()
    {
        List<NodeAst> ordered = new(entries.Count);

        if (!hasBarrier && asWritten == 0)
        {
            foreach (Entry entry in entries)
                ordered.Add(entry.Conjunct);

            return ordered;
        }

        if (hasBarrier)
        {
            // Between two barriers the rules are those of a filter with none.
            List<NodeAst> kept = [];

            foreach (Entry entry in SortedAsWritten(entries))
            {
                if (entry.Placement == Placement.First)
                {
                    ordered.Add(entry.Conjunct);
                    continue;
                }

                if (entry.Placement == Placement.AsWritten)
                {
                    kept.Add(entry.Conjunct);
                    continue;
                }

                ordered.AddRange(kept);
                kept.Clear();
                ordered.Add(entry.Conjunct);
            }

            ordered.AddRange(kept);
            return ordered;
        }

        List<Entry> rest = new(asWritten);

        foreach (Entry entry in entries)
        {
            if (entry.Placement == Placement.First)
                ordered.Add(entry.Conjunct);
            else
                rest.Add(entry);
        }

        IReadOnlyList<Entry> last = rest.Count > 1 ? SortedAsWritten(rest) : rest;

        foreach (Entry entry in last)
            ordered.Add(entry.Conjunct);

        return ordered;
    }

    /// <summary>
    /// Splits conjuncts in evaluation order before the first one that holds a correlated subquery. The
    /// conjuncts after it stay after it, also those that read only the row: they are there because they can
    /// raise an error or call a volatile function.
    /// </summary>
    public static ExecutionFilters Split(List<NodeAst> ordered)
    {
        int first = ordered.FindIndex(CorrelatedSubqueryValues.Contains);

        return first < 0
            ? new ExecutionFilters(PredicateAnalyzer.CombineConjuncts(ordered), null)
            : new ExecutionFilters(
                PredicateAnalyzer.CombineConjuncts(ordered.GetRange(0, first)),
                PredicateAnalyzer.CombineConjuncts(ordered.GetRange(first, ordered.Count - first)));
    }

    /// <summary>
    /// The filters of a join plan, from the predicate that stays after the last join. A predicate with no
    /// correlated subquery is returned as it is, in written order.
    /// </summary>
    public static ExecutionFilters ForPostJoin(NodeAst? filter, BoundSelectQuery bound, Dictionary<string, ColumnValue>? parameters)
    {
        if (filter is null || !CorrelatedSubqueryValues.Contains(filter))
            return new ExecutionFilters(filter, null);

        List<NodeAst> conjuncts = [];
        PredicateAnalyzer.CollectAndConjuncts(filter, conjuncts);

        FilterConjunctOrder order = new(filter, ConditionalResultTypes.LookupFor(bound, excludeOutputAliases: false), parameters);

        foreach (NodeAst conjunct in conjuncts)
            order.Add(conjunct);

        return Split(order.ToList());
    }

    /// <summary>
    /// <paramref name="unordered"/> sorted by the place of each conjunct in <see cref="written"/>. A conjunct
    /// with no place there keeps its order after the others: the filters of a ticket are not in the WHERE.
    /// </summary>
    private Entry[] SortedAsWritten(List<Entry> unordered)
    {
        Dictionary<NodeAst, int> places = new(ReferenceEqualityComparer.Instance);

        if (written is not null)
        {
            List<NodeAst> conjuncts = [];
            PredicateAnalyzer.CollectAndConjuncts(written, conjuncts);

            for (int i = 0; i < conjuncts.Count; i++)
            {
                places[conjuncts[i]] = i;

                // The analysis replaces a BETWEEN with two comparisons that share its tested value.
                if (conjuncts[i] is { nodeType: NodeType.ExprBetween, leftAst: { } tested })
                    places[tested] = i;
            }
        }

        Entry[] sorted = unordered.ToArray();
        (int Place, int Index)[] keys = new (int, int)[sorted.Length];

        for (int i = 0; i < sorted.Length; i++)
        {
            NodeAst conjunct = sorted[i].Conjunct;

            if (!places.TryGetValue(conjunct, out int place)
                && (conjunct.leftAst is not { } left || !places.TryGetValue(left, out place)))
                place = int.MaxValue;

            keys[i] = (place, i);
        }

        Array.Sort(keys, sorted);
        return sorted;
    }

    // ── Which conjuncts can raise an error ───────────────────────────────────

    /// <summary>
    /// True when the inner filter and the residual condition of <paramref name="spec"/> cannot raise an error
    /// for any row. Only then can the semi join run before a subquery conjunct of the WHERE: the text can use
    /// that conjunct to keep a row away from a division in the EXISTS body.
    /// </summary>
    public static bool CannotFail(SemiJoinSpec spec, Dictionary<string, ColumnValue>? parameters)
    {
        if (spec.InnerFilter is { } innerFilter
            && !CannotFail(innerFilter, ConditionalResultTypes.LookupFor(spec.InnerTable.Schema), parameters))
            return false;

        return spec.Residual is not { } residual
            || CannotFail(residual.Condition, name => ResidualColumnType(residual, name), parameters);
    }

    /// <summary>
    /// The type of a column in the residual condition of a semi join, by the scope rule of the EXISTS body:
    /// the inner table first, then the outer tables. Null for a column of a derived table.
    /// </summary>
    private static ExpressionType? ResidualColumnType(SemiJoinResidual residual, string name)
    {
        int dot = name.IndexOf('.');
        string? alias = dot > 0 ? name[..dot] : null;

        if (alias is null || string.Equals(alias, residual.InnerSource.Alias, StringComparison.OrdinalIgnoreCase))
        {
            if (ConditionalResultTypes.LookupFor(residual.InnerSource.Table.Schema)(name) is { } inner)
                return inner;
        }

        foreach (BoundTableSource outer in residual.OuterSources)
        {
            if ((alias is null || string.Equals(alias, outer.Alias, StringComparison.OrdinalIgnoreCase))
                && ConditionalResultTypes.LookupFor(outer.Table.Schema)(name) is { } type)
                return type;
        }

        return null;
    }

    /// <summary>
    /// True when <paramref name="condition"/> reads only columns and constants and raises an error for no row:
    /// comparisons, NULL tests, truth tests, BETWEEN, IN lists and LIKE with a constant pattern, joined with
    /// AND, OR and NOT. The types must be known and have a comparison rule (<see cref="ComparisonTypeRule"/>).
    ///
    /// <para>False is the safe answer, and every other node gets it: arithmetic (a division by zero, an int64
    /// overflow), a cast, a function call, a regular expression, a subquery. A string column compared with a
    /// date is refused too, because its text is parsed for each row.</para>
    ///
    /// <para>Iterative, because a generated condition can be deep.</para>
    /// </summary>
    internal static bool CannotFail(NodeAst condition, ConditionalResultTypes.ColumnTypeLookup typeOf, Dictionary<string, ColumnValue>? parameters)
    {
        Stack<NodeAst>? pending = null;
        NodeAst? node = condition;

        while (true)
        {
            switch (node.nodeType)
            {
                case NodeType.ExprAnd:
                case NodeType.ExprOr:
                    if (node.leftAst is null || node.rightAst is null)
                        return false;

                    (pending ??= new()).Push(node.rightAst);
                    pending.Push(node.leftAst);
                    break;

                case NodeType.ExprNot:
                case NodeType.ExprIsTrue:
                case NodeType.ExprIsNotTrue:
                case NodeType.ExprIsFalse:
                case NodeType.ExprIsNotFalse:
                    if (node.leftAst is null)
                        return false;

                    (pending ??= new()).Push(node.leftAst);
                    break;

                case NodeType.ExprEquals:
                case NodeType.ExprNotEquals:
                case NodeType.ExprLessThan:
                case NodeType.ExprLessEqualsThan:
                case NodeType.ExprGreaterThan:
                case NodeType.ExprGreaterEqualsThan:
                case NodeType.ExprIsDistinctFrom:
                    if (!Compares(OperandOf(node.leftAst, typeOf, parameters), OperandOf(node.rightAst, typeOf, parameters)))
                        return false;
                    break;

                case NodeType.ExprBetween:
                {
                    Operand? tested = OperandOf(node.leftAst, typeOf, parameters);

                    if (!Compares(tested, OperandOf(node.extendedOne, typeOf, parameters))
                        || !Compares(tested, OperandOf(node.extendedTwo, typeOf, parameters)))
                        return false;
                    break;
                }

                case NodeType.ExprIsNull:
                case NodeType.ExprIsNotNull:
                    if (OperandOf(node.leftAst, typeOf, parameters) is null)
                        return false;
                    break;

                case NodeType.ExprInMembership:
                case NodeType.ExprNotInMembership:
                    if (!MembershipCannotFail(node, typeOf, parameters))
                        return false;
                    break;

                case NodeType.ExprLike:
                case NodeType.ExprILike:
                    if (!PatternCannotFail(node, typeOf, parameters))
                        return false;
                    break;

                default:
                    // A boolean column or constant is a condition by itself.
                    if (OperandOf(node, typeOf, parameters) is not { Type.Type: ColumnType.Bool or ColumnType.Null })
                        return false;
                    break;
            }

            if (pending is not { Count: > 0 })
                return true;

            node = pending.Pop();
        }
    }

    /// <summary>A value that a conjunct compares: its type, and the value itself when it is a constant.</summary>
    private readonly record struct Operand(ExpressionType Type, ColumnValue? Constant);

    /// <summary>The operand of a column with a known type or of a constant that evaluates; null for anything else.</summary>
    private static Operand? OperandOf(NodeAst? node, ConditionalResultTypes.ColumnTypeLookup typeOf, Dictionary<string, ColumnValue>? parameters)
    {
        if (node is null)
            return null;

        if (node.nodeType == NodeType.Identifier)
            return node.yytext is { } name && typeOf(name) is { } type ? new Operand(type, null) : null;

        if (!IsConstant(node))
            return null;

        try
        {
            ColumnValue value = SqlExecutor.EvalExpr(node, EmptyRow, parameters);
            ColumnType element = value.Type == ColumnType.Array ? value.ArrayElementType : ColumnType.Null;
            return new Operand(new ExpressionType(value.Type, element), value);
        }
        catch (CamusDBException)
        {
            // A constant that does not evaluate (1 / 0, an unknown parameter) fails for each row.
            return null;
        }
    }

    /// <summary>
    /// True when <paramref name="root"/> reads no column, runs no subquery and calls no function that can give
    /// a new value each time. The name of a function and the target type of a cast are identifiers but no
    /// columns.
    /// </summary>
    private static bool IsConstant(NodeAst root)
    {
        if (root.nodeType is NodeType.Integer or NodeType.Float or NodeType.String or NodeType.Bool or NodeType.Null or NodeType.Placeholder)
            return true;

        Stack<NodeAst> pending = new();
        pending.Push(root);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            if (node.nodeType is NodeType.Identifier or NodeType.Select
                || SubqueryNodeScan.IsSubquery(node.nodeType))
                return false;

            NodeAst? name = NodeAstWalk.FunctionOrTypeName(node);
            Push(node.leftAst);
            Push(node.rightAst);
            Push(node.extendedOne);
            Push(node.extendedTwo);
            Push(node.extendedThree);
            Push(node.extendedFour);
            Push(node.extendedFive);
            Push(node.extendedSix);
            Push(node.extendedSeven);

            void Push(NodeAst? child)
            {
                if (child is not null && !ReferenceEquals(child, name))
                    pending.Push(child);
            }
        }

        return !ScalarFunctionEvaluator.ContainsPerCallVolatileFunction(root);
    }

    private static bool Compares(Operand? left, Operand? right) =>
        left is { } l && right is { } r
        && ComparisonTypeRule.HasRule(l.Type, r.Type)
        && ParsesAs(l, r.Type.Type)
        && ParsesAs(r, l.Type.Type);

    /// <summary>
    /// False for a string that a comparison with a value of type <paramref name="other"/> parses and that may
    /// not parse: any string column, and a constant that is no date.
    /// </summary>
    private static bool ParsesAs(Operand operand, ColumnType other) =>
        operand.Type.Type != ColumnType.String
        || !TemporalComparison.IsTemporal(other)
        || (operand.Constant is { } constant && CastScalarFunctions.TryParseTemporalText(constant.StrValue ?? "", other, out _));

    private static bool MembershipCannotFail(NodeAst node, ConditionalResultTypes.ColumnTypeLookup typeOf, Dictionary<string, ColumnValue>? parameters)
    {
        Operand? tested = OperandOf(node.leftAst, typeOf, parameters);

        // The result of a subquery has one type for all its values, so a long list is not walked.
        if (SubqueryResultTypes.TypeOf(node) is { } listType)
            return Compares(tested, new Operand(listType, null));

        foreach (NodeAst item in SubqueryValueListAst.Items(node.rightAst))
        {
            if (!Compares(tested, OperandOf(item, typeOf, parameters)))
                return false;
        }

        return tested is not null;
    }

    /// <summary>
    /// A pattern that ends with the escape character is an error for the text that reaches it
    /// (<see cref="LikeMatcher"/>), so a pattern with one is refused.
    /// </summary>
    private static bool PatternCannotFail(NodeAst node, ConditionalResultTypes.ColumnTypeLookup typeOf, Dictionary<string, ColumnValue>? parameters) =>
        OperandOf(node.leftAst, typeOf, parameters) is { Type.Type: ColumnType.String }
        && OperandOf(node.rightAst, typeOf, parameters) is { Type.Type: ColumnType.String, Constant.StrValue: { } pattern }
        && !pattern.Contains('\\');
}
