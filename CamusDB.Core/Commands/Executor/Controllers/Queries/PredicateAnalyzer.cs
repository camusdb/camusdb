
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Parses WHERE clauses into index-friendly comparisons and residual filters.
/// </summary>
public static class PredicateAnalyzer
{
    public static PredicateAnalysis Analyze(NodeAst? where, Dictionary<string, ColumnValue>? parameters)
    {
        if (where is null)
            return PredicateAnalysis.Empty;

        List<NodeAst> conjuncts = [];
        CollectAndConjuncts(where, conjuncts);

        List<AnalyzedComparison> indexable = [];
        List<AnalyzedColumnComparison> columnComparisons = [];
        List<AnalyzedInList> inListComparisons = [];
        List<NodeAst> residual = [];

        foreach (NodeAst conjunct in conjuncts)
        {
            if (TryAnalyzeBetween(conjunct, parameters, out List<AnalyzedComparison>? betweenComparisons))
            {
                indexable.AddRange(betweenComparisons!);
                continue;
            }

            if (TryAnalyzeInMembership(conjunct, parameters, out AnalyzedInList? inList)
                || TryAnalyzeEqualityDisjunction(conjunct, parameters, indexable, out inList))
            {
                inListComparisons.Add(inList!);
                continue;
            }

            if (TryAnalyzeColumnConstantComparison(conjunct, parameters, out AnalyzedComparison? comparison)
                || TryAnalyzeNullTest(conjunct, out comparison))
                indexable.Add(comparison!);
            else if (TryAnalyzeColumnColumnComparison(conjunct, out AnalyzedColumnComparison? columnComparison))
                columnComparisons.Add(columnComparison!);
            else
                residual.Add(conjunct);
        }

        return new PredicateAnalysis(indexable, columnComparisons, residual, inListComparisons);
    }

    /// <summary>
    /// <c>col IS NULL</c> on a bare column, as a comparison with
    /// <see cref="AnalyzedComparison.IsNullOperator"/>. <c>IS NOT NULL</c> stays a residual conjunct: it
    /// keeps most rows of most columns, so it does not select an index.
    /// </summary>
    private static bool TryAnalyzeNullTest(NodeAst conjunct, out AnalyzedComparison? comparison)
    {
        comparison = null;

        if (conjunct.nodeType != NodeType.ExprIsNull || conjunct.leftAst is not { nodeType: NodeType.Identifier, yytext: { } columnName })
            return false;

        comparison = new AnalyzedComparison(columnName, AnalyzedComparison.IsNullOperator, ColumnValue.Null, conjunct);
        return true;
    }

    public static PredicateAnalysis AnalyzeFilters(List<QueryFilter>? filters)
    {
        if (filters is null || filters.Count == 0)
            return PredicateAnalysis.Empty;

        List<AnalyzedComparison> indexable = new(filters.Count);

        foreach (QueryFilter filter in filters)
        {
            ValidateFilter(filter);
            NodeAst conjunct = BuildFilterConjunct(filter);
            indexable.Add(new AnalyzedComparison(filter.ColumnName, filter.Op, filter.Value, conjunct));
        }

        return new PredicateAnalysis(indexable, [], []);
    }

    public static PredicateAnalysis AnalyzeTicket(QueryTicket ticket)
    {
        PredicateAnalysis whereAnalysis = ticket.AnalyzedWhere ?? Analyze(ticket.Where, ticket.Parameters);
        PredicateAnalysis filterAnalysis = AnalyzeFilters(ticket.Filters);
        return Merge(whereAnalysis, filterAnalysis);
    }

    public static PredicateAnalysis Merge(PredicateAnalysis left, PredicateAnalysis right)
    {
        if (right.IndexableComparisons.Count == 0
            && right.ColumnComparisons.Count == 0
            && right.ResidualConjuncts.Count == 0
            && right.InListComparisons.Count == 0)
            return left;

        if (left.IndexableComparisons.Count == 0
            && left.ColumnComparisons.Count == 0
            && left.ResidualConjuncts.Count == 0
            && left.InListComparisons.Count == 0)
            return right;

        List<AnalyzedComparison> indexable = [.. left.IndexableComparisons, .. right.IndexableComparisons];

        List<AnalyzedColumnComparison> columnComparisons = [.. left.ColumnComparisons, .. right.ColumnComparisons];

        List<NodeAst> residual = [.. left.ResidualConjuncts, .. right.ResidualConjuncts];

        List<AnalyzedInList> inList = [.. left.InListComparisons, .. right.InListComparisons];

        return new PredicateAnalysis(indexable, columnComparisons, residual, inList);
    }

    /// <summary>
    /// Rewrites alias-qualified column references (<c>u.usersId</c>) in the analyzed comparisons to
    /// their bare column names for single base-table queries, using the query's bound
    /// <see cref="QueryRowNameResolver"/>. The grammar folds qualified names into a single
    /// <see cref="NodeType.Identifier"/> whose text keeps the alias prefix, and index columns are
    /// stored unqualified — without this pass no aliased predicate ever matches an index, so every
    /// aliased single-table query (the shape every ORM generates) silently degrades to a full table
    /// scan, and under Serializable that scan takes a whole-table shared range lock.
    ///
    /// <para>Join and derived-table queries use qualified row keys
    /// (<see cref="QueryRowNameResolver.UsesQualifiedRowKeys"/>) and keep their own per-table prefix
    /// handling, so the analysis is returned untouched for them. A reference the resolver rejects
    /// (unknown alias/column) is also left untouched: binding has already validated the query, so
    /// this pass must never introduce a new failure mode.</para>
    /// </summary>
    public static PredicateAnalysis ResolveQualifiedColumnNames(PredicateAnalysis analysis, QueryRowNameResolver? resolver)
    {
        if (resolver is null || resolver.UsesQualifiedRowKeys())
            return analysis;

        List<AnalyzedComparison>? comparisons = null;
        for (int i = 0; i < analysis.IndexableComparisons.Count; i++)
        {
            AnalyzedComparison original = analysis.IndexableComparisons[i];
            string? resolved = TryResolveBareColumnName(original.ColumnName, resolver);
            if (resolved is null)
                continue;

            comparisons ??= [.. analysis.IndexableComparisons];
            comparisons[i] = new AnalyzedComparison(resolved, original.Operator, original.Constant, original.Conjunct);
        }

        List<AnalyzedInList>? inLists = null;
        for (int i = 0; i < analysis.InListComparisons.Count; i++)
        {
            AnalyzedInList original = analysis.InListComparisons[i];
            string? resolved = TryResolveBareColumnName(original.ColumnName, resolver);
            if (resolved is null)
                continue;

            inLists ??= [.. analysis.InListComparisons];
            inLists[i] = original with { ColumnName = resolved };
        }

        if (comparisons is null && inLists is null)
            return analysis;

        return new PredicateAnalysis(
            comparisons ?? analysis.IndexableComparisons,
            analysis.ColumnComparisons,
            analysis.ResidualConjuncts,
            inLists ?? analysis.InListComparisons);
    }

    /// <summary>
    /// Resolves a qualified <c>alias.column</c> reference to its bare column name, or returns null
    /// when the name is already unqualified, the resolver rejects it, or resolution changes nothing.
    /// </summary>
    private static string? TryResolveBareColumnName(string columnName, QueryRowNameResolver resolver)
    {
        if (!columnName.Contains('.'))
            return null;

        try
        {
            string resolved = resolver.ResolveRowLookupKey(columnName);
            return string.Equals(resolved, columnName, StringComparison.Ordinal) ? null : resolved;
        }
        catch (CamusDBException)
        {
            // Binding already validated the query; an unresolvable reference here (e.g. a filter
            // synthesized outside the binder) keeps its original name and simply stays un-indexed.
            return null;
        }
    }

    /// <summary>
    /// Rewrites a boolean column tested on its own — <c>WHERE Enabled</c>, <c>WHERE NOT Enabled</c>,
    /// or an <c>IS [NOT] TRUE/FALSE</c> truth test — into the equivalent equality comparison
    /// <c>Enabled = true</c> / <c>Enabled = false</c>, moving it out of the residual filter and
    /// into the indexable set. The negated truth tests also accept NULL, so they are only rewritten
    /// on a NOT NULL column; see <see cref="TryAnalyzeBareBooleanColumn"/>.
    ///
    /// <para>Without this pass a bare column reference matches none of <see cref="Analyze"/>'s
    /// comparison recognizers and stays residual, so it contributes no equality bound. When such a
    /// column leads a composite index the entire index becomes unusable — index selection requires
    /// a contiguous equality prefix starting at the first index column — and the query degrades to
    /// a full table scan even when every other predicate matches the remaining index columns. ORMs
    /// emit this shape routinely for boolean columns, so the degradation is easy to hit and
    /// invisible in the SQL text.</para>
    ///
    /// <para>Only <see cref="ColumnType.Bool"/> columns are rewritten. A bare non-boolean column is not
    /// a condition: the binding refuses it, and a plan built without a binding leaves it residual, so
    /// the execution filter refuses it (<see cref="QueryFilterer.ToPredicateResult"/>). A seek on
    /// <c>= true</c> would return rows instead of that error.</para>
    ///
    /// <para>The promoted comparison keeps the <em>original</em> conjunct node, so whenever the
    /// chosen scan does not absorb the bound the execution filter re-evaluates exactly the
    /// expression that was written. Three-valued logic is unchanged either way: a NULL boolean
    /// satisfies neither <c>Enabled</c> nor <c>NOT Enabled</c>, and an equality seek on true/false
    /// likewise never matches a NULL index key.</para>
    ///
    /// <para>Runs before <see cref="ResolveQualifiedColumnNames"/> so a promoted alias-qualified
    /// reference (<c>w.Enabled</c>) is reduced to its bare column name by that pass and can match
    /// an index like any other comparison.</para>
    /// </summary>
    public static PredicateAnalysis NormalizeBooleanColumnPredicates(PredicateAnalysis analysis, TableDescriptor table)
    {
        List<AnalyzedComparison>? promoted = null;
        List<NodeAst>? keptResidual = null;

        for (int i = 0; i < analysis.ResidualConjuncts.Count; i++)
        {
            NodeAst conjunct = analysis.ResidualConjuncts[i];

            if (!TryAnalyzeBareBooleanColumn(conjunct, table, out AnalyzedComparison? comparison))
            {
                keptResidual?.Add(conjunct);
                continue;
            }

            if (keptResidual is null)
            {
                // First promotion: every conjunct examined so far stays residual.
                keptResidual = [];
                for (int j = 0; j < i; j++)
                    keptResidual.Add(analysis.ResidualConjuncts[j]);

                promoted = [];
            }

            promoted!.Add(comparison!);
        }

        if (promoted is null)
            return analysis;

        return new PredicateAnalysis(
            [.. analysis.IndexableComparisons, .. promoted],
            analysis.ColumnComparisons,
            keptResidual!,
            analysis.InListComparisons);
    }

    /// <summary>
    /// Recognizes a conjunct that tests a boolean column on its own — <c>enabled</c>,
    /// <c>NOT enabled</c>, or an <c>IS [NOT] TRUE/FALSE</c> truth test — and expresses it as an
    /// equality against the corresponding boolean constant. Returns false for every other shape,
    /// including a bare reference to a non-boolean column (see
    /// <see cref="NormalizeBooleanColumnPredicates"/> for why those stay residual).
    ///
    /// <para>The negated truth tests need care: <c>x IS NOT TRUE</c> matches FALSE <em>and NULL</em>,
    /// so it is only equivalent to <c>x = FALSE</c> when the column cannot be NULL. On a nullable
    /// column rewriting it would drop the NULL rows, so it is left residual — a single equality bound
    /// cannot express "false or null". The same applies to <c>IS NOT FALSE</c>.</para>
    /// </summary>
    private static bool TryAnalyzeBareBooleanColumn(
        NodeAst conjunct,
        TableDescriptor table,
        out AnalyzedComparison? result)
    {
        result = null;

        NodeAst node = conjunct;
        bool matchTrue;
        bool matchesNullToo;

        switch (node.nodeType)
        {
            // The grammar stores the operand of NOT and of every truth test in leftAst.
            case NodeType.ExprNot:
                // NOT x and x = false agree on NULL: both are non-matching.
                (matchTrue, matchesNullToo) = (false, false);
                break;

            case NodeType.ExprIsTrue:
                (matchTrue, matchesNullToo) = (true, false);
                break;

            case NodeType.ExprIsFalse:
                (matchTrue, matchesNullToo) = (false, false);
                break;

            case NodeType.ExprIsNotTrue:
                (matchTrue, matchesNullToo) = (false, true);
                break;

            case NodeType.ExprIsNotFalse:
                (matchTrue, matchesNullToo) = (true, true);
                break;

            case NodeType.Identifier:
                // A bare column: no wrapper to unwrap, and it agrees with = true on NULL.
                (matchTrue, matchesNullToo) = (true, false);
                break;

            default:
                return false;
        }

        if (node.nodeType != NodeType.Identifier)
        {
            if (node.leftAst is null)
                return false;

            node = node.leftAst;
        }

        if (node.nodeType != NodeType.Identifier || node.yytext is null)
            return false;

        TableColumnSchema? column = FindColumn(node.yytext, table);
        if (column is null || column.Type != ColumnType.Bool)
            return false;

        // An equality bound can never stand in for a predicate that also accepts NULL.
        if (matchesNullToo && !column.NotNull)
            return false;

        result = new AnalyzedComparison(node.yytext, "=", ColumnValue.FromBool(matchTrue), conjunct);
        return true;
    }

    /// <summary>
    /// Looks up <paramref name="columnName"/> in <paramref name="table"/>. Handles alias-qualified
    /// names, which reach predicate analysis before <see cref="ResolveQualifiedColumnNames"/> has
    /// stripped the prefix.
    /// </summary>
    private static TableColumnSchema? FindColumn(string columnName, TableDescriptor table)
    {
        // The hidden key name of a matched index expression is typed by the expression.
        if (DDL.IndexExpressionBinder.IsKeyName(columnName))
            return table.FindColumnOrExpressionKey(columnName);

        int dot = columnName.LastIndexOf('.');
        if (dot >= 0 && dot < columnName.Length - 1)
            columnName = columnName[(dot + 1)..];

        return table.Schema.Columns?.Find(
            c => string.Equals(c.Name, columnName, StringComparison.OrdinalIgnoreCase));
    }

    /// <summary>
    /// Rewrites every indexable constant into the type of the column it is compared to, using the
    /// table schema, so the index selector, the bound-absorption check, and the execution filter all
    /// see like-typed values. Two rewrites apply:
    /// <list type="bullet">
    ///   <item>A bare String literal on a <see cref="ColumnType.Uuid"/> or <see cref="ColumnType.Id"/>
    ///   column is parsed into that type (both encode natively, not via the String path).</item>
    ///   <item>A numeric literal whose type differs from a numeric column is moved into the column's
    ///   domain by <see cref="NumericBoundNormalizer"/>. The evaluator widens a mixed comparison to
    ///   double, but an index key does not, so an unconverted Float64 literal on an Integer64 column
    ///   builds a key that addresses no entry or a bound the scan cannot compare.</item>
    ///   <item>A String, Date or DateTime constant on a date or datetime column is moved into the
    ///   column's type by <see cref="NormalizeTemporalConstant"/>, the conversion the evaluator applies
    ///   (<see cref="TemporalComparison"/>).</item>
    /// </list>
    /// A comparison with no exact rewrite (a fractional equality on an integer column, NaN, a value
    /// outside the <c>long</c> range, a float constant on a NUMERIC column, a Uuid or Id constant on a
    /// String column, a constant whose type has no comparison rule with the column's type, such as a
    /// string on an integer column) stops driving index
    /// selection: it leaves
    /// <see cref="PredicateAnalysis.IndexableComparisons"/> and its conjunct joins
    /// <see cref="PredicateAnalysis.ResidualConjuncts"/>, so the evaluator decides. The planner must
    /// never round such a literal; that would return wrong rows through the index. A constant with no
    /// comparison rule (<see cref="ComparisonTypeRule"/>) must reach the evaluator, which raises the
    /// type error: a seek with it would build a key in the constant's encoding, find nothing, and
    /// return no rows where the table scan reports the error.
    /// <para>Every planner entry that feeds a <see cref="TableDescriptor"/>'s predicates to
    /// <see cref="IndexScanSelector"/> must call this first — the single-table planner, the join-leaf
    /// builders and the cost estimator alike — or an index can disagree with the table scan.</para>
    /// </summary>
    public static PredicateAnalysis CoerceConstantsForColumns(PredicateAnalysis analysis, TableDescriptor table)
    {
        List<AnalyzedComparison>? coerced = null;
        List<NodeAst>? demotedConjuncts = null;

        for (int i = 0; i < analysis.IndexableComparisons.Count; i++)
        {
            AnalyzedComparison original = analysis.IndexableComparisons[i];

            // A NULL test has no constant to convert: it fits a column of every type as it is.
            if (original.IsNullTest)
            {
                coerced?.Add(original);
                continue;
            }

            AnalyzedComparison? mapped = CoerceStringConstant(original, table);

            TableColumnSchema? column = FindColumn(mapped.ColumnName, table);
            if (column is not null
                && (IsUuidOrIdOnStringColumn(mapped.Constant, column.Type) || !ComparisonTypeRule.HasRule(mapped.Constant.Type, column.Type)))
            {
                (demotedConjuncts ??= new()).Add(mapped.Conjunct);
                mapped = null;
            }
            else if (column is not null)
            {
                switch (NormalizeTemporalConstant(mapped.Constant, column.Type, out ColumnValue temporalConstant))
                {
                    case TemporalConstantOutcome.Converted:
                        mapped = new AnalyzedComparison(mapped.ColumnName, mapped.Operator, temporalConstant, mapped.Conjunct);
                        break;

                    case TemporalConstantOutcome.LeaveToEvaluator:
                    case TemporalConstantOutcome.NoExactDate:
                        (demotedConjuncts ??= new()).Add(mapped.Conjunct);
                        mapped = null;
                        break;

                    default:
                        switch (NumericBoundNormalizer.Normalize(mapped.Operator, mapped.Constant, column.Type, out string newOp, out ColumnValue newConstant))
                        {
                            case NumericBoundNormalizer.Outcome.Converted:
                                mapped = new AnalyzedComparison(mapped.ColumnName, newOp, newConstant, mapped.Conjunct);
                                break;

                            case NumericBoundNormalizer.Outcome.LeaveToEvaluator:
                                (demotedConjuncts ??= new()).Add(mapped.Conjunct);
                                mapped = null;
                                break;
                        }
                        break;
                }
            }

            if (mapped is not null && ReferenceEquals(mapped, original) && coerced is null)
                continue;

            if (coerced is null)
            {
                coerced = new List<AnalyzedComparison>(analysis.IndexableComparisons.Count);
                for (int j = 0; j < i; j++)
                    coerced.Add(analysis.IndexableComparisons[j]);
            }

            if (mapped is not null)
                coerced.Add(mapped);
        }

        // IN-list constants feed index lookup keys the same way, so they need the same coercion —
        // an uncoerced String constant on a Uuid/Id column would build a non-matching key and the
        // index-in-list scan would silently return the wrong rows.
        List<AnalyzedInList>? coercedInList = null;
        for (int i = 0; i < analysis.InListComparisons.Count; i++)
        {
            AnalyzedInList original = analysis.InListComparisons[i];
            AnalyzedInList? mapped = CoerceInListConstants(original, table);
            if (ReferenceEquals(mapped, original) && coercedInList is null)
                continue;

            if (coercedInList is null)
            {
                coercedInList = new List<AnalyzedInList>(analysis.InListComparisons.Count);
                for (int j = 0; j < i; j++)
                    coercedInList.Add(analysis.InListComparisons[j]);
            }

            // A list the index cannot seek exactly is evaluated by the filter, as a residual conjunct.
            if (mapped is null)
                (demotedConjuncts ??= new()).Add(original.Conjunct);
            else
                coercedInList.Add(mapped);
        }

        if (coerced is null && coercedInList is null)
            return analysis;

        IReadOnlyList<NodeAst> residual = analysis.ResidualConjuncts;
        if (demotedConjuncts is not null)
            residual = [.. analysis.ResidualConjuncts, .. demotedConjuncts];

        return new PredicateAnalysis(
            coerced ?? analysis.IndexableComparisons,
            analysis.ColumnComparisons,
            residual,
            coercedInList ?? analysis.InListComparisons);
    }

    /// <summary>
    /// Rewrites the items of an IN list into the column's type, as
    /// <see cref="CoerceConstantsForColumns"/> does for a single comparison. Returns null when the
    /// list must not drive an index seek: a NUMERIC column with a float item, which the evaluator
    /// compares as a double and so may match several stored values (see
    /// <see cref="NumericBoundNormalizer"/>), a String column with a Uuid or Id item, or an item whose
    /// type has no comparison rule with the column's type (<see cref="ComparisonTypeRule"/>; the filter
    /// raises the type error). For a String column with a Uuid or Id item, the evaluator
    /// parses the column's string into that type (<see cref="StringOperandCoercion"/>), so every
    /// spelling of the value matches, while a seek finds only one spelling of it. A numeric item that
    /// can equal no value of the column's type (<c>1.5</c> on an integer column) is dropped.
    /// </summary>
    private static AnalyzedInList? CoerceInListConstants(AnalyzedInList inList, TableDescriptor table)
    {
        TableColumnSchema? column = FindColumn(inList.ColumnName, table);
        if (column is null)
            return inList;

        if (inList.Values is UnknownValueList unknown)
            return CanSeekEveryValue(unknown, column) ? inList : null;

        for (int i = 0; i < inList.Values.Count; i++)
        {
            if (IsUuidOrIdOnStringColumn(inList.Values[i], column.Type)
                || !ComparisonTypeRule.HasRule(inList.Values[i].Type, column.Type))
                return null;
        }

        ColumnType? stringTarget = column.Type is ColumnType.Uuid or ColumnType.Id ? column.Type : null;
        bool numericColumn = NumericBoundNormalizer.IsNumeric(column.Type);
        bool temporalColumn = TemporalComparison.IsTemporal(column.Type);
        if (stringTarget is null && !numericColumn && !temporalColumn)
        {
            // A date or datetime item on a String column parses each stored string, so a seek, which
            // finds one spelling, cannot answer it.
            if (column.Type == ColumnType.String && HasTemporalItem(inList.Values))
                return null;

            return inList;
        }

        List<ColumnValue>? values = null;
        for (int i = 0; i < inList.Values.Count; i++)
        {
            ColumnValue original = inList.Values[i];
            ColumnValue? replacement = original;

            // An item with no exact seek key that can still match rows (a float on a NUMERIC column)
            // takes the whole list off the index; the filter evaluates it.
            if (numericColumn
                && NumericBoundNormalizer.NormalizeInListItem(original, column.Type, out _) == NumericBoundNormalizer.ItemOutcome.LeaveToEvaluator)
                return null;

            if (stringTarget is not null)
            {
                if (original.Type == ColumnType.String)
                {
                    // An invalid literal stays as-is; it simply matches nothing.
                    replacement = TryCoerceStringTo(original, stringTarget.Value) ?? original;
                }
            }
            else if (temporalColumn)
            {
                switch (NormalizeTemporalConstant(original, column.Type, out ColumnValue converted))
                {
                    case TemporalConstantOutcome.Converted:
                        replacement = converted;
                        break;

                    // A string that does not parse: the filter raises the parse error.
                    case TemporalConstantOutcome.LeaveToEvaluator:
                        return null;

                    // A datetime that is not a midnight equals no date, so the item is dropped.
                    case TemporalConstantOutcome.NoExactDate:
                        replacement = null;
                        break;
                }
            }
            else if (numericColumn)
            {
                // Only equality applies to a list item, so an item the column's domain cannot hold
                // exactly (1.5 on an INT column) matches nothing and is dropped from the list.
                replacement = NumericBoundNormalizer.NormalizeInListItem(original, column.Type, out ColumnValue converted) switch
                {
                    NumericBoundNormalizer.ItemOutcome.Converted => converted,
                    NumericBoundNormalizer.ItemOutcome.Drop => null,
                    _ => original,
                };
            }

            if (ReferenceEquals(replacement, original) && values is null)
                continue;

            if (values is null)
            {
                values = new List<ColumnValue>(inList.Values.Count);
                for (int j = 0; j < i; j++)
                    values.Add(inList.Values[j]);
            }

            if (replacement is not null)
                values.Add(replacement);
        }

        return values is null ? inList : inList with { Values = values };
    }

    /// <summary>
    /// The rule of <see cref="CoerceInListConstants"/> for a list whose values are not known, from the type of
    /// the subquery's column alone. A column of unknown type is taken as one that fits.
    /// </summary>
    private static bool CanSeekEveryValue(UnknownValueList values, TableColumnSchema column)
    {
        if (values.Type is not { } type)
            return true;

        if (!ComparisonTypeRule.HasRule(type, column.Type))
            return false;

        return column.Type switch
        {
            ColumnType.String => !StringOperandCoercion.IsTarget(type) && !TemporalComparison.IsTemporal(type),
            ColumnType.Numeric => type is not (ColumnType.Float64 or ColumnType.Float32),
            _ => true,
        };
    }

    /// <summary>
    /// True for a Uuid or Id constant compared to a String column. The evaluator parses each stored
    /// string into the constant's type, so a lower-case and an upper-case spelling of one UUID both
    /// equal it; an index key built from the constant addresses no String entry at all. Such a
    /// predicate must be left to the evaluator.
    /// </summary>
    private static bool IsUuidOrIdOnStringColumn(ColumnValue constant, ColumnType columnType) =>
        columnType == ColumnType.String && StringOperandCoercion.IsTarget(constant.Type);

    private static bool HasTemporalItem(IReadOnlyList<ColumnValue> values)
    {
        for (int i = 0; i < values.Count; i++)
        {
            if (TemporalComparison.IsTemporal(values[i].Type))
                return true;
        }

        return false;
    }

    /// <summary>The result of <see cref="NormalizeTemporalConstant"/>.</summary>
    private enum TemporalConstantOutcome
    {
        /// <summary>The pair is not covered by the temporal rule. The constant is unchanged.</summary>
        NotApplicable,

        /// <summary>The constant was converted into the column's type exactly.</summary>
        Converted,

        /// <summary>The evaluator must decide: a string that does not parse (the evaluator raises the
        /// parse error), or a date or datetime constant on a String column.</summary>
        LeaveToEvaluator,

        /// <summary>A datetime that is not a midnight, on a date column. It equals no stored date, and
        /// as a range bound it has no exact date key, so a comparison leaves index selection and an IN
        /// item is dropped.</summary>
        NoExactDate,
    }

    /// <summary>
    /// Moves a constant compared to a date or datetime column into the column's type, by the rule the
    /// evaluator applies (<see cref="TemporalComparison"/>): a string is parsed with the CAST parse, a
    /// date widens to the datetime at its midnight, and a datetime at midnight becomes that date. An
    /// index key built from an unconverted constant uses the constant's encoding, so a seek could miss
    /// rows the table scan returns.
    /// </summary>
    private static TemporalConstantOutcome NormalizeTemporalConstant(ColumnValue constant, ColumnType columnType, out ColumnValue converted)
    {
        converted = constant;

        if (constant.Type == columnType || constant.Type == ColumnType.Null)
            return TemporalConstantOutcome.NotApplicable;

        if (columnType == ColumnType.String)
            return TemporalComparison.IsTemporal(constant.Type)
                ? TemporalConstantOutcome.LeaveToEvaluator
                : TemporalConstantOutcome.NotApplicable;

        if (!TemporalComparison.IsTemporal(columnType))
            return TemporalConstantOutcome.NotApplicable;

        switch (constant.Type)
        {
            case ColumnType.String:
                if (!CastScalarFunctions.TryParseTemporalText(constant.StrValue ?? "", columnType, out converted))
                {
                    converted = constant;
                    return TemporalConstantOutcome.LeaveToEvaluator;
                }

                return TemporalConstantOutcome.Converted;

            case ColumnType.Date:
                converted = TemporalComparison.WidenDate(constant);
                return TemporalConstantOutcome.Converted;

            case ColumnType.DateTime:
                if (constant.LongValue % TimeSpan.TicksPerDay != 0)
                    return TemporalConstantOutcome.NoExactDate;

                converted = new ColumnValue(ColumnType.Date, constant.LongValue);
                return TemporalConstantOutcome.Converted;

            default:
                return TemporalConstantOutcome.NotApplicable;
        }
    }

    private static AnalyzedComparison CoerceStringConstant(AnalyzedComparison comparison, TableDescriptor table)
    {
        if (comparison.Constant is not { Type: ColumnType.String } constant)
            return comparison;

        ColumnType? target = TargetCoercionType(comparison.ColumnName, table);
        if (target is null)
            return comparison;

        ColumnValue? coerced = TryCoerceStringTo(constant, target.Value);
        if (coerced is null)
            return comparison; // invalid literal: leave it — it can match nothing, and it must not throw here

        return new AnalyzedComparison(comparison.ColumnName, comparison.Operator, coerced, comparison.Conjunct);
    }

    /// <summary>
    /// The type a bare String constant compared to <paramref name="columnName"/> must be coerced to
    /// so it builds a matching native index key — Uuid and Id, which no longer share String's
    /// encoding. Returns null for every other column type (no coercion). Handles alias-qualified names.
    /// </summary>
    private static ColumnType? TargetCoercionType(string columnName, TableDescriptor table)
    {
        TableColumnSchema? column = FindColumn(columnName, table);
        return column?.Type is ColumnType.Uuid or ColumnType.Id ? column.Type : null;
    }

    /// <summary>
    /// Coerces a String constant to <paramref name="target"/> (Uuid/Id), or returns null when the
    /// literal is not a valid value of that type. A null result means "unsatisfiable, leave it alone":
    /// the constant stays a String that can equal no stored Uuid/Id, so the query returns no rows —
    /// coercion must never throw during planning just because a literal is malformed.
    /// </summary>
    private static ColumnValue? TryCoerceStringTo(ColumnValue constant, ColumnType target)
    {
        try
        {
            return target == ColumnType.Uuid
                ? ColumnValue.FromUuidString(constant.StrValue!)
                : CastScalarFunctions.CoerceToColumnType(constant, ColumnType.Id);
        }
        catch (CamusDBException)
        {
            return null;
        }
    }

    /// <summary>
    /// The conjuncts that <paramref name="scanStep"/> does not absorb, as one conjunction in the order of
    /// <see cref="FilterConjunctOrder"/>. For a filter with no correlated subquery, such as the filter of a
    /// join leaf; see <see cref="BuildExecutionFilters"/>.
    /// </summary>
    public static NodeAst? BuildExecutionFilter(
        PredicateAnalysis analysis,
        QueryPlanStep? scanStep,
        TableDescriptor table,
        NodeAst? absorbedInListConjunct = null,
        NodeAst? written = null,
        Dictionary<string, ColumnValue>? parameters = null) =>
        CombineConjuncts(OrderUnabsorbedConjuncts(analysis, scanStep, table, absorbedInListConjunct, written, parameters));

    /// <summary>
    /// The conjuncts that <paramref name="scanStep"/> does not absorb, as the filter the scan evaluates and
    /// the filter that runs correlated subqueries (<see cref="ExecutionFilters"/>).
    /// </summary>
    /// <param name="absorbedInListConjunct">The IN conjunct an IN-list scan took, or null.</param>
    /// <param name="written">The WHERE as written, which gives the conjuncts that must not change places their order.</param>
    internal static ExecutionFilters BuildExecutionFilters(
        PredicateAnalysis analysis,
        QueryPlanStep? scanStep,
        TableDescriptor table,
        NodeAst? absorbedInListConjunct,
        NodeAst? written,
        Dictionary<string, ColumnValue>? parameters) =>
        FilterConjunctOrder.Split(OrderUnabsorbedConjuncts(analysis, scanStep, table, absorbedInListConjunct, written, parameters));

    private static List<NodeAst> OrderUnabsorbedConjuncts(
        PredicateAnalysis analysis,
        QueryPlanStep? scanStep,
        TableDescriptor table,
        NodeAst? absorbedInListConjunct,
        NodeAst? written,
        Dictionary<string, ColumnValue>? parameters)
    {
        // Made at the first conjunct: a point lookup absorbs its whole WHERE and orders nothing.
        FilterConjunctOrder? order = null;

        foreach (AnalyzedComparison comparison in analysis.IndexableComparisons)
        {
            if (scanStep is null || !IndexScanBoundAnalysis.IsComparisonAbsorbedByScan(comparison, scanStep, table))
                AddAnalyzed(comparison.ColumnName, comparison.Conjunct);
        }

        foreach (AnalyzedColumnComparison comparison in analysis.ColumnComparisons)
            Order().Add(comparison.Conjunct);

        // IN-list comparisons: include as residual filter unless absorbed by an IndexInListScanNode.
        foreach (AnalyzedInList inList in analysis.InListComparisons)
        {
            if (!ReferenceEquals(inList.Conjunct, absorbedInListConjunct))
                AddAnalyzed(inList.ColumnName, inList.Conjunct);
        }

        foreach (NodeAst conjunct in analysis.ResidualConjuncts)
            Order().Add(conjunct);

        return order?.ToList() ?? [];

        FilterConjunctOrder Order() =>
            order ??= new FilterConjunctOrder(written, ConditionalResultTypes.LookupFor(table.Schema), parameters);

        // CoerceConstantsForColumns keeps a comparison only when its constant has a comparison rule with the
        // column, so it cannot fail. A comparison on an index expression still evaluates the expression on
        // the row, and the expression can.
        void AddAnalyzed(string columnName, NodeAst conjunct)
        {
            if (DDL.IndexExpressionBinder.IsKeyName(columnName))
                Order().Add(conjunct);
            else
                Order().AddSafe(conjunct);
        }
    }

    /// <summary>
    /// Rebuilds a conjunction from its conjuncts. A long conjunction is built balanced through
    /// <see cref="ExpressionChains.Combine"/>: a residual filter can keep thousands of conjuncts of a
    /// generated WHERE clause, and a left-deep rebuild would restore the depth the parser removed.
    /// </summary>
    internal static NodeAst? CombineConjuncts(IReadOnlyCollection<NodeAst> conjuncts)
    {
        if (conjuncts.Count == 0)
            return null;

        if (conjuncts.Count == 1)
            return conjuncts.First();

        return ExpressionChains.Combine(NodeType.ExprAnd, conjuncts as IReadOnlyList<NodeAst> ?? conjuncts.ToList());
    }

    /// <summary>
    /// Appends the conjuncts of <paramref name="node"/> in source order, whatever the shape of its
    /// AND chain. Iterative; see <see cref="ExpressionChains.Flatten"/>.
    /// </summary>
    internal static void CollectAndConjuncts(NodeAst node, ICollection<NodeAst> conjuncts)
    {
        if (conjuncts is List<NodeAst> list)
        {
            ExpressionChains.Flatten(node, NodeType.ExprAnd, list);
            return;
        }

        List<NodeAst> flattened = [];
        ExpressionChains.Flatten(node, NodeType.ExprAnd, flattened);

        foreach (NodeAst conjunct in flattened)
            conjuncts.Add(conjunct);
    }

    /// <summary>
    /// Recognizes <c>column IN (v1, v2, …)</c> where the LHS is a bare column identifier and
    /// every RHS item is a constant or resolved parameter. NULL items are silently dropped
    /// (a NULL list value matches nothing in SQL). Returns false for expressions, column
    /// references in the list, or subqueries — those stay residual.
    /// </summary>
    private static bool TryAnalyzeInMembership(
        NodeAst conjunct,
        Dictionary<string, ColumnValue>? parameters,
        out AnalyzedInList? result)
    {
        result = null;

        if (conjunct.nodeType != NodeType.ExprInMembership)
            return false;

        if (conjunct.leftAst?.nodeType != NodeType.Identifier || conjunct.leftAst.yytext is null)
            return false;

        if (SubqueryListFacts.Of(conjunct) is { Ran: false } notRun)
        {
            result = new AnalyzedInList(conjunct.leftAst.yytext, new UnknownValueList(notRun.Rows, notRun.Type?.Type), conjunct);
            return true;
        }

        if (conjunct.rightAst is null)
            return false;

        List<ColumnValue> values = [];
        bool containsNull = SubqueryValueListAst.ListContainsRemovedNull(conjunct);
        if (!TryExtractInListValues(conjunct.rightAst, parameters, values, ref containsNull))
            return false;

        // An all-NULL list still has an empty non-null values list — valid but zero seeks.
        string columnName = conjunct.leftAst.yytext;
        result = new AnalyzedInList(columnName, values, conjunct, containsNull);
        return true;
    }

    /// <summary>
    /// Recognizes an OR chain of equalities that is an IN list, in two forms:
    /// <list type="bullet">
    ///   <item><c>column = v1 OR column = v2 OR …</c>: every operand is an equality between the same
    ///     bare column and a constant or resolved parameter.</item>
    ///   <item><c>(a = x AND b = v1) OR (a = x AND b = v2) OR …</c>: every operand is an AND chain of
    ///     such equalities on the same set of columns, and exactly one column (<c>b</c>) takes
    ///     another constant in some operand. An ORM emits this form for a list of composite keys
    ///     that share all but their last column.</item>
    /// </list>
    /// As a WHERE conjunct the first form keeps exactly the rows of <c>column IN (v1, v2, …)</c>,
    /// and the second form keeps the rows of <c>a = x AND b IN (v1, v2, …)</c>, by the distributive
    /// law, which holds in three-valued logic. So the chain is analyzed as that list and can drive
    /// the same index seeks. Without this the chain is a residual conjunct, and the statement reads
    /// the whole table for a predicate that names its rows.
    /// <para>The conjunct of the result is the OR chain itself. A scan that absorbs the list drops
    /// it from the filter; every other plan evaluates it unchanged. For the second form each column
    /// that holds one constant in every operand also goes into <paramref name="impliedEqualities"/>,
    /// with the equality of the first operand as its conjunct. The OR chain implies that equality,
    /// so it can bound an index scan, or be the equality prefix of the IN-list seeks, and a filter
    /// that also evaluates it changes no result. An IN-list scan does not absorb those equalities:
    /// they stay in the residual filter, which keeps the seek keys honest when another conjunct
    /// fixes the same column to another value.</para>
    /// <para>An operand of any other shape (another operator, a NULL constant, an expression, a
    /// column twice in one operand, another set of columns, two columns that vary) leaves the whole
    /// chain residual. The equivalence holds for a conjunct only: under NOT the two forms differ on
    /// NULL, and the analyzer never looks below a conjunct.</para>
    /// </summary>
    private static bool TryAnalyzeEqualityDisjunction(
        NodeAst conjunct,
        Dictionary<string, ColumnValue>? parameters,
        List<AnalyzedComparison> impliedEqualities,
        out AnalyzedInList? result)
    {
        result = null;

        if (conjunct.nodeType != NodeType.ExprOr)
            return false;

        List<NodeAst> operands = [];
        ExpressionChains.Flatten(conjunct, NodeType.ExprOr, operands);

        List<NodeAst> terms = [];
        List<AnalyzedComparison>[] equalities = new List<AnalyzedComparison>[operands.Count];

        for (int i = 0; i < operands.Count; i++)
        {
            terms.Clear();
            ExpressionChains.Flatten(operands[i], NodeType.ExprAnd, terms);

            List<AnalyzedComparison> operandEqualities = new(terms.Count);
            foreach (NodeAst term in terms)
            {
                if (term.nodeType != NodeType.ExprEquals
                    || !TryAnalyzeColumnConstantComparison(term, parameters, out AnalyzedComparison? equality)
                    || FindEquality(operandEqualities, equality!.ColumnName) is not null)
                    return false;

                operandEqualities.Add(equality);
            }

            if (operandEqualities.Count == 0
                || (i > 0 && operandEqualities.Count != equalities[0].Count))
                return false;

            equalities[i] = operandEqualities;
        }

        List<AnalyzedComparison> first = equalities[0];

        // An operand of one equality each is the first form: the list column is that column, and
        // the values may repeat. In the second form it is the one column whose constant varies.
        bool singleColumn = first.Count == 1;
        string? listColumn = singleColumn ? first[0].ColumnName : null;
        List<AnalyzedComparison> common = new(first.Count - 1);

        foreach (AnalyzedComparison column in first)
        {
            bool sameInEveryOperand = true;

            // Every operand has as many equalities as the first one, so an operand that holds each
            // of its columns has the same set of columns.
            for (int i = 1; i < equalities.Length; i++)
            {
                AnalyzedComparison? other = FindEquality(equalities[i], column.ColumnName);
                if (other is null)
                    return false;

                if (!SameConstant(column.Constant, other.Constant))
                    sameInEveryOperand = false;
            }

            if (singleColumn)
                break;

            if (sameInEveryOperand)
            {
                common.Add(column);
                continue;
            }

            if (listColumn is not null)
                return false;

            listColumn = column.ColumnName;
        }

        // Every operand the same conjunction of several equalities: not a list.
        if (listColumn is null)
            return false;

        List<ColumnValue> values = new(operands.Count);
        foreach (List<AnalyzedComparison> operandEqualities in equalities)
            values.Add(FindEquality(operandEqualities, listColumn)!.Constant);

        impliedEqualities.AddRange(common);

        result = new AnalyzedInList(listColumn, values, conjunct);
        return true;
    }

    private static AnalyzedComparison? FindEquality(List<AnalyzedComparison> equalities, string columnName)
    {
        foreach (AnalyzedComparison equality in equalities)
        {
            if (string.Equals(equality.ColumnName, columnName, StringComparison.OrdinalIgnoreCase))
                return equality;
        }

        return null;
    }

    /// <summary>
    /// True when two constants of an OR chain are the same value. Constants of two types are taken
    /// as different: the analyzer runs before the constants are coerced to the column type, and
    /// <see cref="ColumnValue.CompareTo"/> refuses two types.
    /// </summary>
    private static bool SameConstant(ColumnValue a, ColumnValue b)
        => a.Type == b.Type && a.CompareTo(b) == 0;

    private static bool TryExtractInListValues(
        NodeAst node,
        Dictionary<string, ColumnValue>? parameters,
        List<ColumnValue> values,
        ref bool containsNull)
    {
        if (node.nodeType == NodeType.ExprList)
        {
            if (node.leftAst is not null && !TryExtractInListValues(node.leftAst, parameters, values, ref containsNull))
                return false;

            if (node.rightAst is not null && !TryExtractInListValues(node.rightAst, parameters, values, ref containsNull))
                return false;
                
            return true;
        }

        // Reject bare column references in the list, and an item that can give a new value for each row
        // (see TryGetConstant).
        if (node.nodeType == NodeType.Identifier || ScalarFunctionEvaluator.ContainsPerCallVolatileFunction(node))
            return false;

        ColumnValue? value;
        try
        {
            value = SqlExecutor.EvalExpr(node, new Dictionary<string, ColumnValue>(), parameters);
        }
        catch (CamusDBException)
        {
            return false;
        }

        // NULL list values match nothing, so a seek skips them; the predicate's value still
        // depends on them (no match plus a NULL item is UNKNOWN), so record that one was seen.
        if (value.Type != ColumnType.Null)
            values.Add(value);
        else
            containsNull = true;

        return true;
    }

    private static bool TryAnalyzeBetween(
        NodeAst conjunct,
        Dictionary<string, ColumnValue>? parameters,
        out List<AnalyzedComparison>? comparisons)
    {
        comparisons = null;

        if (conjunct.nodeType != NodeType.ExprBetween)
            return false;

        if (conjunct.leftAst?.nodeType != NodeType.Identifier || conjunct.leftAst.yytext is null)
            return false;

        if (conjunct.extendedOne is null || conjunct.extendedTwo is null)
            return false;

        if (!TryGetConstant(conjunct.extendedOne, parameters, out ColumnValue? low) || low is null)
            return false;

        if (!TryGetConstant(conjunct.extendedTwo, parameters, out ColumnValue? high) || high is null)
            return false;

        string columnName = conjunct.leftAst.yytext;
        comparisons =
        [
            new AnalyzedComparison(
                columnName,
                ">=",
                low,
                BuildComparisonConjunct(conjunct.leftAst, conjunct.extendedOne, NodeType.ExprGreaterEqualsThan)),
            new AnalyzedComparison(
                columnName,
                "<=",
                high,
                BuildComparisonConjunct(conjunct.leftAst, conjunct.extendedTwo, NodeType.ExprLessEqualsThan)),
        ];

        return true;
    }

    private static NodeAst BuildComparisonConjunct(NodeAst column, NodeAst constant, NodeType nodeType) =>
        new(
            nodeType,
            column,
            constant,
            extendedOne: null,
            extendedTwo: null,
            extendedThree: null,
            extendedFour: null,
            extendedFive: null,
            yytext: null);

    private static bool TryAnalyzeColumnConstantComparison(
        NodeAst conjunct,
        Dictionary<string, ColumnValue>? parameters,
        out AnalyzedComparison? comparison)
    {
        comparison = null;

        string? op = TryGetComparisonOperator(conjunct.nodeType);
        if (op is null)
            return false;

        // Canonical form: column OP constant. Try this first so that column-vs-column
        // comparisons (where the right side is an identifier, not a constant) fall through
        // to the column-column analyzer instead of being mistaken for the mirrored form.
        if (conjunct.leftAst?.nodeType == NodeType.Identifier
            && conjunct.leftAst.yytext is not null
            && conjunct.rightAst is not null
            && TryGetConstant(conjunct.rightAst, parameters, out ColumnValue? rightConstant)
            && rightConstant is not null)
        {
            comparison = new AnalyzedComparison(conjunct.leftAst.yytext, op, rightConstant, conjunct);
            return true;
        }

        // Mirrored form: constant OP column (e.g. str_id('…') = id, 5 > age). Swap the sides
        // for index matching and flip the operator. The original conjunct is preserved so
        // residual evaluation is unaffected when the scan does not absorb the comparison.
        if (conjunct.rightAst?.nodeType == NodeType.Identifier
            && conjunct.rightAst.yytext is not null
            && conjunct.leftAst is not null
            && TryGetConstant(conjunct.leftAst, parameters, out ColumnValue? leftConstant)
            && leftConstant is not null)
        {
            comparison = new AnalyzedComparison(conjunct.rightAst.yytext, MirrorOperator(op), leftConstant, conjunct);
            return true;
        }

        return false;
    }

    /// <summary>
    /// Flips a comparison operator when the column and constant operands are swapped, so that
    /// <c>constant OP column</c> matches an index the same way <c>column OP' constant</c> would.
    /// </summary>
    private static string MirrorOperator(string op)
    {
        return op switch
        {
            ">" => "<",
            ">=" => "<=",
            "<" => ">",
            "<=" => ">=",
            _ => op, // "=" and "!=" are symmetric
        };
    }

    private static bool TryAnalyzeColumnColumnComparison(
        NodeAst conjunct,
        out AnalyzedColumnComparison? comparison)
    {
        comparison = null;

        if (conjunct.leftAst?.nodeType != NodeType.Identifier || conjunct.leftAst.yytext is null)
            return false;

        if (conjunct.rightAst?.nodeType != NodeType.Identifier || conjunct.rightAst.yytext is null)
            return false;

        string? op = TryGetComparisonOperator(conjunct.nodeType);
        if (op is null)
            return false;

        comparison = new AnalyzedColumnComparison(
            conjunct.leftAst.yytext,
            op,
            conjunct.rightAst.yytext,
            conjunct);
        return true;
    }

    private static string? TryGetComparisonOperator(NodeType nodeType)
    {
        return nodeType switch
        {
            NodeType.ExprEquals => "=",
            NodeType.ExprNotEquals => "!=",
            NodeType.ExprGreaterThan => ">",
            NodeType.ExprGreaterEqualsThan => ">=",
            NodeType.ExprLessThan => "<",
            NodeType.ExprLessEqualsThan => "<=",
            _ => null,
        };
    }

    /// <summary>
    /// Recognizes a pattern predicate the estimator can price: <c>column LIKE 'p'</c> or
    /// <c>column ILIKE 'p'</c> with a constant pattern, an <c>OR</c> chain of them on one column,
    /// and <c>NOT</c> over either. The conjunct keeps its place among the residual conjuncts, so
    /// the execution filter is unchanged; this reads it for the estimate only
    /// (<see cref="CardinalityEstimator.PatternSelectivity"/>). A pattern that is a column, an
    /// expression or an unresolved parameter is not recognized.
    /// </summary>
    internal static bool TryAnalyzePattern(NodeAst conjunct, Dictionary<string, ColumnValue>? parameters, out AnalyzedPattern? pattern)
    {
        pattern = null;

        NodeAst node = conjunct;
        bool negated = false;

        if (node.nodeType == NodeType.ExprNot && node.leftAst is not null)
        {
            negated = true;
            node = node.leftAst;
        }

        List<NodeAst> leaves = [];
        ExpressionChains.Flatten(node, NodeType.ExprOr, leaves);

        string? column = null;
        bool ignoreCase = false;
        List<string> patterns = new(leaves.Count);

        foreach (NodeAst leaf in leaves)
        {
            if (leaf.nodeType is not (NodeType.ExprLike or NodeType.ExprILike))
                return false;

            bool leafIgnoreCase = leaf.nodeType == NodeType.ExprILike;

            if (leaf.leftAst?.nodeType != NodeType.Identifier || leaf.leftAst.yytext is null || leaf.rightAst is null)
                return false;

            if (!TryGetConstant(leaf.rightAst, parameters, out ColumnValue? constant)
                || constant is not { Type: ColumnType.String, StrValue: { } text })
                return false;

            if (column is null)
            {
                column = leaf.leftAst.yytext;
                ignoreCase = leafIgnoreCase;
            }
            else if (!string.Equals(column, leaf.leftAst.yytext, StringComparison.OrdinalIgnoreCase) || ignoreCase != leafIgnoreCase)
            {
                return false;
            }

            patterns.Add(text);
        }

        if (column is null)
            return false;

        pattern = new AnalyzedPattern(column, patterns, negated, ignoreCase, conjunct);
        return true;
    }

    /// <summary>
    /// Evaluates <paramref name="nodeAst"/> once, without a row, and gives its value when it is a
    /// non-NULL constant of the statement. An operand with a call that can give a new value for each
    /// row (<see cref="ScalarFunctionEvaluator.ContainsPerCallVolatileFunction"/>) is no constant: a
    /// seek bound taken from one evaluation would stand for every row, and a scan that absorbs the
    /// comparison would then drop the rows the other values match.
    /// </summary>
    internal static bool TryGetConstant(NodeAst nodeAst, Dictionary<string, ColumnValue>? parameters, out ColumnValue? columnValue)
    {
        if (ScalarFunctionEvaluator.ContainsPerCallVolatileFunction(nodeAst))
        {
            columnValue = null;
            return false;
        }

        try
        {
            columnValue = SqlExecutor.EvalExpr(nodeAst, new Dictionary<string, ColumnValue>(), parameters);
            if (columnValue.Type != ColumnType.Null)
                return true;
        }
        catch (CamusDBException)
        {
        }

        columnValue = null;
        return false;
    }

    private static void ValidateFilter(QueryFilter filter)
    {
        if (string.IsNullOrEmpty(filter.ColumnName))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Found empty or null column name in filters");

        if (string.IsNullOrEmpty(filter.Op))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Found empty or null operator in filters");

        switch (filter.Op)
        {
            case "=":
            case "!=":
            case ">":
            case ">=":
            case "<":
            case "<=":
                return;
            default:
                throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Unknown operator :" + filter.Op);
        }
    }

    internal static NodeAst BuildFilterConjunct(QueryFilter filter)
    {
        NodeAst column = new(
            NodeType.Identifier,
            leftAst: null,
            rightAst: null,
            extendedOne: null,
            extendedTwo: null,
            extendedThree: null,
            extendedFour: null,
            extendedFive: null,
            yytext: filter.ColumnName);

        NodeAst constant = BuildConstantAst(filter.Value);

        NodeType nodeType = filter.Op switch
        {
            "=" => NodeType.ExprEquals,
            "!=" => NodeType.ExprNotEquals,
            ">" => NodeType.ExprGreaterThan,
            ">=" => NodeType.ExprGreaterEqualsThan,
            "<" => NodeType.ExprLessThan,
            "<=" => NodeType.ExprLessEqualsThan,
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Unknown operator :" + filter.Op),
        };

        return new NodeAst(
            nodeType,
            column,
            constant,
            extendedOne: null,
            extendedTwo: null,
            extendedThree: null,
            extendedFour: null,
            extendedFive: null,
            yytext: null);
    }

    private static NodeAst BuildConstantAst(ColumnValue value)
    {
        return value.Type switch
        {
            ColumnType.Integer64 => new NodeAst(
                NodeType.Integer,
                leftAst: null,
                rightAst: null,
                extendedOne: null,
                extendedTwo: null,
                extendedThree: null,
                extendedFour: null,
                extendedFive: null,
                yytext: value.LongValue.ToString()),
            ColumnType.Float64 => new NodeAst(
                NodeType.Float,
                leftAst: null,
                rightAst: null,
                extendedOne: null,
                extendedTwo: null,
                extendedThree: null,
                extendedFour: null,
                extendedFive: null,
                yytext: value.FloatValue.ToString("R", System.Globalization.CultureInfo.InvariantCulture)),
            ColumnType.Bool => value.BoolValue ? NodeAst.True : NodeAst.False,
            ColumnType.String => new NodeAst(
                NodeType.String,
                leftAst: null,
                rightAst: null,
                extendedOne: null,
                extendedTwo: null,
                extendedThree: null,
                extendedFour: null,
                extendedFive: null,
                // Must go through the shared quoter: yytext is a source *token*, not a value, and a
                // hand-wrapped one silently corrupts anything the decoder treats as special.
                yytext: SqlStringLiteral.Quote(value.StrValue ?? "")),
            ColumnType.Id => new NodeAst(
                NodeType.ObjectIdLiteral,
                leftAst: null,
                rightAst: null,
                extendedOne: null,
                extendedTwo: null,
                extendedThree: null,
                extendedFour: null,
                extendedFive: null,
                yytext: value.StrValue),
            ColumnType.Null => NodeAst.Null,
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInternalOperation, "Unsupported filter constant type: " + value.Type),
        };
    }
}
