
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Collects the hidden aggregate-workspace columns a HAVING predicate needs. The evaluator
/// (<see cref="QueryHavingEvaluator"/>, and the general expression evaluator below it) reads a name
/// by its own text, so every name the predicate holds outside an aggregate must be a key of the
/// workspace row. A name that is already a select item's row key costs nothing. Any other resolvable
/// name (a group key that is not projected; a qualified <c>a0.c1</c> whose item is keyed <c>g0</c> or
/// <c>c1</c>) becomes a hidden column keyed by that text, evaluated per group from the expression it
/// resolves to. The binder has already refused a name that resolves to nothing.
/// </summary>
internal static class QueryHavingWorkspace
{
    public static bool NeedsExpandedGlobalAggregate(QueryTicket ticket)
    {
        if (ticket.Having is null || ticket.Projection is null)
            return false;

        return HasHiddenExpressions(ticket.Having, ticket);
    }

    public static bool HasHiddenExpressions(NodeAst havingExpr, QueryTicket ticket)
    {
        HashSet<string> outputNames = new(StringComparer.Ordinal);

        if (ticket.Projection is not null)
        {
            for (int i = 0; i < ticket.Projection.Count; i++)
                outputNames.Add(QueryProjectionResolver.GetOutputNameFromProjectionExpression(ticket.Projection[i], i));
        }

        return ContainsHiddenExpression(havingExpr, ticket, outputNames, insideAggregate: false);
    }

    public static void AddHiddenProjections(
        NodeAst havingExpr,
        QueryTicket ticket,
        List<QueryAggregator.AnalyzedProjection> projections,
        HashSet<string> outputNames)
    {
        CollectHiddenExpressions(havingExpr, ticket, projections, outputNames, insideAggregate: false);
    }

    private static bool ContainsHiddenExpression(
        NodeAst expression,
        QueryTicket ticket,
        HashSet<string> outputNames,
        bool insideAggregate)
    {
        // A compound aggregate (COALESCE(SUM(x),0), SUM(x)+1, etc.) is treated as an indivisible
        // unit: if it is not already covered by a SELECT projection it is a hidden expression that
        // the workspace needs to compute. The check must precede the switch so that arithmetic-topped
        // compounds (ExprAdd, ExprDiv, …) are not decomposed into their bare-aggregate operands.
        if (!insideAggregate && QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
        {
            if (TryFindMatchingProjection(expression, ticket.Projection, out _))
                return false;
            return true;
        }

        switch (expression.nodeType)
        {
            case NodeType.Identifier:
                if (insideAggregate)
                    return false;

                if (outputNames.Contains(expression.yytext!))
                    return false;

                return TryResolveHiddenExpression(expression, ticket, outputNames, out _);

            case NodeType.ExprAlias:
                return ContainsHiddenExpression(expression.leftAst!, ticket, outputNames, insideAggregate);

            case NodeType.ExprFuncCall:
                if (QueryExpressionClassifier.IsAggregateProjection(expression))
                {
                    if (insideAggregate)
                        return false;

                    if (TryFindMatchingProjection(expression, ticket.Projection, out _))
                        return false;

                    return true;
                }

                return expression.rightAst is not null
                    && ContainsHiddenExpression(expression.rightAst, ticket, outputNames, insideAggregate);

            case NodeType.ExprCast:
                return expression.leftAst is not null
                    && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate);

            case NodeType.ExprArgumentList:
                return (expression.leftAst is not null
                        && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate))
                    || (expression.rightAst is not null
                        && ContainsHiddenExpression(expression.rightAst, ticket, outputNames, insideAggregate));

            case NodeType.ExprEquals:
            case NodeType.ExprNotEquals:
            case NodeType.ExprLessThan:
            case NodeType.ExprGreaterThan:
            case NodeType.ExprLessEqualsThan:
            case NodeType.ExprGreaterEqualsThan:
            case NodeType.ExprIsDistinctFrom:
            case NodeType.ExprOr:
            case NodeType.ExprAnd:
            case NodeType.ExprAdd:
            case NodeType.ExprSub:
            case NodeType.ExprMult:
            case NodeType.ExprDiv:
            case NodeType.ExprConcat:
            case NodeType.ExprBitAnd:
            case NodeType.ExprBitOr:
            case NodeType.ExprBitXor:
            case NodeType.ExprShiftLeft:
            case NodeType.ExprShiftRight:
            case NodeType.ExprSubscript:
            case NodeType.ArrayLiteral:
            case NodeType.ExprValueSet:
            case NodeType.ExprList:
            case NodeType.ExprLike:
            case NodeType.ExprILike:
            case NodeType.ExprRegexMatch:
            case NodeType.ExprRegexMatchCi:
            case NodeType.ExprRegexNotMatch:
            case NodeType.ExprRegexNotMatchCi:
            case NodeType.ExprQuantifiedComparison:
            case NodeType.ExprInMembership:
            case NodeType.ExprNotInMembership:
                return (expression.leftAst is not null
                        && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate))
                    || (expression.rightAst is not null
                        && ContainsHiddenExpression(expression.rightAst, ticket, outputNames, insideAggregate));

            case NodeType.ExprBetween:
                return (expression.leftAst is not null
                        && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate))
                    || (expression.extendedOne is not null
                        && ContainsHiddenExpression(expression.extendedOne, ticket, outputNames, insideAggregate))
                    || (expression.extendedTwo is not null
                        && ContainsHiddenExpression(expression.extendedTwo, ticket, outputNames, insideAggregate));

            case NodeType.ExprCase:
                return (expression.leftAst is not null
                        && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate))
                    || (expression.rightAst is not null
                        && ContainsHiddenExpression(expression.rightAst, ticket, outputNames, insideAggregate))
                    || (expression.extendedOne is not null
                        && ContainsHiddenExpression(expression.extendedOne, ticket, outputNames, insideAggregate));

            case NodeType.ExprCaseWhen:
            case NodeType.ExprCaseWhenList:
                return (expression.leftAst is not null
                        && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate))
                    || (expression.rightAst is not null
                        && ContainsHiddenExpression(expression.rightAst, ticket, outputNames, insideAggregate));

            case NodeType.ExprNot:

            case NodeType.ExprNegate:
            case NodeType.ExprBitNot:
            case NodeType.ExprIsNull:
            case NodeType.ExprIsNotNull:
            case NodeType.ExprIsTrue:
            case NodeType.ExprIsNotTrue:
            case NodeType.ExprIsFalse:
            case NodeType.ExprIsNotFalse:
                return expression.leftAst is not null
                    && ContainsHiddenExpression(expression.leftAst, ticket, outputNames, insideAggregate);

            default:
                return false;
        }
    }

    private static void CollectHiddenExpressions(
        NodeAst expression,
        QueryTicket ticket,
        List<QueryAggregator.AnalyzedProjection> projections,
        HashSet<string> outputNames,
        bool insideAggregate)
    {
        // Compound aggregate: add it as a single compound hidden projection so the workspace
        // evaluates it as a unit (including the outer COALESCE, arithmetic op, etc.). Without
        // this guard the switch would recurse into sub-expressions and only add the inner bare
        // aggregate, leaving the outer expression unevaluated at HAVING-evaluation time.
        if (!insideAggregate && QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
        {
            if (TryFindMatchingProjection(expression, ticket.Projection, out _))
                return;

            string outputName = QueryProjectionResolver.GetOutputNameFromProjectionExpression(
                expression,
                projections.Count);

            if (outputNames.Contains(outputName))
                return;

            NodeAst inner = QueryExpressionClassifier.UnwrapAlias(expression);
            var (aggregates, rewritten) = QueryAggregateExtractor.Extract(inner);

            projections.Add(new QueryAggregator.AnalyzedProjection(
                expression,
                outputName,
                IsAggregate: false,
                FuncCall: null,
                IsCompound: true,
                CompoundAggregates: aggregates,
                RewrittenExpression: rewritten));

            outputNames.Add(outputName);
            return;
        }

        switch (expression.nodeType)
        {
            case NodeType.Identifier:
                if (insideAggregate || outputNames.Contains(expression.yytext!))
                    return;

                if (!TryResolveHiddenExpression(expression, ticket, outputNames, out QueryAggregator.AnalyzedProjection hidden))
                    return;

                projections.Add(hidden);
                outputNames.Add(hidden.OutputName);
                return;

            case NodeType.ExprAlias:
                CollectHiddenExpressions(expression.leftAst!, ticket, projections, outputNames, insideAggregate);
                return;

            case NodeType.ExprFuncCall:
                if (QueryExpressionClassifier.IsAggregateProjection(expression))
                {
                    if (insideAggregate)
                        return;

                    if (TryFindMatchingProjection(expression, ticket.Projection, out _))
                        return;

                    string outputName = QueryProjectionResolver.GetOutputNameFromProjectionExpression(
                        expression,
                        projections.Count);

                    if (outputNames.Contains(outputName))
                        return;

                    projections.Add(new QueryAggregator.AnalyzedProjection(
                        expression,
                        outputName,
                        isAggregate: true,
                        funcCall: QueryAggregator.GetAggregateFuncCall(expression)));

                    outputNames.Add(outputName);
                    return;
                }

                if (expression.rightAst is not null)
                    CollectHiddenExpressions(expression.rightAst, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprCast:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprArgumentList:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                if (expression.rightAst is not null)
                    CollectHiddenExpressions(expression.rightAst, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprEquals:
            case NodeType.ExprNotEquals:
            case NodeType.ExprLessThan:
            case NodeType.ExprGreaterThan:
            case NodeType.ExprLessEqualsThan:
            case NodeType.ExprGreaterEqualsThan:
            case NodeType.ExprIsDistinctFrom:
            case NodeType.ExprOr:
            case NodeType.ExprAnd:
            case NodeType.ExprAdd:
            case NodeType.ExprSub:
            case NodeType.ExprMult:
            case NodeType.ExprDiv:
            case NodeType.ExprConcat:
            case NodeType.ExprBitAnd:
            case NodeType.ExprBitOr:
            case NodeType.ExprBitXor:
            case NodeType.ExprShiftLeft:
            case NodeType.ExprShiftRight:
            case NodeType.ExprSubscript:
            case NodeType.ArrayLiteral:
            case NodeType.ExprValueSet:
            case NodeType.ExprList:
            case NodeType.ExprLike:
            case NodeType.ExprILike:
            case NodeType.ExprRegexMatch:
            case NodeType.ExprRegexMatchCi:
            case NodeType.ExprRegexNotMatch:
            case NodeType.ExprRegexNotMatchCi:
            case NodeType.ExprQuantifiedComparison:
            case NodeType.ExprInMembership:
            case NodeType.ExprNotInMembership:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                if (expression.rightAst is not null)
                    CollectHiddenExpressions(expression.rightAst, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprBetween:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                if (expression.extendedOne is not null)
                    CollectHiddenExpressions(expression.extendedOne, ticket, projections, outputNames, insideAggregate);

                if (expression.extendedTwo is not null)
                    CollectHiddenExpressions(expression.extendedTwo, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprCase:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                if (expression.rightAst is not null)
                    CollectHiddenExpressions(expression.rightAst, ticket, projections, outputNames, insideAggregate);

                if (expression.extendedOne is not null)
                    CollectHiddenExpressions(expression.extendedOne, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprCaseWhen:
            case NodeType.ExprCaseWhenList:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                if (expression.rightAst is not null)
                    CollectHiddenExpressions(expression.rightAst, ticket, projections, outputNames, insideAggregate);

                return;

            case NodeType.ExprNot:

            case NodeType.ExprNegate:
            case NodeType.ExprBitNot:
            case NodeType.ExprIsNull:
            case NodeType.ExprIsNotNull:
            case NodeType.ExprIsTrue:
            case NodeType.ExprIsNotTrue:
            case NodeType.ExprIsFalse:
            case NodeType.ExprIsNotFalse:
                if (expression.leftAst is not null)
                    CollectHiddenExpressions(expression.leftAst, ticket, projections, outputNames, insideAggregate);

                return;
        }
    }

    private static bool TryResolveHiddenExpression(
        NodeAst expression,
        QueryTicket ticket,
        HashSet<string> outputNames,
        out QueryAggregator.AnalyzedProjection hiddenProjection)
    {
        hiddenProjection = default;

        if (ticket.Projection is null)
            return false;

        List<ProjectionItem> projectionItems = [.. ticket.Projection.Select((nodeAst, index) => new ProjectionItem(nodeAst, TryGetOutputName(nodeAst)))];

        if (!QueryProjectionResolver.TryResolvePostAggregateOrderColumn(
            expression,
            projectionItems,
            ticket.GroupBy,
            out string columnName))
        {
            return false;
        }

        // The cell is keyed by the reference's own text, because that is the key the evaluator reads.
        // The resolved column may already have a cell under another key (the item's alias, or the bare
        // name of a qualified reference); the hidden column then repeats its value under this text.
        NodeAst resolvedExpression = ResolveHiddenExpressionAst(expression, ticket, columnName);
        hiddenProjection = AnalyzeHidden(resolvedExpression, expression.yytext!);
        return true;
    }

    /// <summary>
    /// The hidden column for a resolved expression under <paramref name="key"/>: a bare aggregate
    /// feeds its accumulator, a compound aggregate is evaluated as a unit over its finalized parts,
    /// and anything else is read from the first row of the group.
    /// </summary>
    private static QueryAggregator.AnalyzedProjection AnalyzeHidden(NodeAst expression, string key)
    {
        expression = QueryExpressionClassifier.UnwrapAlias(expression);

        if (QueryExpressionClassifier.IsAggregateProjection(expression))
            return new QueryAggregator.AnalyzedProjection(expression, key, isAggregate: true, funcCall: QueryAggregator.GetAggregateFuncCall(expression));

        if (QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
        {
            var (aggregates, rewritten) = QueryAggregateExtractor.Extract(expression);

            return new QueryAggregator.AnalyzedProjection(
                expression,
                key,
                IsAggregate: false,
                FuncCall: null,
                IsCompound: true,
                CompoundAggregates: aggregates,
                RewrittenExpression: rewritten);
        }

        return new QueryAggregator.AnalyzedProjection(expression, key, isAggregate: false, funcCall: null);
    }

    private static NodeAst ResolveHiddenExpressionAst(
        NodeAst expression,
        QueryTicket ticket,
        string columnName)
    {
        if (ticket.GroupBy is { Count: > 0 })
        {
            for (int i = 0; i < ticket.GroupBy.Count; i++)
            {
                if (string.Equals(
                    QueryProjectionResolver.GetGroupByOutputName(ticket.GroupBy[i], i),
                    columnName,
                    StringComparison.Ordinal))
                {
                    return ticket.GroupBy[i];
                }
            }
        }

        if (ticket.Projection is not null)
        {
            for (int i = 0; i < ticket.Projection.Count; i++)
            {
                if (!string.Equals(
                    QueryProjectionResolver.GetOutputNameFromProjectionExpression(ticket.Projection[i], i),
                    columnName,
                    StringComparison.Ordinal))
                {
                    continue;
                }

                return QueryExpressionClassifier.UnwrapAlias(ticket.Projection[i]);
            }
        }

        return expression;
    }

    private static bool TryFindMatchingProjection(
        NodeAst expression,
        List<NodeAst>? projections,
        out NodeAst matchedProjection)
    {
        matchedProjection = expression;

        if (projections is null)
            return false;

        NodeAst target = QueryExpressionClassifier.UnwrapAlias(expression);

        foreach (NodeAst projection in projections)
        {
            if (!QueryAstComparer.AreEquivalent(QueryExpressionClassifier.UnwrapAlias(projection), target))
                continue;

            matchedProjection = projection;
            return true;
        }

        return false;
    }

    private static string? TryGetOutputName(NodeAst ast)
    {
        return ast.nodeType switch
        {
            NodeType.ExprAlias => ast.rightAst?.yytext,
            NodeType.Identifier => ast.yytext,
            _ => null,
        };
    }
}
