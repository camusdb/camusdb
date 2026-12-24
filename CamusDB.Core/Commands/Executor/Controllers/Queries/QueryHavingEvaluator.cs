
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Evaluates <c>HAVING</c> predicates against post-aggregation workspace rows. A bare aggregate and a
/// compound aggregate are read from the cell the workspace computed for them; every other name is
/// read by its own text, which <see cref="QueryHavingWorkspace"/> guarantees is a key of the row (a
/// hidden column repeats a group key under the qualified text the predicate uses). An IN list
/// evaluates its tested value here, so an aggregate on that side reads its cell, and its items
/// against the same row.
/// </summary>
internal static class QueryHavingEvaluator
{
    public static ColumnValue Evaluate(
        NodeAst expression,
        IReadOnlyDictionary<string, ColumnValue> row,
        QueryTicket ticket,
        Dictionary<string, ColumnValue>? parameters)
    {
        // Compound aggregate (e.g. COALESCE(SUM(x),0), SUM(x)+1): the workspace pre-computed its
        // value and stored it under the same output name that CollectHiddenExpressions used when
        // adding the hidden projection. Look it up directly rather than re-evaluating the
        // expression (whose aggregate sub-calls have no values available at evaluation time).
        if (QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
            return LookupRowValue(row, ResolveAggregateOutputName(expression, ticket));

        switch (expression.nodeType)
        {
            case NodeType.Identifier:
                return LookupRowValue(row, expression.yytext!);

            case NodeType.ExprAlias:
                return Evaluate(expression.leftAst!, row, ticket, parameters);

            case NodeType.ExprFuncCall:
                if (QueryExpressionClassifier.IsAggregateProjection(expression))
                    return LookupRowValue(row, ResolveAggregateOutputName(expression, ticket));

                return SqlExecutor.EvalExpr(expression, row, parameters, rowNameResolver: null);

            case NodeType.ExprCast:
                return SqlExecutor.EvalExpr(expression, row, parameters, rowNameResolver: null);

            case NodeType.ExprEquals:
            case NodeType.ExprNotEquals:
            case NodeType.ExprLessThan:
            case NodeType.ExprGreaterThan:
            case NodeType.ExprLessEqualsThan:
            case NodeType.ExprGreaterEqualsThan:
            {
                // Same comparison rule as WHERE: a NULL aggregate (MAX over an empty or all-NULL
                // group) makes the result UNKNOWN, and a mixed Integer64/Float64 pair (AVG against an
                // integer literal) widens instead of throwing on the cross-type compare.
                ColumnValue leftValue = Evaluate(expression.leftAst!, row, ticket, parameters);
                ColumnValue rightValue = Evaluate(expression.rightAst!, row, ticket, parameters);
                return SQLExecutorBaseCreator.EvalComparison(expression.nodeType, leftValue, rightValue);
            }

            // Each operand goes through this evaluator, so an aggregate on either side reads its cell.
            case NodeType.ExprIsDistinctFrom:
                return SQLExecutorBaseCreator.EvalIsDistinctFrom(
                    Evaluate(expression.leftAst!, row, ticket, parameters),
                    Evaluate(expression.rightAst!, row, ticket, parameters));

            case NodeType.ExprBetween:
                return SqlExecutor.EvalExpr(expression, row, parameters, rowNameResolver: null);

            case NodeType.ExprQuantifiedComparison:
            {
                // Each operand is evaluated here rather than inside EvalExpr, so an aggregate on
                // either side reads its value from the workspace row. EvalExpr has no workspace and
                // would treat count(*) as an unknown scalar function.
                ColumnValue leftValue = Evaluate(expression.leftAst!, row, ticket, parameters);

                if (QuantifiedComparisonEvaluator.HasValueSet(expression))
                    return QuantifiedComparisonEvaluator.EvaluateOverValueSet(expression, leftValue);

                ColumnValue rightValue = Evaluate(expression.rightAst!, row, ticket, parameters);
                return QuantifiedComparisonEvaluator.Evaluate(expression, leftValue, rightValue);
            }

            case NodeType.ExprOr:
            {
                ColumnValue leftValue = Evaluate(expression.leftAst!, row, ticket, parameters);
                ColumnValue rightValue = Evaluate(expression.rightAst!, row, ticket, parameters);
                return SQLExecutorBaseCreator.EvalOr(leftValue, rightValue);
            }

            case NodeType.ExprAnd:
            {
                ColumnValue leftValue = Evaluate(expression.leftAst!, row, ticket, parameters);
                ColumnValue rightValue = Evaluate(expression.rightAst!, row, ticket, parameters);
                return SQLExecutorBaseCreator.EvalAnd(leftValue, rightValue);
            }

            case NodeType.ExprNot:
                {
                    ColumnValue value = Evaluate(expression.leftAst!, row, ticket, parameters);
                    if (value.Type == ColumnType.Null)
                        return ColumnValue.Null;
                    if (value.Type != ColumnType.Bool)
                        throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"No matching signature for operator NOT for argument type: {value.Type}");
                    return ColumnValue.FromBool(!value.BoolValue);
                }

            case NodeType.ExprIsNull:
                return ColumnValue.FromBool(
                    Evaluate(expression.leftAst!, row, ticket, parameters).Type == ColumnType.Null);

            case NodeType.ExprIsNotNull:
                return ColumnValue.FromBool(
                    Evaluate(expression.leftAst!, row, ticket, parameters).Type != ColumnType.Null);

            case NodeType.ExprIsTrue:
            case NodeType.ExprIsNotTrue:
            case NodeType.ExprIsFalse:
            case NodeType.ExprIsNotFalse:
                return ColumnValue.FromBool(BooleanTruthTest.Evaluate(
                    expression.nodeType,
                    Evaluate(expression.leftAst!, row, ticket, parameters)));

            case NodeType.ExprInMembership:
            case NodeType.ExprNotInMembership:
            {
                // The tested value goes through this evaluator, so COUNT(*) IN (…) reads the aggregate's
                // cell; the items read the workspace row, where a group key sits under its own text.
                ColumnValue tested = Evaluate(expression.leftAst!, row, ticket, parameters);
                return SubqueryValueListAst.EvaluateMembership(tested, expression, row, parameters, rowNameResolver: null, queryRow: null);
            }

            default:
                return SqlExecutor.EvalExpr(expression, row, parameters, rowNameResolver: null);
        }
    }

    private static ColumnValue LookupRowValue(IReadOnlyDictionary<string, ColumnValue> row, string key)
    {
        if (row.TryGetValue(key, out ColumnValue? value))
            return value;

        throw new CamusDBException(CamusDBErrorCodes.UnknownColumn, "Unknown column: " + key);
    }

    private static string ResolveAggregateOutputName(NodeAst aggregateExpression, QueryTicket ticket)
    {
        NodeAst target = QueryExpressionClassifier.UnwrapAlias(aggregateExpression);

        if (ticket.Projection is not null)
        {
            for (int i = 0; i < ticket.Projection.Count; i++)
            {
                if (!QueryAstComparer.AreEquivalent(
                    QueryExpressionClassifier.UnwrapAlias(ticket.Projection[i]),
                    target))
                {
                    continue;
                }

                // The workspace row holds this item's cell under its row key, which differs from the
                // display name when an earlier item already took that name.
                return ticket.ProjectionRowKeys[i];
            }
        }

        int syntheticIndex = ticket.Projection?.Count ?? 0;

        if (ticket.OrderBy is not null && ticket.GroupBy is { Count: > 0 })
        {
            HashSet<string> outputNames = new(StringComparer.Ordinal);

            if (ticket.Projection is not null)
            {
                for (int i = 0; i < ticket.Projection.Count; i++)
                    outputNames.Add(QueryProjectionResolver.GetOutputNameFromProjectionExpression(ticket.Projection[i], i));
            }

            foreach (QueryOrderBy orderClause in ticket.OrderBy)
            {
                if (outputNames.Contains(orderClause.ColumnName))
                    continue;

                syntheticIndex++;
                outputNames.Add(orderClause.ColumnName);
            }
        }

        return QueryProjectionResolver.GetOutputNameFromProjectionExpression(target, syntheticIndex);
    }
}
