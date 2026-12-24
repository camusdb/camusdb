
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Walks parsed expression trees to collect column references for binding.
/// </summary>
internal static class QueryExpressionWalker
{
    public static void CollectColumnReferences(NodeAst expr, ICollection<string> identifiers) =>
        Collect(expr, identifiers, nodes: null);

    /// <summary>
    /// Collects the column-reference nodes of <paramref name="expr"/>, the same references
    /// <see cref="CollectColumnReferences"/> names, so a caller can replace them by identity
    /// (<see cref="NodeAstWalk.Replace"/>). A node inside a nested SELECT is not collected.
    /// </summary>
    public static void CollectColumnReferenceNodes(NodeAst expr, ICollection<NodeAst> nodes) =>
        Collect(expr, identifiers: null, nodes);

    private static void Collect(NodeAst expr, ICollection<string>? identifiers, ICollection<NodeAst>? nodes)
    {
        switch (expr.nodeType)
        {
            case NodeType.Identifier:
                identifiers?.Add(expr.yytext!);
                nodes?.Add(expr);
                return;

            case NodeType.ExprAlias:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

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
            case NodeType.ExprLike:
            case NodeType.ExprILike:
            case NodeType.ExprRegexMatch:
            case NodeType.ExprRegexMatchCi:
            case NodeType.ExprRegexNotMatch:
            case NodeType.ExprRegexNotMatchCi:
            // Both operands of an ordered quantified comparison can reference columns: the tested
            // value and the array. Its operator marker holds no identifier, so it is not walked.
            case NodeType.ExprQuantifiedComparison:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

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
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                return;

            // An IN-list item may name a column (`a.x IN (a.y, 5)`), so the list is walked as well as
            // the tested value: the column must be decoded, and a join must count it when it decides
            // which side a conjunct belongs to.
            case NodeType.ExprInMembership:
            case NodeType.ExprNotInMembership:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                return;

            case NodeType.ExprInSubquery:
            case NodeType.ExprNotInSubquery:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                return;

            case NodeType.ExprBetween:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.extendedOne is not null)
                    Collect(expr.extendedOne, identifiers, nodes);

                if (expr.extendedTwo is not null)
                    Collect(expr.extendedTwo, identifiers, nodes);

                return;

            // A nested SELECT is its own scope: the identifiers inside it bind against its own
            // sources, so none of them is a column reference of the query being walked. The
            // subquery is resolved (rewritten, prepared, or lifted) by its own stage before this
            // query's names are bound, exactly as an IN subquery's right-hand SELECT is above.
            case NodeType.ExprScalarSubquery:
            case NodeType.ExprExistsSubquery:
            case NodeType.ExprExistsCorrelated:
                return;

            case NodeType.ExprList:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                return;

            case NodeType.ExprFuncCall:
                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                return;

            case NodeType.ExprCast:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                return;

            case NodeType.ExprCase:
                // Operand (simple CASE), the WHEN/THEN chain, and the ELSE result.
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                if (expr.extendedOne is not null)
                    Collect(expr.extendedOne, identifiers, nodes);

                return;

            case NodeType.ExprCaseWhen:
            case NodeType.ExprCaseWhenList:
                // Chain/clause nodes: leftAst and rightAst together cover every condition and result.
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                return;

            case NodeType.ExprArgumentList:
                if (expr.leftAst is not null)
                    Collect(expr.leftAst, identifiers, nodes);

                if (expr.rightAst is not null)
                    Collect(expr.rightAst, identifiers, nodes);

                return;

            case NodeType.ExprAllFields:
            case NodeType.Integer:
            case NodeType.Float:
            case NodeType.String:
            case NodeType.Bool:
            case NodeType.Null:
            case NodeType.ObjectIdLiteral:
            case NodeType.BytesLiteral:
            case NodeType.Placeholder:
                return;

            // A SELECT replaces every window call before binding, so one met here sits where SQL
            // allows none (UPDATE SET, a DML WHERE). That is the caller's error, named as such.
            case NodeType.ExprWindowCall:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "Window functions are only allowed in the select list and ORDER BY of a query");

            // VALUES and SET replace a whole-value DEFAULT before binding (InsertRowShaper,
            // UpdateDefaults), so one met here is inside an expression or in a clause that has no
            // column to take a default from.
            case NodeType.ExprDefault:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "DEFAULT is allowed only as a whole value in INSERT ... VALUES, UPDATE ... SET or ON CONFLICT DO UPDATE SET");

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidAstStmt,
                    $"Unsupported expression node during binding: {expr.nodeType}");
        }
    }
}
