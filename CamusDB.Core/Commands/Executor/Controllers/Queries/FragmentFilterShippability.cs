
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.SQLParser;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Decides whether a residual filter can be evaluated on a peer node executing a query
/// fragment. The remote evaluator has the row, the table's schema, and nothing else — so a
/// shippable filter must be a pure function of the row:
///
/// <list type="bullet">
///   <item>No subqueries or EXISTS (evaluation would re-enter the coordinator's executor).</item>
///   <item>No parameter placeholders (bound values live in the coordinator's ticket; shipping
///   them needs a value wire-codec that partial aggregation will introduce later).</item>
///   <item>No volatile functions (NOW() etc. must be evaluated exactly once, in one place —
///   two nodes evaluating it would disagree).</item>
///   <item>No function that is not a built-in. A C# extension function is deployed per node: a peer
///   may not load the assembly at all (the call would fail there) or may load a different build
///   (the peer would return rows the coordinator's version would not). Nothing on the fragment wire
///   names the assembly, so the only safe rule is to evaluate such a call on the coordinator. The
///   check reads the built-in table directly, not the flow's extension scope, so the answer does not
///   depend on which engine's flow asks.</item>
/// </list>
///
/// A non-shippable filter is not an error: the coordinator simply scans that span locally,
/// exactly as it would without a fragment transport.
/// </summary>
internal static class FragmentFilterShippability
{
    public static bool IsShippable(NodeAst filter) => IsPure(filter, allowsPlaceholders: false);

    /// <summary>
    /// True when several threads of this node can evaluate <paramref name="filter"/> at the same time, each
    /// for its own row: the result depends on the row and on the bound parameters only. It accepts what
    /// <see cref="IsShippable"/> accepts, and placeholders too, because every thread reads the parameters of
    /// the same ticket. An extension function stays refused: nothing requires its author to make it
    /// thread-safe.
    /// </summary>
    internal static bool IsFunctionOfRow(NodeAst filter) => IsPure(filter, allowsPlaceholders: true);

    private static bool IsPure(NodeAst filter, bool allowsPlaceholders) =>
        !ScalarFunctionEvaluator.ContainsVolatileFunction(filter) && WalkIsPure(filter, allowsPlaceholders);

    private static bool WalkIsPure(NodeAst? node, bool allowsPlaceholders)
    {
        if (node is null)
            return true;

        switch (node.nodeType)
        {
            case NodeType.ExprFuncCall
                when node.leftAst?.yytext is not { } name || !ScalarFunctionEvaluator.IsBuiltInScalarFunction(name):
                return false;

            case NodeType.Placeholder:
                return allowsPlaceholders;

            case NodeType.ExprScalarSubquery:
            case NodeType.ExprInSubquery:
            case NodeType.ExprNotInSubquery:
            case NodeType.ExprExistsCorrelated:
            case NodeType.ExprExistsSubquery:
            case NodeType.Select:
                return false;
        }

        return WalkIsPure(node.leftAst, allowsPlaceholders)
            && WalkIsPure(node.rightAst, allowsPlaceholders)
            && WalkIsPure(node.extendedOne, allowsPlaceholders)
            && WalkIsPure(node.extendedTwo, allowsPlaceholders)
            && WalkIsPure(node.extendedThree, allowsPlaceholders)
            && WalkIsPure(node.extendedFour, allowsPlaceholders)
            && WalkIsPure(node.extendedFive, allowsPlaceholders)
            && WalkIsPure(node.extendedSix, allowsPlaceholders)
            && WalkIsPure(node.extendedSeven, allowsPlaceholders);
    }
}
