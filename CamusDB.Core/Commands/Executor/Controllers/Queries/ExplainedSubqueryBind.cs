/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Marks the asynchronous flow in which EXPLAIN binds a SELECT, and says what <see cref="SubqueryRewriter"/>
/// does there with an uncorrelated <c>IN</c> or <c>NOT IN</c> subquery that no semi join takes. A statement
/// runs that subquery at bind time and plans with its values, so an EXPLAIN that did the same would read
/// the whole inner table to show a plan.
///
/// <list type="bullet">
/// <item><b>Plain EXPLAIN</b> (<see cref="EstimateRows"/> set) binds the subquery, so its tables are
/// authorized and its names and types are checked, plans it for its row estimate, and does not run it. The
/// outer plan gets an <see cref="Models.Predicates.UnknownValueList"/>.</item>
/// <item><b>EXPLAIN (ANALYZE)</b> (<see cref="EstimateRows"/> null) runs it as the statement does, and
/// keeps its rows and its time.</item>
/// </list>
///
/// <para>Both write a <see cref="SubqueryListFacts"/> on the membership node. Outside this flow the node is
/// unchanged, so a statement pays one read of an empty async-local value for each such subquery. The flow
/// covers every SELECT the statement binds: a derived table, a view body, and a subquery of a subquery.</para>
/// </summary>
internal sealed class ExplainedSubqueryBind
{
    private static readonly AsyncLocal<ExplainedSubqueryBind?> Active = new();

    /// <summary>The bind of this asynchronous flow, or null when the statement is not an EXPLAIN.</summary>
    internal static ExplainedSubqueryBind? Current => Active.Value;

    /// <summary>
    /// The planner's estimate of the rows of a bound subquery, or null to run the subquery. It comes from
    /// <see cref="ExplainExecutor"/>, because the bind stages hold no planner.
    /// </summary>
    internal Func<DatabaseDescriptor, SelectBindResult, QueryTicket, long?>? EstimateRows { get; }

    private ExplainedSubqueryBind(Func<DatabaseDescriptor, SelectBindResult, QueryTicket, long?>? estimateRows)
    {
        EstimateRows = estimateRows;
    }

    /// <summary>Starts the flow until the scope ends.</summary>
    internal static Scope Enter(Func<DatabaseDescriptor, SelectBindResult, QueryTicket, long?>? estimateRows)
    {
        Scope scope = new(Active.Value);
        Active.Value = new ExplainedSubqueryBind(estimateRows);
        return scope;
    }

    /// <summary>Restores the earlier state of <see cref="Enter"/>.</summary>
    internal readonly struct Scope(ExplainedSubqueryBind? previous) : IDisposable
    {
        public void Dispose() => Active.Value = previous;
    }
}

/// <summary>
/// What EXPLAIN knows about the subquery that a membership node replaced (see <see cref="ExplainedSubqueryBind"/>).
///
/// <para>The key is a marker node in the <c>extendedThree</c> slot of the membership node, which no other code
/// uses. The binder rebuilds a membership node when it qualifies the names of a join, and it keeps that slot,
/// so the facts survive where a record on the node itself is lost. The table holds the marker weakly, so the
/// facts go away with the statement's tree.</para>
/// </summary>
/// <param name="Rows">The rows the subquery returned, NULL values included, or the estimate when it did not run.</param>
/// <param name="ElapsedMs">The time to bind, plan and run the subquery, or null when it did not run.</param>
/// <param name="Type">The static type of the subquery's column, or null when the statement does not show it.</param>
internal sealed record SubqueryListFacts(long Rows, double? ElapsedMs, ExpressionType? Type)
{
    private static readonly ConditionalWeakTable<NodeAst, SubqueryListFacts> Facts = new();

    /// <summary>True when the subquery ran and the membership node holds its values.</summary>
    public bool Ran => ElapsedMs is not null;

    /// <summary>A copy of <paramref name="membership"/> that carries <paramref name="facts"/>.</summary>
    internal static NodeAst Attach(NodeAst membership, SubqueryListFacts facts)
    {
        NodeAst marker = new(NodeType.Null, null, null, null, null, null, null, null, null);
        Facts.Add(marker, facts);

        return new NodeAst(
            membership.nodeType, membership.leftAst, membership.rightAst, membership.extendedOne, membership.extendedTwo,
            marker, membership.extendedFour, membership.extendedFive, membership.yytext);
    }

    /// <summary>The facts of <paramref name="membership"/>, or null when it has none.</summary>
    internal static SubqueryListFacts? Of(NodeAst membership) =>
        membership.extendedThree is { nodeType: NodeType.Null } marker && Facts.TryGetValue(marker, out SubqueryListFacts? facts)
            ? facts
            : null;
}
