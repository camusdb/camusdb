/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.Cache;

/// <summary>
/// The <c>{cache=name}</c> hint of a <c>SELECT</c>, with the facts of the statement that its cache key needs.
///
/// <para><b>One hint for the whole statement.</b> The hint can stand on any relation of the statement: in the
/// outer <c>FROM</c>, a derived table, a <c>WITH</c> query, a set operation branch or a subquery. It says that the
/// result of the whole statement can come from the cache. No part of a statement is cached alone, so a nested
/// query runs with no hint. Two different hints are refused, because one result has one name and one lifetime. The
/// same hint can be written more than once; a <c>WITH</c> query that is read two times also repeats its hint,
/// because the parser writes the query out for each reader.</para>
///
/// <para><b>Facts of the tree.</b> Everything here is a function of the statement tree alone, with its views
/// expanded. The parser cache gives the same tree for the same text, so a statement that is read again from the
/// cache is not walked again. What depends on the catalog or on the installed functions is not kept here.</para>
/// </summary>
internal sealed class HintedStatement
{
    private static readonly object NoHint = new();

    /// <summary>The <see cref="HintedStatement"/> of each tree, or <see cref="NoHint"/>. A weak table: an entry lives as long as its tree.</summary>
    private static readonly ConditionalWeakTable<NodeAst, object> statementsByTree = new();

    private readonly Lazy<UInt128> valueHash;

    private readonly Lazy<StatementRelations> relations;

    private HintedStatement(NodeAst tree, CacheHintOptions hint)
    {
        Hint = hint;
        valueHash = new Lazy<UInt128>(() => StatementValueHash.Compute(tree));
        relations = new Lazy<StatementRelations>(() => StatementRelations.Of(tree));
    }

    /// <summary>The hint of the statement.</summary>
    internal CacheHintOptions Hint { get; }

    /// <summary>The <see cref="StatementValueHash"/> of the whole tree.</summary>
    internal UInt128 ValueHash => valueHash.Value;

    /// <summary>The relations and the views that the statement names.</summary>
    internal StatementRelations Relations => relations.Value;

    /// <summary>
    /// Returns the hint and the facts of <paramref name="tree"/>, or null when it has no cache hint. Call it with the
    /// views expanded and before any stage changes the tree.
    /// </summary>
    /// <exception cref="CamusDBException">The statement has two different cache hints.</exception>
    internal static HintedStatement? Of(NodeAst tree) =>
        statementsByTree.GetValue(tree, static t => HintOf(t) is { } hint ? new HintedStatement(t, hint) : NoHint) as HintedStatement;

    /// <summary>The one cache hint under <paramref name="tree"/>, or null. The walk is iterative: a list is as deep as it is long.</summary>
    private static CacheHintOptions? HintOf(NodeAst tree)
    {
        CacheHintOptions? found = null;
        Stack<NodeAst> pending = new();
        pending.Push(tree);

        while (pending.TryPop(out NodeAst? node))
        {
            if (node.nodeType == NodeType.CacheHint)
            {
                CacheHintOptions hint = Read(node);

                if (found is not null && found != hint)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        "A SELECT may carry at most one {cache=...} hint. The hint applies to the whole statement, " +
                        $"and this one names '{found.CacheName}' and '{hint.CacheName}', or gives one name two sets of options");

                found = hint;
                continue;
            }

            foreach (NodeAst? child in (ReadOnlySpan<NodeAst?>)[
                node.leftAst, node.rightAst,
                node.extendedOne, node.extendedTwo, node.extendedThree, node.extendedFour,
                node.extendedFive, node.extendedSix, node.extendedSeven])
            {
                if (child is not null)
                    pending.Push(child);
            }
        }

        return found;
    }

    /// <summary>
    /// The options of one <see cref="NodeType.CacheHint"/> node. The name is folded to lower case, because
    /// <c>EVICT CACHE</c> finds a name in any case.
    /// </summary>
    private static CacheHintOptions Read(NodeAst hint)
    {
        int? ttlMs = null;
        bool strict = false;

        // The option list is left-deep, so the loop follows the left spine. It meets the last option first, and a
        // repeated ttl keeps the last one that was written.
        for (NodeAst? options = hint.leftAst; options is not null; options = options.nodeType == NodeType.ExprList ? options.leftAst : null)
        {
            NodeAst option = options.nodeType == NodeType.ExprList ? options.rightAst! : options;

            if (option.nodeType == NodeType.String)
                strict = true;
            else if (option.nodeType == NodeType.Integer)
                ttlMs ??= TimeToLive(option);
        }

        return new CacheHintOptions(hint.yytext!.ToLowerInvariant(), ttlMs, strict);
    }

    // The grammar gives milliseconds between 1 and int.MaxValue. The check covers a tree that was not parsed.
    private static int TimeToLive(NodeAst option) =>
        int.TryParse(option.yytext, out int milliseconds) && milliseconds > 0
            ? milliseconds
            : throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"ttl value must be between 1 and {int.MaxValue} (ms); got: {option.yytext}");
}
