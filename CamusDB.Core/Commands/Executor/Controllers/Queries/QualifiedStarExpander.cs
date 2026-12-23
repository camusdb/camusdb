/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;

using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Writes each <c>t.*</c> of a select list out as the columns of the source <c>t</c>, as qualified
/// references (<c>t.a, t.b</c>), in the order that <c>t</c> declares them. A <c>*</c> over the same source
/// would show the same columns (<see cref="DerivedTableSchemaBuilder.ShowsInStar(Catalogs.Models.TableColumnSchema)"/>).
/// A qualified reference gives the bare column name as the output name, so the result has the names that
/// PostgreSQL gives.
///
/// <para><b>Before everything else.</b> The statement entry points run this on the tree after the views
/// are expanded and before any stage builds a <see cref="SelectQuery"/>. Every later stage then reads
/// ordinary column references and no stage knows the node. <see cref="SelectQueryCreator"/> refuses a
/// <c>t.*</c> that is left, so a path that skips this step fails with an error and never gives a wrong
/// answer.</para>
///
/// <para><b>Columns from a bind.</b> For each SELECT that holds a <c>t.*</c>, the FROM of that SELECT
/// binds alone for its schema, with its views expanded, under the SELECT privilege: a <c>t.*</c> reads
/// <c>t</c>. A SELECT inside the FROM is written out first, so a derived table that holds a <c>t.*</c>
/// has its columns when the SELECT around it binds. A view inside a <c>CREATE VIEW</c> body stays a
/// name in the tree that is written out; only the bind expands it.</para>
///
/// <para><b>Shared trees.</b> The parser cache gives one tree to every execution of the same text, so
/// the tree is never changed: the result is a copy of the path to each SELECT that changes, made by
/// <see cref="NodeAstWalk.Replace"/>. The check for a <c>t.*</c> is kept for each tree, so a repeated
/// statement without one is walked once.</para>
///
/// <para><b>Refused forms.</b> A <c>t.*</c> outside a select list (a <c>RETURNING</c> list) and a
/// <c>t.*</c> over a derived table with two columns of one name are refused with
/// <see cref="CamusDBErrorCodes.FeatureNotSupported"/>. A qualifier that names no source of the FROM
/// is refused as an unknown alias, as the same qualifier on a column is.</para>
/// </summary>
internal sealed class QualifiedStarExpander
{
    private static readonly object HoldsQualifiedStarMark = new();

    private static readonly object HoldsNoQualifiedStarMark = new();

    /// <summary>Whether each tree holds a <c>t.*</c>, by tree. A weak table: an entry lives as long as its tree.</summary>
    private static readonly ConditionalWeakTable<NodeAst, object> scannedTrees = new();

    private readonly QueryBinder binder;

    /// <summary>Replaces each view of a tree with a derived table over its body; see <c>SelectStatementExecutor.ExpandViews</c>.</summary>
    private readonly Func<DatabaseDescriptor, NodeAst, NodeAst> expandViews;

    private readonly SelectQueryCreator selectQueryCreator = new();

    public QualifiedStarExpander(QueryBinder binder, Func<DatabaseDescriptor, NodeAst, NodeAst> expandViews)
    {
        this.binder = binder;
        this.expandViews = expandViews;
    }

    /// <summary>
    /// Returns <paramref name="tree"/> with every <c>t.*</c> written out, or <paramref name="tree"/> itself
    /// when it holds none.
    /// </summary>
    public ValueTask<NodeAst> ExpandAsync(DatabaseDescriptor database, NodeAst tree)
    {
        if (!HoldsQualifiedStar(tree))
            return ValueTask.FromResult(tree);

        return new ValueTask<NodeAst>(RewriteAsync(database, tree));
    }

    /// <summary>Whether <paramref name="tree"/> holds a <c>t.*</c> anywhere. Walks each tree once.</summary>
    internal static bool HoldsQualifiedStar(NodeAst tree) =>
        ReferenceEquals(
            scannedTrees.GetValue(tree, static t => NodeAstWalk.Any(t, static node => node.nodeType == NodeType.ExprQualifiedAllFields)
                ? HoldsQualifiedStarMark
                : HoldsNoQualifiedStarMark),
            HoldsQualifiedStarMark);

    private async Task<NodeAst> RewriteAsync(DatabaseDescriptor database, NodeAst tree)
    {
        List<NodeAst> selects = SelectsWithQualifiedStars(tree);
        Dictionary<NodeAst, NodeAst> replacements = new(selects.Count, ReferenceEqualityComparer.Instance);

        // Inner SELECTs come first, so the FROM of each SELECT already holds the written-out inner ones.
        foreach (NodeAst select in selects)
        {
            NodeAst? from = select.rightAst is null ? null : NodeAstWalk.Replace(select.rightAst, replacements);
            SourceColumns columns = await BindSourceColumnsAsync(database, from).ConfigureAwait(false);

            NodeAst written = new(
                NodeType.Select,
                WriteOut(select.leftAst!, columns),
                select.rightAst,
                select.extendedOne,
                select.extendedTwo,
                select.extendedThree,
                select.extendedFour,
                select.extendedFive,
                select.yytext,
                select.extendedSix,
                select.extendedSeven);

            replacements[select] = NodeAstWalk.Replace(written, replacements);
        }

        return NodeAstWalk.Replace(tree, replacements);
    }

    /// <summary>
    /// The SELECT nodes whose select list holds a <c>t.*</c>, each inner one before the SELECT around it.
    /// Refuses a <c>t.*</c> that is not an item of a select list.
    /// </summary>
    private static List<NodeAst> SelectsWithQualifiedStars(NodeAst tree)
    {
        List<NodeAst> selects = [];
        HashSet<NodeAst> visited = new(ReferenceEqualityComparer.Instance);
        HashSet<NodeAst> listItems = new(ReferenceEqualityComparer.Instance);
        Stack<NodeAst> pending = new();
        pending.Push(tree);

        // A pre-order walk sees a SELECT before the items of its list, and every SELECT before the
        // SELECTs inside it. The list is reversed at the end, so each inner SELECT comes first.
        while (pending.TryPop(out NodeAst? node))
        {
            if (!visited.Add(node))
                continue;

            if (node.nodeType == NodeType.Select && node.leftAst is { } list)
            {
                bool holds = false;

                foreach (NodeAst item in Items(list))
                {
                    if (item.nodeType != NodeType.ExprQualifiedAllFields)
                        continue;

                    listItems.Add(item);
                    holds = true;
                }

                if (holds)
                    selects.Add(node);
            }
            else if (node.nodeType == NodeType.ExprQualifiedAllFields && !listItems.Contains(node))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.FeatureNotSupported,
                    $"'{node.yytext}.*' is supported only in the select list of a SELECT; list the columns of '{node.yytext}'");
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

        selects.Reverse();
        return selects;
    }

    /// <summary>
    /// The items of a select list in written order. The grammar nests the list to the left
    /// (<see cref="NodeType.IdentifierList"/>), so the walk uses a stack: a long list is a deep tree.
    /// </summary>
    private static List<NodeAst> Items(NodeAst list)
    {
        List<NodeAst> items = [];
        Stack<NodeAst> pending = new();
        pending.Push(list);

        while (pending.TryPop(out NodeAst? node))
        {
            if (node.nodeType != NodeType.IdentifierList)
            {
                items.Add(node);
                continue;
            }

            if (node.rightAst is not null)
                pending.Push(node.rightAst);

            if (node.leftAst is not null)
                pending.Push(node.leftAst);
        }

        return items;
    }

    /// <summary>
    /// A new select list where each <c>t.*</c> is the column references of <c>t</c>. Every other item is
    /// kept as the same node, because later stages key state by node. The list nests to the left, as the
    /// grammar builds it.
    /// </summary>
    private static NodeAst WriteOut(NodeAst list, SourceColumns columns)
    {
        NodeAst? written = null;

        foreach (NodeAst item in Items(list))
        {
            if (item.nodeType != NodeType.ExprQualifiedAllFields)
            {
                written = Append(written, item);
                continue;
            }

            (string alias, List<string> names) = columns.Of(item.yytext!);

            foreach (string name in names)
                written = Append(written, new NodeAst(
                    NodeType.Identifier, null, null, null, null, null, null, null,
                    QueryRowNameResolver.FormatQualifiedKey(alias, name)));
        }

        return written ?? throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            "The select list has no column: each source that a qualified * names shows no column");

        static NodeAst Append(NodeAst? list, NodeAst item) =>
            list is null ? item : new NodeAst(NodeType.IdentifierList, list, item, null, null, null, null, null, null);
    }

    /// <summary>
    /// Binds <paramref name="from"/> alone for its schema and returns the columns of each of its sources.
    /// A FROM-less SELECT has no source, so every qualifier in its list is unknown.
    /// </summary>
    private async Task<SourceColumns> BindSourceColumnsAsync(DatabaseDescriptor database, NodeAst? from)
    {
        if (from is null)
            return new SourceColumns([], []);

        NodeAst shell = new(NodeType.Select, NodeAst.ExprAllFields, from, null, null, null, null, null, null);
        shell = expandViews(database, shell);

        SelectQuery query = selectQueryCreator.CreateSelectQuery(shell);

        // A t.* reads t, whatever the statement around it writes.
        using (AuthorizationContext.WithRequiredPrivilege(Privilege.Select))
        {
            (IReadOnlyList<BoundTableSource> sources, IReadOnlyList<BoundDerivedTableSource> derivedSources) =
                await binder.BindSourcesAsync(database, query.Source).ConfigureAwait(false);

            return new SourceColumns(sources, derivedSources);
        }
    }

    /// <summary>The bound sources of one FROM, looked up by the qualifier of a <c>t.*</c>.</summary>
    private readonly record struct SourceColumns(
        IReadOnlyList<BoundTableSource> Sources,
        IReadOnlyList<BoundDerivedTableSource> DerivedSources)
    {
        /// <summary>
        /// The alias of the source that <paramref name="qualifier"/> names, as the FROM writes it, and
        /// the names of the columns that a <c>*</c> over that source shows.
        /// </summary>
        public (string Alias, List<string> Names) Of(string qualifier)
        {
            // Aliases resolve without regard to case everywhere else, so they do here too.
            foreach (BoundTableSource table in Sources)
            {
                if (!string.Equals(table.Alias, qualifier, StringComparison.OrdinalIgnoreCase))
                    continue;

                List<string> names = [];

                foreach (Catalogs.Models.TableColumnSchema column in table.Layout.Columns ?? [])
                {
                    if (DerivedTableSchemaBuilder.ShowsInStar(column))
                        names.Add(column.Name);
                }

                return (table.Alias, names);
            }

            foreach (BoundDerivedTableSource derived in DerivedSources)
            {
                if (!string.Equals(derived.Alias, qualifier, StringComparison.OrdinalIgnoreCase))
                    continue;

                List<string> names = new(derived.Columns.Count);
                HashSet<string> seen = new(derived.Columns.Count, StringComparer.OrdinalIgnoreCase);

                foreach (DerivedColumnSchema column in derived.Columns)
                {
                    if (!DerivedTableSchemaBuilder.ShowsInStar(column))
                        continue;

                    // A reference that two columns answer is ambiguous, so t.a cannot name either one.
                    if (!seen.Add(column.Name))
                        throw new CamusDBException(
                            CamusDBErrorCodes.FeatureNotSupported,
                            $"'{qualifier}.*' cannot list the columns of '{derived.Alias}': two of its columns have the name " +
                            $"'{column.Name}'. Give them different names with AS, or use *");

                    names.Add(column.Name);
                }

                return (derived.Alias, names);
            }

            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"Unknown alias '{qualifier}'");
        }
    }
}
