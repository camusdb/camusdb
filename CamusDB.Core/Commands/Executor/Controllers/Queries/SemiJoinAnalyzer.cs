
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Semi/anti-join rewrite: detects eligible IN / NOT IN subquery predicates in the WHERE of a SELECT and
/// converts them to <see cref="SemiJoinSpec"/> descriptors before <see cref="SubqueryRewriter"/>
/// materialises them. The planner runs each spec as a <see cref="CamusDB.Core.CommandsExecutor.Models.Plans.SemiJoinNode"/>
/// and chooses by cost between a hash join and an index lookup. The lookup needs an index whose first
/// key column is the inner column (<see cref="CanProbe"/>); without one the node is a hash join.
///
/// Eligibility:
/// <list type="bullet">
///   <item>The predicate is a conjunct of the top-level AND-chain of the WHERE. One under OR or NOT keeps
///     the materialized path.</item>
///   <item>Outer query: one base table, or a join tree. In a join tree the outer column resolves to one
///     table leaf: a qualified name by its alias, a bare name by the one leaf whose table has the column.
///     A bare name that a derived-table leaf may also have is declined (see
///     <see cref="MayNameColumnAsync"/>), because the conjunct leaves the WHERE and the bind would
///     never see the name to report it as ambiguous.</item>
///   <item>LHS of IN / NOT IN is a bare <see cref="NodeType.Identifier"/>.</item>
///   <item>RHS subquery has exactly one non-star <see cref="NodeType.Identifier"/> projection.</item>
///   <item>RHS subquery has a single <see cref="TableSource"/> FROM clause.</item>
///   <item>RHS subquery has no GROUP BY, HAVING, LIMIT or OFFSET. Inner <c>DISTINCT</c> is allowed: a
///     semi/anti join is an existence test, so deduplicating the inner values cannot change membership
///     (<c>x IN (SELECT DISTINCT c)</c> ≡ <c>x IN (SELECT c)</c>).</item>
///   <item>RHS subquery is uncorrelated: each name of its output and its WHERE is a column of its one table.</item>
///   <item>RHS subquery WHERE (if any) contains no nested subqueries.</item>
///   <item>The outer and inner columns have the same declared type: the join compares keys by the rule
///     of a hash key, and IN compares an INT64 with a NUMERIC or a FLOAT64 by value, which only the
///     materialized list does.</item>
///   <item>RHS subquery WHERE (if any) reads only names its own scope resolves: a bare column, or
///     one qualified with the inner alias (the table name when there is no alias). The spec carries
///     that scope as a <see cref="QueryRowNameResolver"/>, because the executor evaluates the filter
///     against the decoded inner row, which is keyed by bare names. A name the scope cannot resolve
///     leaves the predicate to the general path, which binds the subquery and reports the error with
///     its own message, so both paths refuse the same statement the same way.</item>
/// </list>
///
/// <para><c>IN</c> becomes <see cref="SemiJoinMode.Semi"/>. <c>NOT IN</c> becomes
/// <see cref="SemiJoinMode.NullAwareAnti"/>, or <see cref="SemiJoinMode.Anti"/> when no key can be NULL
/// on either side: a single-table outer query whose outer column is NOT NULL and an inner column that is
/// NOT NULL. In a join an outer NOT NULL column can still be NULL in a row a left outer join padded.</para>
/// </summary>
internal sealed class SemiJoinAnalyzer
{
    private readonly TableOpener tableOpener;
    private readonly SelectQueryCreator selectQueryCreator = new();

    public SemiJoinAnalyzer(TableOpener tableOpener)
    {
        this.tableOpener = tableOpener;
    }

    /// <summary>
    /// Inspects <paramref name="query"/>'s WHERE clause for eligible IN / NOT IN predicates
    /// and returns a modified query (with those predicates removed) plus the extracted specs.
    /// </summary>
    public ValueTask<(SelectQuery Query, List<SemiJoinSpec> Specs)> AnalyzeAsync(
        DatabaseDescriptor database,
        SelectQuery query,
        ExecuteSQLTicket ticket)
    {
        // Only a top-level (AND-chain) IN / NOT IN subquery predicate can become a spec — the same
        // positions FlattenAnd exposes. Without one, the flatten/partition lists and the async walk
        // are pure per-statement garbage; return the query untouched, synchronously.
        if (query.Source is not (TableSource or JoinSource) || query.Where is null || !HasTopLevelInSubquery(query.Where.Expression))
            return new ValueTask<(SelectQuery, List<SemiJoinSpec>)>((query, []));

        return AnalyzeCoreAsync(database, query, ticket);
    }

    /// <summary>
    /// True when the AND-chain of <paramref name="expr"/> contains an IN / NOT IN subquery predicate
    /// at a position <c>FlattenAnd</c> would expose. Mirrors that traversal exactly: it descends only
    /// through <see cref="NodeType.ExprAnd"/>, so a subquery nested under OR/NOT (which the analyzer
    /// leaves in place) does not trigger the slow path.
    /// </summary>
    private static bool HasTopLevelInSubquery(NodeAst expr)
    {
        if (expr.nodeType is NodeType.ExprInSubquery or NodeType.ExprNotInSubquery)
            return true;

        if (expr.nodeType != NodeType.ExprAnd)
            return false;

        if (expr.leftAst is not null && HasTopLevelInSubquery(expr.leftAst))
            return true;

        return expr.rightAst is not null && HasTopLevelInSubquery(expr.rightAst);
    }

    private async ValueTask<(SelectQuery Query, List<SemiJoinSpec> Specs)> AnalyzeCoreAsync(
        DatabaseDescriptor database,
        SelectQuery query,
        ExecuteSQLTicket ticket)
    {
        List<NodeAst> predicates = FlattenAnd(query.Where!.Expression);
        List<SemiJoinSpec> specs = [];
        List<NodeAst> remaining = [];

        foreach (NodeAst pred in predicates)
        {
            if (pred.nodeType is NodeType.ExprInSubquery or NodeType.ExprNotInSubquery)
            {
                SemiJoinSpec? spec = await TryExtractSpecAsync(database, query.Source, pred, ticket).ConfigureAwait(false);
                if (spec is not null)
                {
                    specs.Add(spec);
                    continue;
                }
            }
            remaining.Add(pred);
        }

        if (specs.Count == 0)
            return (query, []);

        NodeAst? newWhereExpr = RebuildAnd(remaining);
        BoundPredicate? newWhere = newWhereExpr is not null ? new BoundPredicate(newWhereExpr) : null;
        return (query with { Where = newWhere }, specs);
    }

    private async Task<SemiJoinSpec?> TryExtractSpecAsync(
        DatabaseDescriptor database,
        QuerySource outerSource,
        NodeAst pred,
        ExecuteSQLTicket ticket)
    {
        bool negated = pred.nodeType == NodeType.ExprNotInSubquery;

        if (pred.leftAst is null || pred.rightAst is null)
            return null;

        if (pred.leftAst.nodeType != NodeType.Identifier)
            return null;

        if (pred.rightAst.nodeType != NodeType.Select)
            return null;

        SelectQuery innerQuery;
        try
        {
            innerQuery = selectQueryCreator.CreateSelectQuery(pred.rightAst);
        }
        catch
        {
            return null;
        }

        if (innerQuery.Source is not TableSource innerTableSource)
            return null;
        if (innerQuery.GroupBy is { Count: > 0 })
            return null;
        // LIMIT/OFFSET restricts which inner values participate in the membership set;
        // the rewrite probes the whole inner index, so it must not absorb such queries
        // (IN would match extra rows, NOT IN would silently drop rows).
        if (innerQuery.Limit is not null || innerQuery.Offset is not null)
            return null;
        // Inner DISTINCT is intentionally NOT a disqualifier: a semi/anti join tests existence,
        // so deduplicating the inner values is a no-op for membership. The spec probes the inner
        // index directly and never re-runs the inner query, so DISTINCT is simply dropped.
        if (innerQuery.Having is not null)
            return null;
        if (innerQuery.Projections.Count != 1)
            return null;

        NodeAst projExpr = innerQuery.Projections[0].Expression;
        if (projExpr.nodeType != NodeType.Identifier)
            return null;

        if (innerQuery.Where is not null && ContainsSubquery(innerQuery.Where.Expression))
            return null;

        // The subquery runs once, so a volatile function in its filter gives one answer per inner row.
        // An index lookup would evaluate the filter again for each probe.
        if (innerQuery.Where is not null && ScalarFunctionEvaluator.ContainsVolatileFunction(innerQuery.Where.Expression))
            return null;

        string outerColumn = pred.leftAst.yytext ?? "";
        string innerColumn = projExpr.yytext ?? "";

        int dot = innerColumn.IndexOf('.');
        if (dot >= 0)
            innerColumn = innerColumn[(dot + 1)..];

        if (string.IsNullOrEmpty(outerColumn) || string.IsNullOrEmpty(innerColumn))
            return null;

        TableDescriptor innerTable;
        try
        {
            innerTable = await tableOpener.Open(database, innerTableSource.TableName).ConfigureAwait(false);
        }
        catch
        {
            return null;
        }

        // Made before any column of the inner table is looked up: it keeps the layout the names are resolved against.
        BoundTableSource innerSource = new(innerTableSource, innerTable, innerTableSource.Alias ?? innerTableSource.TableName);

        // The outer column: its table and alias, or null when it cannot be resolved before the bind.
        OuterColumnBinding? outer = await ResolveOuterColumnAsync(database, outerSource, outerColumn).ConfigureAwait(false);
        if (outer is null)
            return null;

        // The join compares the keys as hash keys, which equal only a value of the same type. IN compares
        // an INT64 with a NUMERIC or a FLOAT64 by value, so a mixed pair must not take the join: the
        // materialized IN list evaluates it with that rule.
        ColumnType? outerType = ColumnTypeOf(outer.Value.Table, outer.Value.Column);
        ColumnType? innerType = ColumnTypeOf(innerTable, innerColumn);
        if (outerType is null || innerType is null || outerType != innerType)
            return null;

        if (!TryInnerIndex(innerTable, innerColumn, innerTableSource.ForcedIndexName, out TableIndexSchema? innerIndex))
            return null;

        bool innerNotNull = IsColumnNotNull(innerTable, innerColumn);

        SemiJoinMode mode;
        if (negated)
        {
            // NOT IN equals NOT EXISTS only when no key can be NULL on either side. A row a left outer
            // join padded holds a NULL in a NOT NULL column, so only a single-table outer query counts.
            bool outerNotNull = outerSource is TableSource && IsColumnNotNull(outer.Value.Table, outer.Value.Column);
            mode = innerNotNull && outerNotNull ? SemiJoinMode.Anti : SemiJoinMode.NullAwareAnti;
        }
        else
        {
            mode = SemiJoinMode.Semi;
        }

        NodeAst? innerFilter = innerQuery.Where?.Expression;

        // The inner SELECT is its own name scope. The executor evaluates its filter per probe against
        // the decoded inner row, which is keyed by bare column names, so a reference the subquery
        // qualifies with its own alias (s.c, or t.c when there is no alias) must map to the bare
        // name. The resolver of that one-table scope does the mapping, and it validates every name
        // once here instead of once per row. The same pass yields the columns a probe must decode.
        QueryRowNameResolver innerResolver = new([innerSource]);
        HashSet<string> innerRequired = new(StringComparer.OrdinalIgnoreCase) { innerColumn };

        // The output must be a column of the inner table as well. A name that is not can resolve to the
        // outer query, as o.x does in IN (SELECT o.x FROM s), and a probe of the inner index cannot read
        // the outer row. The general path decides such a subquery.
        try
        {
            innerResolver.ValidateColumnReference(projExpr.yytext ?? "");
        }
        catch (CamusDBException)
        {
            return null;
        }

        if (innerFilter is not null)
        {
            HashSet<string> references = new(StringComparer.Ordinal);
            QueryExpressionWalker.CollectColumnReferences(innerFilter, references);

            foreach (string reference in references)
            {
                string lookupKey;
                try
                {
                    lookupKey = innerResolver.ResolveRowLookupKey(reference);
                }
                catch (CamusDBException)
                {
                    // An unknown column or alias, or a name of the outer query: the general path binds
                    // the subquery and decides it, so both paths treat the statement the same way.
                    return null;
                }

                innerRequired.Add(lookupKey);
            }

            // An aggregate has no place in a WHERE, and the general path reports it with its own message.
            if (QueryExpressionClassifier.ContainsAggregate(innerFilter))
                return null;

            // The filter runs per probe, so a probe that finds no row never evaluates it. This spec
            // skips the binder, so the statement checks of a bound SELECT run here.
            ConditionalResultTypes.CheckCondition(
                innerFilter, ConditionalResultTypes.LookupFor(innerTable.Schema), innerResolver, "WHERE", allowAggregates: false);
            ConstantDivisionCheck.Check(innerFilter);
        }

        innerResolver.FreezeForSharedReuse();

        SemiJoinOuterColumn outerKey = new(outer.Value.Alias, outer.Value.Column);

        return new SemiJoinSpec(
            mode,
            innerTable,
            [new SemiJoinKey(outerKey, innerColumn, outer.Value.Table)],
            innerIndex,
            innerFilter,
            innerResolver,
            innerRequired,
            InnerKeyNotNull: innerNotNull,
            Residual: null,
            OuterColumns: [outerKey])
        {
            InnerIndexForced = innerTableSource.ForcedIndexName is not null,
            InnerLayout = innerSource.Layout,
        };
    }

    /// <summary>
    /// The index a lookup of <paramref name="column"/> would probe. With no hint, the index
    /// <see cref="FindLeadingColumnIndex"/> prefers, or null. With <c>@{FORCE_INDEX=...}</c>, the named
    /// index, which a lookup must be able to probe (<see cref="CanProbe"/>); false when it cannot, and
    /// the predicate keeps the general path, whose scan honors the hint.
    /// </summary>
    internal static bool TryInnerIndex(TableDescriptor table, string column, string? forcedName, out TableIndexSchema? index)
    {
        if (forcedName is null)
        {
            index = FindLeadingColumnIndex(table, column);
            return true;
        }

        index = null;

        if (!table.Indexes.TryGetValue(forcedName, out TableIndexSchema? forced) || !CanProbe(table, forced, column))
            return false;

        index = forced;
        return true;
    }

    /// <summary>The table, alias and bare name of the outer column of a predicate.</summary>
    private readonly record struct OuterColumnBinding(TableDescriptor Table, string Alias, string Column);

    /// <summary>
    /// Resolves the outer column <paramref name="outerColumn"/> as written (<c>x</c> or <c>a.x</c>) against
    /// the FROM tree before the bind. Null when it cannot be resolved here, and the predicate then keeps
    /// the general path, whose bind reports any mistake: a leaf that is not a base table (a view opens as
    /// no table), an alias no table leaf has, a column no leaf has, or a bare name that two leaves have or
    /// that a derived-table leaf may have.
    ///
    /// <para>A bare name and its qualified form must give the same plan, as they do on every other path.
    /// For this reason a derived-table leaf declines a bare name only when its names may include it.</para>
    /// </summary>
    private async ValueTask<OuterColumnBinding?> ResolveOuterColumnAsync(
        DatabaseDescriptor database,
        QuerySource outerSource,
        string outerColumn)
    {
        int dot = outerColumn.IndexOf('.');
        string? qualifier = dot >= 0 ? outerColumn[..dot] : null;
        string column = dot >= 0 ? outerColumn[(dot + 1)..] : outerColumn;

        List<TableSource> tables = [];
        List<QuerySource> otherLeaves = [];
        CollectLeaves(outerSource, tables, otherLeaves);

        if (qualifier is null)
        {
            foreach (QuerySource leaf in otherLeaves)
            {
                if (await MayNameColumnAsync(database, leaf, column, depth: 0).ConfigureAwait(false))
                    return null;
            }
        }

        OuterColumnBinding? found = null;

        foreach (TableSource leaf in tables)
        {
            string alias = leaf.Alias ?? leaf.TableName;

            if (qualifier is not null && !alias.Equals(qualifier, StringComparison.OrdinalIgnoreCase))
                continue;

            TableDescriptor table;
            try
            {
                table = await tableOpener.Open(database, leaf.TableName).ConfigureAwait(false);
            }
            catch (CamusDBException)
            {
                return null;
            }

            if (ColumnTypeOf(table, column) is null)
            {
                if (qualifier is not null)
                    return null;

                continue;
            }

            if (found is not null)
                return null;

            found = new OuterColumnBinding(table, alias, column);
        }

        return found;
    }

    private static void CollectLeaves(QuerySource source, List<TableSource> tables, List<QuerySource> otherLeaves)
    {
        switch (source)
        {
            case TableSource table:
                tables.Add(table);
                return;

            case JoinSource join:
                CollectLeaves(join.Left, tables, otherLeaves);
                CollectLeaves(join.Right, tables, otherLeaves);
                return;

            default:
                otherLeaves.Add(source);
                return;
        }
    }

    /// <summary>The nesting of derived tables past which <see cref="MayNameColumnAsync"/> stops reading and answers true.</summary>
    private const int MaxDerivedNesting = 16;

    /// <summary>
    /// True when the columns of <paramref name="source"/> may include <paramref name="column"/>, read from
    /// the statement before the bind: the column-alias list, each output name of the select list (of the
    /// first operand of a set operation), the names of a function in FROM, and for a <c>*</c> every column
    /// of the query's FROM. True as well when the names cannot be read: a work table, a table that does not
    /// open, or a nesting past <see cref="MaxDerivedNesting"/>.
    ///
    /// <para>The names are a superset of the names the bind gives, as in
    /// <c>QueryBinder.DeclaredNamesAsync</c>: a shorter alias list keeps the names of the later columns,
    /// and a <c>t.*</c> adds the columns of every source. A name too many keeps the predicate on the
    /// general path. A name too few would bind a bare name to a base table when the bind would refuse it
    /// as ambiguous. An expression with no alias has no name a statement can write.</para>
    /// </summary>
    private async ValueTask<bool> MayNameColumnAsync(DatabaseDescriptor database, QuerySource source, string column, int depth)
    {
        if (depth > MaxDerivedNesting)
            return true;

        switch (source)
        {
            case TableSource table:
            {
                TableDescriptor descriptor;
                try
                {
                    descriptor = await tableOpener.Open(database, table.TableName).ConfigureAwait(false);
                }
                catch (CamusDBException)
                {
                    return true;
                }

                return ColumnTypeOf(descriptor, column) is not null;
            }

            case JoinSource join:
                return await MayNameColumnAsync(database, join.Left, column, depth + 1).ConfigureAwait(false)
                    || await MayNameColumnAsync(database, join.Right, column, depth + 1).ConfigureAwait(false);

            case DerivedTableSource derived:
            {
                if (derived.WorkTable is not null)
                    return true;

                if (derived.ColumnAliases is { } aliases && ContainsName(aliases, column))
                    return true;

                if (derived.Function is { } call)
                    return ContainsName(call.ColumnNames, column);

                SelectQuery query = derived.Query;
                while (query.Source is SetOperationSource setOperation)
                    query = setOperation.Left;

                foreach (ProjectionItem item in query.Projections)
                {
                    if (QueryExpressionClassifier.UnwrapAlias(item.Expression).nodeType == NodeType.ExprAllFields)
                    {
                        if (query.Source is null
                            || await MayNameColumnAsync(database, query.Source, column, depth + 1).ConfigureAwait(false))
                            return true;

                        continue;
                    }

                    if (item.OutputName is { } name
                        && name.AsSpan(name.LastIndexOf('.') + 1).Equals(column, StringComparison.OrdinalIgnoreCase))
                        return true;
                }

                return false;
            }

            default:
                return true;
        }
    }

    private static bool ContainsName(IReadOnlyList<string> names, string column)
    {
        for (int i = 0; i < names.Count; i++)
        {
            if (names[i].Equals(column, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    internal static ColumnType? ColumnTypeOf(TableDescriptor table, string columnName)
    {
        foreach (TableColumnSchema col in table.Schema.Columns ?? [])
        {
            if (col.Name.Equals(columnName, StringComparison.OrdinalIgnoreCase))
                return col.Type;
        }

        return null;
    }

    private static bool ContainsSubquery(NodeAst expr)
    {
        if (expr.nodeType is NodeType.ExprInSubquery or NodeType.ExprNotInSubquery
            or NodeType.ExprScalarSubquery or NodeType.ExprExistsSubquery
            or NodeType.ExprExistsCorrelated)
            return true;

        if (expr.leftAst is not null && ContainsSubquery(expr.leftAst)) return true;
        if (expr.rightAst is not null && ContainsSubquery(expr.rightAst)) return true;
        return false;
    }

    /// <summary>
    /// The index a lookup of <paramref name="columnName"/> probes, or null when no index can serve it
    /// (<see cref="CanProbe"/>). The index with the fewest key columns wins, because its entries are the
    /// shortest. Among indexes with the same number of key columns a unique index wins: over one key
    /// column it answers with a point lookup.
    /// </summary>
    internal static TableIndexSchema? FindLeadingColumnIndex(TableDescriptor table, string columnName)
    {
        TableIndexSchema? best = null;

        foreach ((string _, TableIndexSchema index) in table.Indexes)
        {
            if (!CanProbe(table, index, columnName))
                continue;

            if (best is null
                || index.Columns.Length < best.Columns.Length
                || (index.Columns.Length == best.Columns.Length && index.Type == IndexType.Unique && best.Type != IndexType.Unique))
                best = index;
        }

        return best;
    }

    /// <summary>
    /// True when a lookup of <paramref name="columnName"/> can probe <paramref name="index"/>: the column
    /// is the first key column, so the entries of one value are one range of the index. The index must be
    /// readable and hold no expression key part.
    ///
    /// <para>A unique index has no entry for a row with a NULL in a key column. A probe of its first
    /// column alone would miss a row whose later key column holds NULL, and that row still has the key.
    /// Such an index serves the lookup only when each later key column is NOT NULL
    /// (<see cref="IndexScanSelector.UniqueIndexHoldsEveryQualifyingRow"/>). A non-unique index stores
    /// every row.</para>
    /// </summary>
    internal static bool CanProbe(TableDescriptor table, TableIndexSchema index, string columnName)
        => index.Columns.Length >= 1
            && !index.HasExpressions
            && index.Columns[0].Equals(columnName, StringComparison.OrdinalIgnoreCase)
            && SchemaElementStateRules.IsReadableIndex(table.Schema, index)
            && IndexScanSelector.UniqueIndexHoldsEveryQualifyingRow(table, index, byColumn: null, constrainedPrefixLength: 1);

    internal static bool IsColumnNotNull(TableDescriptor table, string columnName)
    {
        if (table.Schema.Columns is null)
            return false;

        foreach (TableColumnSchema col in table.Schema.Columns)
        {
            if (col.Name.Equals(columnName, StringComparison.OrdinalIgnoreCase))
                return col.NotNull;
        }
        return false;
    }

    private static List<NodeAst> FlattenAnd(NodeAst expr)
    {
        List<NodeAst> result = [];
        FlattenAndInto(expr, result);
        return result;
    }

    private static void FlattenAndInto(NodeAst expr, List<NodeAst> result)
        => ExpressionChains.Flatten(expr, NodeType.ExprAnd, result);

    private static NodeAst? RebuildAnd(List<NodeAst> predicates)
        => ExpressionChains.Combine(NodeType.ExprAnd, predicates);
}
