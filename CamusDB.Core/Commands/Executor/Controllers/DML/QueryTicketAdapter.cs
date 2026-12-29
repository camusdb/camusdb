
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Predicates;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

/// <summary>
/// Temporary bridge from logical <see cref="SelectQuery"/> back to legacy <see cref="QueryTicket"/>.
/// </summary>
internal static class QueryTicketAdapter
{
    public static QueryTicket ToQueryTicket(SelectQuery query, ExecuteSQLTicket ticket) =>
        ToQueryTicketInternal(query, ticket, rowNameResolver: null, useCacheHint: true);

    public static QueryTicket ToQueryTicket(BoundSelectQuery bound, ExecuteSQLTicket ticket) =>
        ToQueryTicket(bound, ticket, existsSubqueries: null);

    /// <param name="exclusivePredicateLocks">
    /// True when the scan drives writes (the rows it reads decide what is written), so its predicate
    /// range locks must be exclusive and its reads must fold into the commit-time read set. Set by
    /// <c>INSERT … SELECT</c> for the same reason the UPDATE/DELETE locate scan sets it.
    /// </param>
    /// <param name="useCacheHint">
    /// True to keep the <c>{cache=name}</c> hint of the query. Only the outer query of a <c>SELECT</c> may
    /// pass it, after <see cref="Cache.ResultCacheEligibility"/> accepted the whole statement. A query inside
    /// a statement (a derived table, an operand of a set operation, a subquery) must not: its ticket does not
    /// show that the statement reads the past, and the response could not report that an entry was used. The
    /// source of a write must run live too, or it copies the rows of another time.
    /// </param>
    public static QueryTicket ToQueryTicket(
        BoundSelectQuery bound,
        ExecuteSQLTicket ticket,
        ExistsSubqueryRegistry? existsSubqueries,
        IReadOnlyList<SemiJoinSpec>? semiJoinSpecs = null,
        bool exclusivePredicateLocks = false,
        bool useCacheHint = false,
        SingleTableRequiredColumnsMemo? requiredColumnsMemo = null) =>
        ToQueryTicketInternal(
            bound.Query, ticket, bound.RowNames, existsSubqueries, semiJoinSpecs,
            exclusivePredicateLocks, useCacheHint, requiredColumnsMemo,
            SetOperationColumns(bound),
            QueryBinder.ResolveOrderByPositions(bound),
            bound.IsMultiSource ? null : bound.Sources[0].Layout);

    /// <summary>
    /// The output columns of the set operation that is the whole FROM of <paramref name="bound"/>, or
    /// null for any other query. Its ORDER BY resolves against these (see
    /// <see cref="ResolveSetOperationOrderClause"/>).
    /// </summary>
    private static IReadOnlyList<DerivedColumnSchema>? SetOperationColumns(BoundSelectQuery bound) =>
        bound.Query.Source is DerivedTableSource { SetOperation: not null } && bound.DerivedSources.Count == 1
            ? bound.DerivedSources[0].Columns
            : null;

    private static QueryTicket ToQueryTicketInternal(
        SelectQuery query,
        ExecuteSQLTicket ticket,
        QueryRowNameResolver? rowNameResolver,
        ExistsSubqueryRegistry? existsSubqueries = null,
        IReadOnlyList<SemiJoinSpec>? semiJoinSpecs = null,
        bool exclusivePredicateLocks = false,
        bool useCacheHint = false,
        SingleTableRequiredColumnsMemo? requiredColumnsMemo = null,
        IReadOnlyList<DerivedColumnSchema>? setOperationColumns = null,
        IReadOnlyList<OrderByItem>? resolvedOrderBy = null,
        TableLayout? boundLayout = null)
    {
        TableSource tableSource = GetPrimaryTableSource(query.Source);

        // A query that did not bind keeps its ORDER BY as written; ResolveOrderClause refuses a position
        // that only the bound sources can resolve.
        IReadOnlyList<OrderByItem>? orderBy = resolvedOrderBy ?? query.OrderBy;
        NodeAst? where = query.Where?.Expression;
        PredicateAnalysis analyzedWhere = PredicateAnalyzer.Analyze(where, ticket.Parameters);

        IReadOnlyDictionary<NodeAst, PreparedInSet>? preparedInSets = BuildPreparedInSets(analyzedWhere);

        return new QueryTicket(
            txnState: ticket.TxnState,
            databaseName: ticket.DatabaseName,
            tableName: tableSource.TableName,
            index: tableSource.ForcedIndexName,
            projection: query.Projections.Select(item => item.Expression).ToList(),
            filters: null,
            where: where,
            orderBy: setOperationColumns is not null
                ? ToSetOperationOrderBy(query.OrderBy, setOperationColumns)
                : IsUngroupedAggregate(query)
                    ? null
                    : ToQueryOrderBy(
                        orderBy,
                        query.Projections,
                        query.GroupBy,
                        SortAfterProjection(query)),
            limit: query.Limit,
            offset: query.Offset,
            parameters: ticket.Parameters,
            groupBy: query.GroupBy,
            having: query.Having?.Expression,
            rowNameResolver: rowNameResolver,
            analyzedWhere: analyzedWhere,
            existsSubqueries: existsSubqueries,
            isDistinct: query.IsDistinct,
            selectQuery: query,
            semiJoinSpecs: semiJoinSpecs,
            preparedInSets: preparedInSets,
            probe: ticket.Probe,
            exclusivePredicateLocks: exclusivePredicateLocks,
            cacheHint: useCacheHint ? query.CacheHint : null,
            requiredColumnsMemo: requiredColumnsMemo,
            // The single place the transport's request token crosses from the SQL ticket into the
            // query ticket. Every SELECT reaches its plan through here, so one copy covers the
            // whole SQL path.
            cancellationToken: ticket.CancellationToken)
        {
            BoundLayout = boundLayout,
        };
    }

    private static IReadOnlyDictionary<NodeAst, PreparedInSet>? BuildPreparedInSets(PredicateAnalysis analysis)
    {
        if (analysis.InListComparisons.Count == 0)
            return null;

        // Key by node reference — the same NodeAst object appears in both the WHERE tree
        // (traversed by QueryFilterer) and in AnalyzedInList.Conjunct.
        Dictionary<NodeAst, PreparedInSet> sets = new(
            analysis.InListComparisons.Count,
            ReferenceEqualityComparer.Instance);

        // A list analyzed from an OR chain of equalities has no IN node: the filter evaluates the
        // chain itself and never asks for a set. EXPLAIN evaluates no list whose values it did not read.
        foreach (AnalyzedInList inList in analysis.InListComparisons)
        {
            if (inList.Conjunct.nodeType == NodeType.ExprInMembership && inList.Values is not UnknownValueList)
                sets[inList.Conjunct] = new PreparedInSet(inList.Values, inList.ContainsNull);
        }

        return sets;
    }

    /// <summary>
    /// Resolves legacy ticket table metadata for single-table scans and multi-source queries.
    /// Derived sources use the first inner base table when available, otherwise the derived alias.
    /// </summary>
    private static TableSource GetPrimaryTableSource(QuerySource source)
    {
        return source switch
        {
            TableSource tableSource => tableSource,
            DerivedTableSource derivedSource => GetPrimaryTableSourceFromDerived(derivedSource),
            JoinSource joinSource => GetPrimaryTableSource(joinSource.Left),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput,$"Unsupported query source: {source.GetType().Name}"),
        };
    }

    private static TableSource GetPrimaryTableSourceFromDerived(DerivedTableSource derived)
    {
        TableSource? innerTable = TryGetFirstTableSource(derived.Query.Source);

        if (innerTable is not null)
            return innerTable;

        return new TableSource(derived.Alias, Alias: derived.Alias);
    }

    private static TableSource? TryGetFirstTableSource(QuerySource source)
    {
        switch (source)
        {
            case TableSource tableSource:
                return tableSource;

            case DerivedTableSource derivedSource:
                return TryGetFirstTableSource(derivedSource.Query.Source);

            case JoinSource joinSource:
                return TryGetFirstTableSource(joinSource.Left) ?? TryGetFirstTableSource(joinSource.Right);

            default:
                return null;
        }
    }

    private static List<QueryOrderBy>? ToQueryOrderBy(
        IReadOnlyList<OrderByItem>? orderBy,
        IReadOnlyList<ProjectionItem> projections,
        IReadOnlyList<NodeAst>? groupBy,
        bool sortAfterProjection)
    {
        if (orderBy is null || orderBy.Count == 0)
            return null;

        List<QueryOrderBy> clauses = new(orderBy.Count);

        foreach (OrderByItem item in orderBy)
            clauses.Add(ResolveOrderClause(item, projections, groupBy, sortAfterProjection));

        return clauses;
    }

    private static List<QueryOrderBy>? ToSetOperationOrderBy(
        IReadOnlyList<OrderByItem>? orderBy,
        IReadOnlyList<DerivedColumnSchema> columns)
    {
        if (orderBy is null || orderBy.Count == 0)
            return null;

        List<QueryOrderBy> clauses = new(orderBy.Count);

        foreach (OrderByItem item in orderBy)
            clauses.Add(ResolveSetOperationOrderClause(item, columns));

        return clauses;
    }

    /// <summary>
    /// Binds one ORDER BY item of a set operation to the row key of an output column. The query
    /// creator admits only an output name or a position here, because a position names a column
    /// that is only known once the operands are bound. A name resolves case-insensitively, to the
    /// first output column with that name.
    /// </summary>
    private static QueryOrderBy ResolveSetOperationOrderClause(OrderByItem item, IReadOnlyList<DerivedColumnSchema> columns)
    {
        NodeAst expression = item.Expression;

        if (expression.nodeType == NodeType.Integer)
        {
            if (!int.TryParse(expression.yytext, out int position) || position < 1 || position > columns.Count)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"ORDER BY position {expression.yytext} is out of range");

            return new QueryOrderBy(columns[position - 1].RowKey, item.Direction);
        }

        foreach (DerivedColumnSchema column in columns)
        {
            if (string.Equals(column.Name, expression.yytext, StringComparison.OrdinalIgnoreCase))
                return new QueryOrderBy(column.RowKey, item.Direction);
        }

        throw new CamusDBException(
            CamusDBErrorCodes.UnknownColumn,
            $"ORDER BY names '{expression.yytext}', which is not an output column of the set operation");
    }

    /// <summary>
    /// Binds one ORDER BY item to either a row key or a per-row expression.
    ///
    /// <para>A grouped or aggregate query sorts <em>after</em> projection, so its keys resolve to
    /// output column names exactly as before. A plain SELECT sorts <em>before</em> projection, so an
    /// explicit alias is resolved back to the expression it names — the same precedence, reached from
    /// the other side. When the result is a bare column the clause stays a row key, which keeps the
    /// ordinal-resolving fast path in the comparer for every ordinary sort.</para>
    ///
    /// <para>Anything else becomes an expression clause. It used to raise
    /// <c>InvalidInternalOperation</c> here, which reported a caller's valid-looking SQL as an engine
    /// fault.</para>
    ///
    /// <para>A key that names a select-list item, by its alias or by its position, can hold a correlated
    /// subquery, because the bind stages prepared that item: the sorter runs the subquery for each row, and the
    /// projection reads the value that the sorter computed (<see cref="CorrelatedSortKeyCells"/>). A subquery
    /// that the statement wrote in the ORDER BY itself has no such preparation and is refused.</para>
    /// </summary>
    private static QueryOrderBy ResolveOrderClause(
        OrderByItem item,
        IReadOnlyList<ProjectionItem> projections,
        IReadOnlyList<NodeAst>? groupBy,
        bool sortAfterProjection)
    {
        // A position that the binder resolved to the key of a cell. For a column of a * it is the same key
        // before and after the projection, because the projection keeps the keys of a *. For an item of a
        // query that sorts after the projection it is the key of the output cell.
        if (item.RowKey is { } rowKey)
            return new QueryOrderBy(rowKey, item.Direction);

        // Only a statement that did not bind can still hold a position here; sorting on the literal
        // would silently keep the input order.
        if (item.OutputPosition is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"ORDER BY position {item.OutputPosition} was not resolved against the select list");

        NodeAst expression = item.Expression;

        if (sortAfterProjection
            && QueryProjectionResolver.TryResolvePostAggregateOrderColumn(
                expression,
                projections,
                groupBy,
                out string outputName))
        {
            return new QueryOrderBy(outputName, item.Direction);
        }

        if (!sortAfterProjection
            && QueryProjectionResolver.TryResolveProjectionAliasTarget(expression, projections, out NodeAst aliased))
        {
            expression = aliased;
        }

        if (expression.nodeType == NodeType.Identifier)
            return new QueryOrderBy(expression.yytext ?? "", item.Direction);

        if (sortAfterProjection)
        {
            // Rows here have already been reduced to grouped output, so a base column the expression
            // names is simply gone by the time the sort runs. There is nothing to compute it from.
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "ORDER BY expression must appear in the select list or GROUP BY clause when the query groups or aggregates");
        }

        RequirePerRowOrderExpression(expression, QueryProjectionResolver.IsSelectListItem(expression, projections));

        return new QueryOrderBy(DescribeOrderExpression(expression), item.Direction, expression);
    }

    /// <summary>
    /// Rejects ordering expressions that cannot be evaluated against a single row.
    ///
    /// <para>An aggregate is legal in a grouped query's ORDER BY, but that form never reaches here:
    /// it resolves to an output column on the post-projection path above. Reaching this method means
    /// the aggregate has no GROUP BY to belong to, so it is a caller error rather than a shape the
    /// sorter should attempt.</para>
    ///
    /// <para>These raise <c>InvalidInput</c> so an unsupported query reads as a rejected statement,
    /// never as an internal fault.</para>
    /// </summary>
    /// <param name="isSelectListItem">True when the key names a select-list item, whose subqueries are
    /// prepared.</param>
    private static void RequirePerRowOrderExpression(NodeAst expression, bool isSelectListItem)
    {
        if (!isSelectListItem && ContainsSubquery(expression))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "ORDER BY does not support subqueries");

        if (QueryExpressionClassifier.IsAggregateProjection(expression)
            || QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "ORDER BY cannot use an aggregate function without GROUP BY");
        }
    }

    /// <summary>
    /// True when <paramref name="expression"/> contains any subquery node, EXISTS included. Shared
    /// with the bound-query cache's shape check: a WHERE that carries a subquery is rewritten with
    /// materialized data values, so its bound form must never be reused across executions.
    /// </summary>
    internal static bool ContainsSubquery(NodeAst? expression) =>
        SubqueryNodeScan.Contains(expression, SubqueryNodeKinds.All);

    /// <summary>
    /// Short label for an expression key. It exists for error messages only — an expression clause is
    /// never looked up by name, and <c>EXPLAIN</c> renders the expression itself — so a function call
    /// reports its own name rather than a rendering of its arguments.
    /// </summary>
    private static string DescribeOrderExpression(NodeAst expression)
    {
        if (expression.nodeType == NodeType.ExprFuncCall && expression.leftAst?.yytext is { } functionName)
            return $"{functionName}(…)";

        return expression.nodeType.ToString();
    }

    /// <summary>
    /// True for an aggregate select list with no GROUP BY. Such a query has exactly one output row, so
    /// its ORDER BY has nothing to order: the binder checks each key
    /// (<c>QueryBinder.ValidateUngroupedAggregateOrderKey</c>) and the ticket then carries no sort. Without
    /// that, <c>SELECT COUNT(*) FROM t ORDER BY a</c> sorted the whole table only to count it.
    /// </summary>
    internal static bool IsUngroupedAggregate(SelectQuery query)
    {
        if (query.GroupBy is { Count: > 0 })
            return false;

        foreach (ProjectionItem projection in query.Projections)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(projection.Expression)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
                return true;
        }

        return false;
    }

    /// <summary>
    /// True when the sort of <paramref name="query"/> reads output rows: a grouped query, or a DISTINCT query
    /// with a select list other than a lone <c>*</c>. Every other query sorts its input rows.
    /// </summary>
    internal static bool SortAfterProjection(SelectQuery query) =>
        query.GroupBy is { Count: > 0 }
        || (query.IsDistinct && !IsFullProjection(query.Projections));

    private static bool IsFullProjection(IReadOnlyList<ProjectionItem> projections) =>
        projections is [{ Expression.nodeType: NodeType.ExprAllFields }];
}
