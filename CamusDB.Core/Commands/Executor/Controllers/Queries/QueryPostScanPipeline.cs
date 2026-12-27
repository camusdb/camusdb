
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Applies aggregate, sort, project, distinct, and limit operators after row production (scan or join).
/// Ordering matches <see cref="QueryPlanner"/>.
/// </summary>
internal static class QueryPostScanPipeline
{
    public static IAsyncEnumerable<QueryResultRow> Apply(
        DatabaseDescriptor database,
        QueryTicket ticket,
        IAsyncEnumerable<QueryResultRow> cursor,
        QueryFilterer queryFilterer,
        QuerySorter querySorter,
        QueryAggregator queryAggregator,
        QueryProjector queryProjector,
        QueryDistincter queryDistincter,
        QueryLimiter queryLimiter)
    {
        // Built once for the whole pipeline: every operator below runs against the same engine and
        // the same query, so they share one context rather than each rediscovering its configuration.
        QueryExecutionContext context = QueryExecutionContext.For(database, ticket);

        bool hasGroupBy = ticket.GroupBy is { Count: > 0 };
        bool havingApplied = ticket.Having is null;

        if (hasGroupBy)
        {
            cursor = queryAggregator.AggregateResultset(ticket, cursor, context);
            cursor = queryFilterer.FilterHavingResultset(database, ticket, cursor);
            havingApplied = true;

            if (ticket.OrderBy is not null && ticket.OrderBy.Count > 0)
                cursor = querySorter.SortResultset(ticket, cursor, context);

            if (ticket.Projection is not null && ticket.Projection.Count > 0 && !IsFullProjection(ticket))
                cursor = queryProjector.ProjectResultset(ticket, cursor, database);

            if (ticket.Limit is not null || ticket.Offset is not null)
                cursor = queryLimiter.LimitResultset(ticket, cursor);

            return cursor;
        }

        if (ticket.IsDistinct)
        {
            if (ticket.Projection is not null && ticket.Projection.Count > 0)
            {
                if (HasAggregation(ticket.Projection, ticket))
                {
                    cursor = queryAggregator.AggregateResultset(ticket, cursor, context);
                    cursor = queryFilterer.FilterHavingResultset(database, ticket, cursor);
                    havingApplied = true;
                }

                if (!IsFullProjection(ticket))
                    cursor = queryProjector.ProjectResultset(ticket, cursor, database);
            }

            cursor = queryDistincter.DistinctResultset(ticket, cursor, context);

            if (ticket.OrderBy is not null && ticket.OrderBy.Count > 0)
                cursor = querySorter.SortResultset(ticket, cursor, context);

            if (ticket.Limit is not null || ticket.Offset is not null)
                cursor = queryLimiter.LimitResultset(ticket, cursor);

            if (!havingApplied)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "HAVING requires GROUP BY or an aggregate projection");
            }

            return cursor;
        }

        if (ticket.OrderBy is not null && ticket.OrderBy.Count > 0)
            cursor = querySorter.SortResultset(ticket, cursor, context, database: database);

        if (ticket.Projection is not null && ticket.Projection.Count > 0)
        {
            if (HasAggregation(ticket.Projection, ticket))
            {
                cursor = queryAggregator.AggregateResultset(ticket, cursor, context);
                cursor = queryFilterer.FilterHavingResultset(database, ticket, cursor);
                havingApplied = true;
            }

            if (!IsFullProjection(ticket))
                cursor = queryProjector.ProjectResultset(ticket, cursor, database);
        }

        // Limit runs above the aggregate: LIMIT/OFFSET restricts the query's output
        // rows, not the aggregate's input (SELECT COUNT(*) … LIMIT 1 counts every row).
        if (ticket.Limit is not null || ticket.Offset is not null)
            cursor = queryLimiter.LimitResultset(ticket, cursor);

        if (!havingApplied)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "HAVING requires GROUP BY or an aggregate projection");
        }

        return cursor;
    }

    internal static bool IsFullProjection(List<NodeAst> projection) =>
        projection is [{ nodeType: NodeType.ExprAllFields }];

    /// <summary>
    /// True when the rows can leave without the projector: a lone <c>*</c> over any source but the
    /// derived table of a windowed SELECT. That source's rows also hold the hidden window columns,
    /// which only the projector removes (see <see cref="IsWindowedSource"/>).
    /// </summary>
    private static bool IsFullProjection(QueryTicket ticket) =>
        IsFullProjection(ticket.Projection!) && !IsWindowedSource(ticket);

    /// <summary>
    /// True when the ticket reads the derived table that <see cref="WindowQueryRewriter"/> built. Its
    /// rows carry hidden window inputs and results, which a <c>*</c> must not expand to.
    /// </summary>
    internal static bool IsWindowedSource(QueryTicket ticket) =>
        ticket.SelectQuery?.Source is DerivedTableSource { Windows: not null };

    /// <summary>
    /// True when the projection aggregates. Without <c>GROUP BY</c> every projection must then be an
    /// aggregate, a compound over aggregates, or an item that reads no column — any number of them,
    /// all computed over the same single group — because a column has no group key to bind to
    /// (<see cref="QueryExpressionClassifier.RequireNoColumnBesideGlobalAggregate"/>). The binder
    /// rejects that shape first; this check is the guard for tickets that do not come through the binder.
    /// </summary>
    internal static bool HasAggregation(List<NodeAst> projection, QueryTicket ticket)
    {
        bool hasAggregation = false;
        bool hasNonAggregate = false;

        foreach (NodeAst nodeAst in projection)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(nodeAst)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(nodeAst))
                hasAggregation = true;
            else
                hasNonAggregate = true;
        }

        if (hasAggregation && hasNonAggregate && ticket.GroupBy is not { Count: > 0 })
        {
            foreach (NodeAst nodeAst in projection)
            {
                if (!QueryExpressionClassifier.ContainsAggregate(nodeAst))
                    QueryExpressionClassifier.RequireNoColumnBesideGlobalAggregate(nodeAst);
            }
        }

        return hasAggregation;
    }
}
