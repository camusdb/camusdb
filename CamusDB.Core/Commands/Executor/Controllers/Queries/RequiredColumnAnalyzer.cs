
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
/// Computes the minimal set of base-table columns referenced by a query.
/// </summary>
internal static class RequiredColumnAnalyzer
{
    public static IReadOnlySet<string>? ComputeSingleTable(QueryTicket ticket)
    {
        // A ticket produced from a cached bound statement carries a cross-execution memo: the
        // analysis is a pure function of the cached projection/WHERE/ORDER BY/GROUP BY/HAVING
        // structures and the shared resolver, so the first execution's result serves every later
        // one. The memo also collapses the repeated calls within a single execution (plan-time
        // covering checks plus projection pushdown). Null means "decode all columns" and is a
        // valid memoized result, which is why presence is a separate flag.
        SingleTableRequiredColumnsMemo? memo = ticket.RequiredColumnsMemo;
        if (memo is not null && memo.TryGet(out IReadOnlySet<string>? memoized))
            return memoized;

        IReadOnlySet<string>? computed = ComputeSingleTableCore(ticket);
        memo?.Set(computed);
        return computed;
    }

    private static IReadOnlySet<string>? ComputeSingleTableCore(QueryTicket ticket)
    {
        if (RequiresAllColumns(ticket.Projection))
            return null;

        HashSet<string> required = new(StringComparer.OrdinalIgnoreCase);
        CollectFromProjections(ticket.Projection, ticket.RowNameResolver, required, ticket);
        CollectFromExpression(ticket.Where, ticket.RowNameResolver, required, ticket);
        CollectFromOrderBy(ticket.OrderBy, ticket.RowNameResolver, required, ticket);
        CollectFromExpressionList(ticket.GroupBy, ticket.RowNameResolver, required, ticket);
        CollectFromHaving(ticket, required);

        // API-level filters (ticket.Filters) are evaluated against decoded rows just like WHERE.
        // Today every filters-carrying call site passes a null projection (forcing full decode),
        // but a future ticket combining a projection with filters would otherwise silently
        // filter against undecoded columns — fold them in defensively, as ComputeForLocate does.
        if (ticket.Filters is { Count: > 0 })
        {
            foreach (QueryFilter filter in ticket.Filters)
            {
                if (!string.IsNullOrEmpty(filter.ColumnName))
                    required.Add(filter.ColumnName);
            }
        }

        // A lifted IN / NOT IN / EXISTS / NOT EXISTS left the WHERE, so its outer columns are not in
        // ticket.Where. Add them so the scan decodes them; single-table rows use bare names.
        if (ticket.SemiJoinSpecs is { Count: > 0 })
        {
            foreach (SemiJoinSpec spec in ticket.SemiJoinSpecs)
            {
                foreach (SemiJoinOuterColumn column in spec.OuterColumns)
                    required.Add(column.Column);
            }
        }

        return required;
    }

    /// <summary>
    /// Computes the minimal column set needed by the UPDATE/DELETE locate scan:
    /// columns referenced in <paramref name="where"/>, <paramref name="filters"/>, and
    /// the RHS of any expression-based SET clauses (<paramref name="exprValues"/>).
    ///
    /// Returns <c>null</c> when a fallback to full decode is required — specifically
    /// when the WHERE contains a subquery node (<c>ExprExistsSubquery</c>,
    /// <c>ExprExistsCorrelated</c>, <c>ExprInSubquery</c>, <c>ExprNotInSubquery</c>).
    /// <c>CollectColumnReferences</c> does not descend into subquery bodies, so outer
    /// correlation column references would be silently omitted; falling back to full
    /// decode is the safest conservative choice.
    ///
    /// Returns an empty (non-null) set when there are no filter or expression columns —
    /// the scan only needs the row id, which is always decoded from the BTree key.
    /// </summary>
    public static IReadOnlySet<string>? ComputeForLocate(
        NodeAst? where,
        List<QueryFilter>? filters,
        Dictionary<string, NodeAst>? exprValues)
    {
        // Fall back to full decode when the WHERE contains subquery nodes. The
        // CollectColumnReferences walker does not descend into subquery bodies, so outer
        // correlation columns (e.g. outer.id in EXISTS(SELECT 1 WHERE inner.id = outer.id))
        // would be silently omitted from the locate-column set, causing the correlated
        // filter to fail on matching rows.
        if (where is not null && ContainsSubqueryNode(where))
            return null;

        // Collect straight into the result set: the walker adds identifier names verbatim, so the
        // per-source scratch sets this used to copy through added nothing but allocations on a path
        // that runs once per UPDATE/DELETE statement.
        HashSet<string> required = new(StringComparer.OrdinalIgnoreCase);

        if (where is not null)
            QueryExpressionWalker.CollectColumnReferences(where, required);

        if (filters is not null)
        {
            foreach (QueryFilter f in filters)
                required.Add(f.ColumnName);
        }

        if (exprValues is not null)
        {
            foreach (KeyValuePair<string, NodeAst> kv in exprValues)
                QueryExpressionWalker.CollectColumnReferences(kv.Value, required);
        }

        return required;
    }

    /// <summary>Returns true if <paramref name="expr"/> or any descendant is a subquery node of any kind.</summary>
    internal static bool ContainsSubqueryNode(NodeAst expr) => SubqueryNodeScan.Contains(expr, SubqueryNodeKinds.All);

    public static Dictionary<string, IReadOnlySet<string>?> ComputeJoinPlan(
        BoundSelectQuery bound,
        QueryTicket ticket,
        NodeAst? postJoinFilter,
        IReadOnlyDictionary<string, NodeAst?> scanFiltersByAlias)
    {
        if (RequiresAllColumns(ticket.Projection))
        {
            return BuildAllColumnsByAlias(bound);
        }

        Dictionary<string, HashSet<string>> requiredByAlias = new(StringComparer.OrdinalIgnoreCase);

        foreach (BoundTableSource source in bound.Sources)
            requiredByAlias[source.Alias] = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        CollectJoinSources(bound.Query.Source, bound, ticket, postJoinFilter, scanFiltersByAlias, requiredByAlias);
        CollectLateralOuterColumns(bound, requiredByAlias);
        CollectSemiJoinOuterColumns(ticket, requiredByAlias);

        Dictionary<string, IReadOnlySet<string>?> output = new(StringComparer.OrdinalIgnoreCase);

        foreach (KeyValuePair<string, HashSet<string>> entry in requiredByAlias)
            output[entry.Key] = entry.Value;

        return output;
    }

    /// <summary>
    /// Adds the outer columns of each lifted IN / NOT IN / EXISTS / NOT EXISTS. The conjunct left the WHERE,
    /// so no other collector sees its names, and the semi or anti join above the join tree reads them.
    /// </summary>
    private static void CollectSemiJoinOuterColumns(QueryTicket ticket, Dictionary<string, HashSet<string>> requiredByAlias)
    {
        if (ticket.SemiJoinSpecs is not { Count: > 0 } specs)
            return;

        foreach (SemiJoinSpec spec in specs)
        {
            foreach (SemiJoinOuterColumn column in spec.OuterColumns)
            {
                if (column.Alias is not null && requiredByAlias.TryGetValue(column.Alias, out HashSet<string>? required))
                    required.Add(column.Column);
            }
        }
    }

    /// <summary>
    /// Adds the left columns that each <c>LATERAL</c> body reads. The body is not part of the statement's
    /// clauses, so no other collector sees its names, and a left table scan that skipped such a column would
    /// give the body a row without it.
    /// </summary>
    private static void CollectLateralOuterColumns(BoundSelectQuery bound, Dictionary<string, HashSet<string>> requiredByAlias)
    {
        foreach (BoundDerivedTableSource derived in bound.DerivedSources)
        {
            if (derived.Lateral is not { } body)
                continue;

            foreach (NodeAst name in body.Outer.Names)
            {
                string text = name.yytext!;
                int dot = text.LastIndexOf('.');

                if (dot > 0)
                {
                    if (requiredByAlias.TryGetValue(text[..dot], out HashSet<string>? qualified))
                        qualified.Add(text[(dot + 1)..]);

                    continue;
                }

                // A bare name reads the left table that has the column; the bind already refused a name
                // that two left sources have.
                foreach (BoundTableSource source in body.Outer.OuterTables)
                {
                    if (requiredByAlias.TryGetValue(source.Alias, out HashSet<string>? bare)
                        && source.Layout.Columns?.Exists(c => string.Equals(c.Name, text, StringComparison.OrdinalIgnoreCase)) == true)
                    {
                        bare.Add(text);
                    }
                }
            }
        }
    }

    private static void CollectJoinSources(
        QuerySource source,
        BoundSelectQuery bound,
        QueryTicket ticket,
        NodeAst? postJoinFilter,
        IReadOnlyDictionary<string, NodeAst?> scanFiltersByAlias,
        Dictionary<string, HashSet<string>> requiredByAlias)
    {
        switch (source)
        {
            case TableSource tableSource:
            {
                BoundTableSource boundSource = BoundSourceCatalog.FindTableSource(bound, tableSource);
                HashSet<string> required = requiredByAlias[boundSource.Alias];
                CollectFromProjectionsForAlias(ticket.Projection, bound.RowNames, boundSource.Alias, required, ticket);
                CollectFromExpressionForAlias(ticket.Where, bound.RowNames, boundSource.Alias, required, ticket);
                CollectFromExpressionForAlias(postJoinFilter, bound.RowNames, boundSource.Alias, required, ticket);

                if (scanFiltersByAlias.TryGetValue(boundSource.Alias, out NodeAst? scanFilter))
                    CollectFromExpressionForAlias(scanFilter, bound.RowNames, boundSource.Alias, required, ticket);

                CollectFromOrderByForAlias(ticket.OrderBy, bound.RowNames, boundSource.Alias, required, ticket);
                CollectFromExpressionListForAlias(ticket.GroupBy, bound.RowNames, boundSource.Alias, required, ticket);
                CollectFromHavingForAlias(ticket, bound.RowNames, boundSource.Alias, required);
                return;
            }

            case DerivedTableSource:
                return;

            case JoinSource joinSource:
                CollectJoinSources(joinSource.Left, bound, ticket, postJoinFilter, scanFiltersByAlias, requiredByAlias);
                CollectJoinSources(joinSource.Right, bound, ticket, postJoinFilter, scanFiltersByAlias, requiredByAlias);
                CollectFromExpressionForJoin(joinSource.OnPredicate, bound.RowNames, joinSource, requiredByAlias);
                return;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Unsupported query source: {source.GetType().Name}");
        }
    }

    private static Dictionary<string, IReadOnlySet<string>?> BuildAllColumnsByAlias(BoundSelectQuery bound)
    {
        // The value type is honestly nullable: null means "decode all columns", exactly how
        // ScanRequiredColumns models it. Storing null! behind a non-nullable signature invites
        // an NRE in any consumer that trusts the type.
        Dictionary<string, IReadOnlySet<string>?> output = new(StringComparer.OrdinalIgnoreCase);

        foreach (BoundTableSource source in bound.Sources)
            output[source.Alias] = null;

        return output;
    }

    /// <summary>
    /// True when the scan must decode every column: there is no select list, or a <c>*</c> stands
    /// anywhere in it. A <c>*</c> beside other items (<c>SELECT name AS label, *</c>) expands to all
    /// columns just as a lone <c>*</c> does; pruning to the columns the other items name would hand
    /// the expansion undecoded cells, which surface as NULL. Only a top-level item counts — the
    /// <c>*</c> inside <c>COUNT(*)</c> is a function argument and reads no column.
    /// </summary>
    private static bool RequiresAllColumns(List<NodeAst>? projection)
    {
        if (projection is null)
            return true;

        foreach (NodeAst item in projection)
        {
            if (item.nodeType == NodeType.ExprAllFields)
                return true;
        }

        return false;
    }

    private static void CollectFromProjections(
        List<NodeAst>? projection,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (projection is null)
            return;

        foreach (NodeAst expression in projection)
            CollectFromExpression(expression, rowNames, required, ticket);
    }

    private static void CollectFromProjectionsForAlias(
        List<NodeAst>? projection,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (projection is null)
            return;

        foreach (NodeAst expression in projection)
            CollectFromExpressionForAlias(expression, rowNames, alias, required, ticket);
    }

    private static void CollectFromOrderBy(
        List<QueryOrderBy>? orderBy,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (orderBy is null)
            return;

        // A single-table ORDER BY column can be alias-qualified ("e.created_at"); single-table
        // scan rows are keyed by the bare column name, so store the bare form here. This matches
        // the sorter, which fetches the value by bare name when the qualified lookup misses —
        // without stripping, the sort column would never be decoded and the sort would fail.
        foreach (QueryOrderBy clause in orderBy)
        {
            // An expression key names no column of its own; the columns it needs are inside it.
            // Missing them here would narrow the projection past what the sort reads, and the
            // ordering expression would then evaluate against a column that was never decoded.
            if (clause.Expression is not null)
            {
                CollectFromExpression(clause.Expression, rowNames, required, ticket);
                continue;
            }

            if (ticket.GroupBy is { Count: > 0 } && IsOutputAlias(ticket.Projection, clause.ColumnName))
                continue;

            required.Add(GetBareColumnName(clause.ColumnName));
        }
    }

    /// <summary>
    /// True when <paramref name="name"/> is the output alias of a select-list item. The sort of a grouped
    /// query reads the grouped rows, and every table column behind such a name is already collected from the
    /// select list or from GROUP BY. Counting the alias as a table column would make the scan of an index
    /// that holds all the columns read each table row too.
    /// </summary>
    private static bool IsOutputAlias(List<NodeAst>? projection, string name)
    {
        if (projection is null)
            return false;

        foreach (NodeAst item in projection)
        {
            if (item.nodeType == NodeType.ExprAlias
                && string.Equals(item.rightAst?.yytext, name, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    private static void CollectFromOrderByForAlias(
        List<QueryOrderBy>? orderBy,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (orderBy is null)
            return;

        foreach (QueryOrderBy clause in orderBy)
        {
            if (clause.Expression is not null)
            {
                CollectFromExpressionForAlias(clause.Expression, rowNames, alias, required, ticket);
                continue;
            }

            if (TryResolveColumnForAlias(clause.ColumnName, rowNames, alias, out string columnName))
                required.Add(columnName);
        }
    }

    private static void CollectFromExpressionList(
        IReadOnlyList<NodeAst>? expressions,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (expressions is null)
            return;

        foreach (NodeAst expression in expressions)
            CollectFromExpression(expression, rowNames, required, ticket);
    }

    private static void CollectFromExpressionListForAlias(
        IReadOnlyList<NodeAst>? expressions,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (expressions is null)
            return;

        foreach (NodeAst expression in expressions)
            CollectFromExpressionForAlias(expression, rowNames, alias, required, ticket);
    }

    private static void CollectFromExpression(
        NodeAst? expression,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (expression is null)
            return;

        HashSet<string> identifiers = new(StringComparer.OrdinalIgnoreCase);
        QueryExpressionWalker.CollectColumnReferences(expression, identifiers);

        foreach (string identifier in identifiers)
            AddResolvedColumn(identifier, rowNames, required);

        CollectCorrelatedExistsOuterColumns(expression, ticket, rowNames, required, alias: null);
    }

    private static void CollectFromExpressionForAlias(
        NodeAst? expression,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required,
        QueryTicket ticket)
    {
        if (expression is null)
            return;

        HashSet<string> identifiers = new(StringComparer.OrdinalIgnoreCase);
        QueryExpressionWalker.CollectColumnReferences(expression, identifiers);

        foreach (string identifier in identifiers)
        {
            if (TryResolveColumnForAlias(identifier, rowNames, alias, out string columnName))
                required.Add(columnName);
        }

        CollectCorrelatedExistsOuterColumns(expression, ticket, rowNames, required, alias);
    }

    private static void CollectCorrelatedExistsOuterColumns(
        NodeAst expression,
        QueryTicket ticket,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        string? alias)
    {
        // Each correlated subquery node (an EXISTS marker, a scalar, an IN or a quantified comparison) reads
        // the outer columns its body names. The column walker does not enter a subquery, so they are added here.
        if (ticket.ExistsSubqueries?.TryGetOuterReferences(expression, out IReadOnlyList<string> outerReferences) == true)
        {
            if (alias is null)
                CollectOuterCorrelationColumns(outerReferences, rowNames, required);
            else
                CollectOuterCorrelationColumnsForAlias(outerReferences, rowNames!, alias, required);
        }

        // Every child slot: a correlated subquery can sit in a CASE's ELSE result (extendedOne) or a
        // BETWEEN bound, not only under a boolean connective.
        CollectCorrelatedExistsOuterColumnsOf(expression.leftAst, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.rightAst, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.extendedOne, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.extendedTwo, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.extendedThree, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.extendedFour, ticket, rowNames, required, alias);
        CollectCorrelatedExistsOuterColumnsOf(expression.extendedFive, ticket, rowNames, required, alias);
    }

    private static void CollectCorrelatedExistsOuterColumnsOf(
        NodeAst? child,
        QueryTicket ticket,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        string? alias)
    {
        // A nested SELECT is the body of a subquery, another scope.
        if (child is not null && child.nodeType != NodeType.Select)
            CollectCorrelatedExistsOuterColumns(child, ticket, rowNames, required, alias);
    }

    private static void CollectOuterCorrelationColumns(
        IReadOnlyList<string> outerReferences,
        QueryRowNameResolver? rowNames,
        HashSet<string> required)
    {
        // The prepared body lists the names that resolve to the outer query, bare names included.
        foreach (string reference in outerReferences)
            AddResolvedColumn(reference, rowNames, required);
    }

    private static void CollectOuterCorrelationColumnsForAlias(
        IReadOnlyList<string> outerReferences,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required)
    {
        foreach (string reference in outerReferences)
        {
            if (TryResolveColumnForAlias(reference, rowNames, alias, out string columnName))
                required.Add(columnName);
        }
    }

    private static void CollectFromExpressionForJoin(
        NodeAst onPredicate,
        QueryRowNameResolver rowNames,
        JoinSource joinSource,
        Dictionary<string, HashSet<string>> requiredByAlias)
    {
        HashSet<string> identifiers = new(StringComparer.OrdinalIgnoreCase);
        QueryExpressionWalker.CollectColumnReferences(onPredicate, identifiers);

        HashSet<string> leftAliases = ExistsSubqueryAnalyzer.CollectSourceAliases(joinSource.Left);
        HashSet<string> rightAliases = ExistsSubqueryAnalyzer.CollectSourceAliases(joinSource.Right);

        foreach (string identifier in identifiers)
        {
            if (TrySplitQualified(identifier, out string alias, out _))
            {
                if (leftAliases.Contains(alias) || rightAliases.Contains(alias))
                {
                    if (TryResolveColumnForAlias(identifier, rowNames, alias, out string columnName))
                        TryAddRequiredColumnForJoinAlias(requiredByAlias, alias, columnName);
                }

                continue;
            }

            foreach (string tableAlias in leftAliases.Concat(rightAliases))
            {
                if (TryResolveColumnForAlias(identifier, rowNames, tableAlias, out string columnName))
                    TryAddRequiredColumnForJoinAlias(requiredByAlias, tableAlias, columnName);
            }
        }
    }

    private static void TryAddRequiredColumnForJoinAlias(
        Dictionary<string, HashSet<string>> requiredByAlias,
        string alias,
        string columnName)
    {
        if (requiredByAlias.TryGetValue(alias, out HashSet<string>? required))
            required.Add(columnName);
    }

    private static void CollectFromHaving(QueryTicket ticket, HashSet<string> required)
    {
        if (ticket.Having is null)
            return;

        CollectFromPostAggregateExpression(
            ticket.Having,
            ticket,
            ticket.RowNameResolver,
            required,
            insideAggregate: false);
    }

    private static void CollectFromHavingForAlias(
        QueryTicket ticket,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required)
    {
        if (ticket.Having is null)
            return;

        CollectFromPostAggregateExpressionForAlias(
            ticket.Having,
            ticket,
            rowNames,
            alias,
            required,
            insideAggregate: false);
    }

    private static void CollectFromPostAggregateExpression(
        NodeAst expression,
        QueryTicket ticket,
        QueryRowNameResolver? rowNames,
        HashSet<string> required,
        bool insideAggregate)
    {
        switch (expression.nodeType)
        {
            case NodeType.Identifier:
                if (insideAggregate)
                {
                    AddResolvedColumn(expression.yytext!, rowNames, required);
                    return;
                }

                if (TryResolveHavingToExpression(expression, ticket, out NodeAst resolved))
                {
                    if (resolved.nodeType == NodeType.Identifier)
                    {
                        AddResolvedColumn(resolved.yytext!, rowNames, required);
                        return;
                    }

                    CollectFromPostAggregateExpression(
                        resolved,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate: false);
                }

                return;

            case NodeType.ExprAlias:
                CollectFromPostAggregateExpression(
                    expression.leftAst!,
                    ticket,
                    rowNames,
                    required,
                    insideAggregate);
                return;

            case NodeType.ExprFuncCall:
                if (QueryExpressionClassifier.IsAggregateProjection(expression))
                {
                    if (expression.rightAst is not null)
                    {
                        CollectFromPostAggregateExpression(
                            expression.rightAst,
                            ticket,
                            rowNames,
                            required,
                            insideAggregate: true);
                    }

                    return;
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprCast:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprArgumentList:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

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
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprBetween:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                if (expression.extendedOne is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.extendedOne,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                if (expression.extendedTwo is not null)
                {
                    CollectFromPostAggregateExpression(
                        expression.extendedTwo,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprCase:
                // Operand (simple CASE), the WHEN/THEN chain, and the ELSE result.
                if (expression.leftAst is not null)
                    CollectFromPostAggregateExpression(expression.leftAst, ticket, rowNames, required, insideAggregate);

                if (expression.rightAst is not null)
                    CollectFromPostAggregateExpression(expression.rightAst, ticket, rowNames, required, insideAggregate);

                if (expression.extendedOne is not null)
                    CollectFromPostAggregateExpression(expression.extendedOne, ticket, rowNames, required, insideAggregate);

                return;

            case NodeType.ExprCaseWhen:
            case NodeType.ExprCaseWhenList:
                if (expression.leftAst is not null)
                    CollectFromPostAggregateExpression(expression.leftAst, ticket, rowNames, required, insideAggregate);

                if (expression.rightAst is not null)
                    CollectFromPostAggregateExpression(expression.rightAst, ticket, rowNames, required, insideAggregate);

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
                {
                    CollectFromPostAggregateExpression(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.Integer:
            case NodeType.Float:
            case NodeType.String:
            case NodeType.Bool:
            case NodeType.Null:
            case NodeType.ObjectIdLiteral:
            case NodeType.Placeholder:
            case NodeType.ExprAllFields:
                return;
        }
    }

    private static void CollectFromPostAggregateExpressionForAlias(
        NodeAst expression,
        QueryTicket ticket,
        QueryRowNameResolver rowNames,
        string alias,
        HashSet<string> required,
        bool insideAggregate)
    {
        switch (expression.nodeType)
        {
            case NodeType.Identifier:
                if (insideAggregate)
                {
                    if (TryResolveColumnForAlias(expression.yytext!, rowNames, alias, out string columnName))
                        required.Add(columnName);

                    return;
                }

                if (TryResolveHavingToExpression(expression, ticket, out NodeAst resolved))
                {
                    if (resolved.nodeType == NodeType.Identifier)
                    {
                        if (TryResolveColumnForAlias(resolved.yytext!, rowNames, alias, out string columnName))
                            required.Add(columnName);

                        return;
                    }

                    CollectFromPostAggregateExpressionForAlias(
                        resolved,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate: false);
                }

                return;

            case NodeType.ExprAlias:
                CollectFromPostAggregateExpressionForAlias(
                    expression.leftAst!,
                    ticket,
                    rowNames,
                    alias,
                    required,
                    insideAggregate);
                return;

            case NodeType.ExprFuncCall:
                if (QueryExpressionClassifier.IsAggregateProjection(expression))
                {
                    if (expression.rightAst is not null)
                    {
                        CollectFromPostAggregateExpressionForAlias(
                            expression.rightAst,
                            ticket,
                            rowNames,
                            alias,
                            required,
                            insideAggregate: true);
                    }

                    return;
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprCast:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprArgumentList:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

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
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                if (expression.rightAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.rightAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprBetween:
                if (expression.leftAst is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                if (expression.extendedOne is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.extendedOne,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                if (expression.extendedTwo is not null)
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.extendedTwo,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.ExprCase:
                // Operand (simple CASE), the WHEN/THEN chain, and the ELSE result.
                if (expression.leftAst is not null)
                    CollectFromPostAggregateExpressionForAlias(expression.leftAst, ticket, rowNames, alias, required, insideAggregate);

                if (expression.rightAst is not null)
                    CollectFromPostAggregateExpressionForAlias(expression.rightAst, ticket, rowNames, alias, required, insideAggregate);

                if (expression.extendedOne is not null)
                    CollectFromPostAggregateExpressionForAlias(expression.extendedOne, ticket, rowNames, alias, required, insideAggregate);

                return;

            case NodeType.ExprCaseWhen:
            case NodeType.ExprCaseWhenList:
                if (expression.leftAst is not null)
                    CollectFromPostAggregateExpressionForAlias(expression.leftAst, ticket, rowNames, alias, required, insideAggregate);

                if (expression.rightAst is not null)
                    CollectFromPostAggregateExpressionForAlias(expression.rightAst, ticket, rowNames, alias, required, insideAggregate);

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
                {
                    CollectFromPostAggregateExpressionForAlias(
                        expression.leftAst,
                        ticket,
                        rowNames,
                        alias,
                        required,
                        insideAggregate);
                }

                return;

            case NodeType.Integer:
            case NodeType.Float:
            case NodeType.String:
            case NodeType.Bool:
            case NodeType.Null:
            case NodeType.ObjectIdLiteral:
            case NodeType.Placeholder:
            case NodeType.ExprAllFields:
                return;
        }
    }

    private static bool TryResolveHavingToExpression(NodeAst expression, QueryTicket ticket, out NodeAst resolved)
    {
        resolved = expression;

        if (ticket.Projection is null)
            return false;

        List<ProjectionItem> projectionItems = BuildProjectionItems(ticket);

        if (!QueryProjectionResolver.TryResolvePostAggregateOrderColumn(
            expression,
            projectionItems,
            ticket.GroupBy,
            out string columnName))
        {
            return false;
        }

        resolved = ResolveHavingExpressionAst(ticket, columnName);
        return true;
    }

    private static List<ProjectionItem> BuildProjectionItems(QueryTicket ticket)
    {
        List<ProjectionItem> items = new(ticket.Projection!.Count);

        for (int i = 0; i < ticket.Projection.Count; i++)
        {
            NodeAst expression = ticket.Projection[i];
            string? outputName = expression.nodeType switch
            {
                NodeType.ExprAlias => expression.rightAst?.yytext,
                NodeType.Identifier => expression.yytext,
                _ => null,
            };

            items.Add(new ProjectionItem(expression, outputName));
        }

        return items;
    }

    private static NodeAst ResolveHavingExpressionAst(QueryTicket ticket, string columnName)
    {
        if (ticket.GroupBy is { Count: > 0 })
        {
            for (int i = 0; i < ticket.GroupBy.Count; i++)
            {
                if (!string.Equals(
                    QueryProjectionResolver.GetGroupByOutputName(ticket.GroupBy[i], i),
                    columnName,
                    StringComparison.Ordinal))
                {
                    continue;
                }

                return ticket.GroupBy[i];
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

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Could not resolve HAVING expression for output name '{columnName}'");
    }

    private static void AddResolvedColumn(
        string identifier,
        QueryRowNameResolver? rowNames,
        HashSet<string> required)
    {
        if (rowNames is not null)
        {
            required.Add(GetBareColumnName(rowNames.ResolveRowLookupKey(identifier)));
            return;
        }

        required.Add(GetBareColumnName(identifier));
    }

    private static bool TryResolveColumnForAlias(
        string identifier,
        QueryRowNameResolver rowNames,
        string alias,
        out string columnName)
    {
        if (TrySplitQualified(identifier, out string identifierAlias, out string bareColumn))
        {
            // Aliases bind case-insensitively (QueryRowNameResolver accepts "R.year" for
            // alias "r"), so the required-column match must be case-insensitive too or the
            // column is silently dropped from the decode set.
            if (!string.Equals(identifierAlias, alias, StringComparison.OrdinalIgnoreCase))
            {
                columnName = "";
                return false;
            }

            columnName = bareColumn;
            return true;
        }

        try
        {
            string lookupKey = rowNames.ResolveRowLookupKey(identifier);

            if (!TrySplitQualified(lookupKey, out string resolvedAlias, out columnName))
            {
                columnName = lookupKey;
                return true;
            }

            if (!string.Equals(resolvedAlias, alias, StringComparison.OrdinalIgnoreCase))
                return false;

            return true;
        }
        catch (CamusDBException)
        {
            columnName = "";
            return false;
        }
    }

    private static bool TrySplitQualified(string identifier, out string alias, out string columnName)
    {
        int dotIndex = identifier.LastIndexOf('.');

        if (dotIndex <= 0 || dotIndex >= identifier.Length - 1)
        {
            alias = "";
            columnName = identifier;
            return false;
        }

        alias = identifier[..dotIndex];
        columnName = identifier[(dotIndex + 1)..];
        return true;
    }

    private static string GetBareColumnName(string identifier)
    {
        int dotIndex = identifier.LastIndexOf('.');
        return dotIndex >= 0 ? identifier[(dotIndex + 1)..] : identifier;
    }
}
