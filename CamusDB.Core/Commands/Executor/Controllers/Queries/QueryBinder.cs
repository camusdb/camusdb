
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Binds a logical <see cref="SelectQuery"/> to catalog objects and validates column references.
/// Opens all table sources (including both sides of inner joins) in left-to-right order for
/// deterministic nested-loop execution.
/// </summary>
internal sealed class QueryBinder
{
    private readonly TableOpener tableOpener;

    private readonly SelectQueryCreator selectQueryCreator = new();

    /// <summary>
    /// Resolves a view owner (name plus immutable id) to the principal its body runs as, or null when
    /// that owner can no longer be established. Null on an engine built without authentication.
    /// </summary>
    private readonly Func<string, string, Task<Principal?>>? resolveOwner;

    public QueryBinder(TableOpener tableOpener, Func<string, string, Task<Principal?>>? resolveOwner = null)
    {
        this.tableOpener = tableOpener;
        this.resolveOwner = resolveOwner;
    }

    /// <summary>
    /// Binds the query's sources to catalog objects and validates every column reference, for the
    /// schema of the query only: a SELECT nested in the source tree binds through this binder alone,
    /// with its subquery nodes left in place, so the result must not run. Every executed statement
    /// binds through <see cref="BindAsync(DatabaseDescriptor, SelectQuery, NestedSelectBinder?)"/>.
    /// <para><b>Parameter independence (audited):</b> the result is a function of the query and the
    /// catalog only. Nothing here reads a parameter value or transaction state, so a binding is
    /// reusable across executions with different parameters — which the bound-query cache does for
    /// single-table statements, guarded by the source table's schema stamp. Two caveats the cache
    /// must respect (and does, by excluding derived sources): binding a derived source consults the
    /// ambient <see cref="AuthorizationContext"/> to run a view body as its owner, and table opens
    /// enforce the caller's privileges — the latter stays per-execution because a cache hit re-opens
    /// the table through the same chokepoint. A change that makes the single-table path read
    /// per-execution state must also make that shape ineligible for the cache.</para>
    /// </summary>
    public Task<BoundSelectQuery> BindAsync(DatabaseDescriptor database, SelectQuery query) =>
        BindAsync(database, query, nested: null);

    /// <summary>
    /// Binds the query as the overload above does, and binds every SELECT nested in its source tree
    /// — the inner query of a derived table, each operand of a set operation — through
    /// <paramref name="nested"/> when one is given, so those SELECTs resolve their own subqueries and
    /// can run. With a nested binder the result is no longer parameter independent: the nested
    /// subquery stages read storage and parameter values. The bound-query cache is unaffected, since
    /// it already excludes every shape that has a derived source.
    /// </summary>
    public async Task<BoundSelectQuery> BindAsync(DatabaseDescriptor database, SelectQuery query, NestedSelectBinder? nested)
    {
        List<BoundTableSource> sources = [];
        List<BoundDerivedTableSource> derivedSources = [];

        // Case-insensitive: aliases resolve case-insensitively downstream, so "t a JOIN u A"
        // is a genuine duplicate and must be rejected here with a clear error.
        HashSet<string> aliases = new(StringComparer.OrdinalIgnoreCase);

        await CollectBoundSourcesAsync(database, query.Source, sources, derivedSources, aliases, nested).ConfigureAwait(false);

        QueryRowNameResolver rowNames = new(sources, derivedSources);
        QuerySource source = BindJoinPredicates(query.Source, sources, derivedSources, rowNames);
        RefuseAggregateOverWorkTable(query, derivedSources);

        ValidateQuery(query, rowNames, ResolveOrderByPositions(new BoundSelectQuery(query, sources, rowNames, derivedSources)));

        BoundSelectQuery bound = new(QualifyJoinFilter(query, source, rowNames), sources, rowNames, derivedSources);

        // The statement checks run here, before any row is read, so an unknown function, a known type
        // mismatch, a non-boolean condition, or a CASE, COALESCE, IFNULL or IF with no common type fails
        // the statement over an empty table and under LIMIT 0 too.
        ConditionalResultTypes.CheckQuery(bound);

        return bound;
    }

    /// <summary>
    /// Binds a subquery shell for correlated EXISTS execution. Inner WHERE may reference outer
    /// columns and is validated separately by the caller. A SELECT nested in the shell's source tree
    /// binds through <paramref name="nested"/>, as in the main overload.
    /// </summary>
    internal async Task<BoundSelectQuery> BindSubqueryAsync(
        DatabaseDescriptor database,
        SelectQuery query,
        NestedSelectBinder? nested)
    {
        List<BoundTableSource> sources = [];
        List<BoundDerivedTableSource> derivedSources = [];
        HashSet<string> aliases = new(StringComparer.OrdinalIgnoreCase);

        await CollectBoundSourcesAsync(database, query.Source, sources, derivedSources, aliases, nested).ConfigureAwait(false);

        QueryRowNameResolver rowNames = new(sources, derivedSources);

        // The WHERE stays as written: the caller evaluates the WHERE of the body it holds, with a
        // resolver that also reads the outer query.
        QuerySource source = BindJoinPredicates(query.Source, sources, derivedSources, rowNames);

        if (!ReferenceEquals(source, query.Source))
            query = query with { Source = source };

        QueryLimiter.RefuseNegativeLiteral(query);

        foreach (ProjectionItem projection in query.Projections)
            ValidateExpression(projection.Expression, rowNames);

        if (query.GroupBy is not null)
        {
            foreach (NodeAst groupExpr in query.GroupBy)
            {
                // A group key is matched to the select list by its shape, and the subquery rewrite
                // does not visit it, so a subquery there would reach the evaluator unresolved.
                if (QueryTicketAdapter.ContainsSubquery(groupExpr))
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "GROUP BY does not support subqueries");

                ValidateNoAggregateInPreAggregateScope(groupExpr, "GROUP BY");
                ValidateExpression(groupExpr, rowNames);
            }
        }

        RequireKnownFunctions(query);

        BoundSelectQuery bound = new(query, sources, rowNames, derivedSources);

        ValidateOrderBy(query, rowNames, ResolveOrderByPositions(bound));
        ValidateProjectionAndGrouping(query);

        ConditionalResultTypes.CheckQuery(bound);

        return bound;
    }

    /// <summary>
    /// The names that <paramref name="source"/> declares, for <see cref="SubqueryScopeAnalyzer"/>. The
    /// sources bind for their schema only, as a view definition does: a table opens and a derived
    /// table binds with no nested binder, so nothing runs and no row is read.
    ///
    /// <para>A derived table inside a subquery can read the query around the subquery, which this bind
    /// does not have, so its bind alone can fail with an unknown alias. Then its names come from its select
    /// list (<see cref="DeclaredNamesAsync"/>). The bind of the subquery itself checks it later, with the
    /// outer names in scope.</para>
    ///
    /// <para>A function in FROM declares the column names of its call, and binds nothing here: its names do
    /// not depend on its arguments, and an argument can name the query around the subquery, which a bind of
    /// the call alone would refuse as an unknown column.</para>
    /// </summary>
    internal async Task<NameScope> BindNameScopeAsync(DatabaseDescriptor database, QuerySource source)
    {
        List<BoundTableSource> sources = [];
        List<BoundDerivedTableSource> derivedSources = [];
        HashSet<string> aliases = new(StringComparer.OrdinalIgnoreCase);
        List<(string Alias, IReadOnlyCollection<string> Columns)> declared = [];

        Stack<QuerySource> pending = new();
        pending.Push(source);

        while (pending.TryPop(out QuerySource? current))
        {
            if (current is JoinSource join)
            {
                pending.Push(join.Right);
                pending.Push(join.Left);
                continue;
            }

            if (current is DerivedTableSource { Function: { } call } function)
            {
                declared.Add((function.Alias, call.ColumnNames));
                continue;
            }

            if (current is not DerivedTableSource { Function: null } derived)
            {
                await CollectBoundSourcesAsync(database, current, sources, derivedSources, aliases, nested: null).ConfigureAwait(false);
                continue;
            }

            try
            {
                await CollectBoundSourcesAsync(database, derived, sources, derivedSources, aliases, nested: null).ConfigureAwait(false);
            }
            catch (CamusDBException)
            {
                // A work table whose non-recursive term reads the query around the subquery cannot bind
                // alone either. Its names are the CTE's column list and the names of that term.
                IReadOnlyCollection<string> names = derived.WorkTable is { } workTable
                    ? await WorkTableDeclaredNamesAsync(database, workTable.Table).ConfigureAwait(false)
                    : await DeclaredNamesAsync(database, derived.Query).ConfigureAwait(false);

                declared.Add((derived.Alias, names));
            }
        }

        return new NameScope(sources, derivedSources, declared);
    }

    /// <summary>
    /// The output names of <paramref name="query"/>, read from its select list: an alias, or the column part of
    /// a name, and for a <c>*</c> every column that its FROM declares. A set operation takes the names of its
    /// first operand. An expression with no alias has no name that a statement can write.
    ///
    /// <para>Used only where the query cannot bind alone. The names can be more than the query gives (a
    /// <c>t.*</c> adds the columns of every source), never fewer: a name that the subquery has must not be read
    /// as a name of the outer query, because that would give another answer. A name too many in the scope only
    /// makes a mistake fail as an unknown column.</para>
    /// </summary>
    private async Task<IReadOnlyCollection<string>> DeclaredNamesAsync(DatabaseDescriptor database, SelectQuery query)
    {
        while (query.Source is SetOperationSource setOperation)
            query = setOperation.Left;

        HashSet<string> names = new(StringComparer.OrdinalIgnoreCase);

        foreach (ProjectionItem item in query.Projections)
        {
            if (QueryExpressionClassifier.UnwrapAlias(item.Expression).nodeType == NodeType.ExprAllFields)
            {
                NameScope inner = await BindNameScopeAsync(database, query.Source).ConfigureAwait(false);
                names.UnionWith(inner.ColumnNames);
                continue;
            }

            if (item.OutputName is { } name)
                names.Add(name[(name.LastIndexOf('.') + 1)..]);
        }

        return names;
    }

    /// <summary>
    /// The names of a work table that cannot bind alone: the CTE's column list and the names that the
    /// select list of the non-recursive term declares. The list renames only the first columns, so both
    /// sets are in; a name too many only makes a mistake fail as an unknown column (see
    /// <see cref="DeclaredNamesAsync"/>).
    /// </summary>
    private async Task<IReadOnlyCollection<string>> WorkTableDeclaredNamesAsync(DatabaseDescriptor database, RecursiveWorkTable workTable)
    {
        HashSet<string> names = new(StringComparer.OrdinalIgnoreCase);

        if (workTable.ColumnAliases is { } aliases)
            names.UnionWith(aliases);

        if (workTable.NonRecursiveTerm is { } nonRecursiveTerm)
            names.UnionWith(await DeclaredNamesAsync(database, nonRecursiveTerm).ConfigureAwait(false));

        return names;
    }

    /// <summary>
    /// Binds <paramref name="source"/> for its schema, as <see cref="BindNameScopeAsync"/> does, and returns
    /// the bound sources. Used for the target table of an UPDATE or DELETE, which is the outer query of a
    /// correlated EXISTS in its WHERE.
    /// </summary>
    internal async Task<(IReadOnlyList<BoundTableSource> Sources, IReadOnlyList<BoundDerivedTableSource> DerivedSources)> BindSourcesAsync(
        DatabaseDescriptor database,
        QuerySource source)
    {
        List<BoundTableSource> sources = [];
        List<BoundDerivedTableSource> derivedSources = [];
        HashSet<string> aliases = new(StringComparer.OrdinalIgnoreCase);

        await CollectBoundSourcesAsync(database, source, sources, derivedSources, aliases, nested: null).ConfigureAwait(false);

        return (sources, derivedSources);
    }

    /// <summary>
    /// Finds the statement mistakes in the output of an EXISTS body whose output
    /// <see cref="ExistsBody"/> discards. The same checks run as for any SELECT, except that a select
    /// list needs only grouped columns, not the exact group key: PostgreSQL accepts
    /// <c>EXISTS (SELECT v + 1 FROM r GROUP BY v)</c>.
    ///
    /// <para>This reads no row and evaluates nothing, and a subquery in the output does not run. That is
    /// why it binds with no nested binder, as CREATE VIEW does, and walks the subqueries itself.</para>
    /// </summary>
    /// <param name="query">The body as the statement wrote it.</param>
    /// <param name="outerSources">The sources of the outer query, which a correlated body can read.</param>
    /// <param name="outerDerivedSources">The derived tables of the outer query.</param>
    internal async Task CheckDiscardedOutputAsync(
        DatabaseDescriptor database,
        SelectQuery query,
        IReadOnlyList<BoundTableSource> outerSources,
        IReadOnlyList<BoundDerivedTableSource> outerDerivedSources)
    {
        List<BoundTableSource> sources = [];
        List<BoundDerivedTableSource> derivedSources = [];
        HashSet<string> aliases = new(StringComparer.OrdinalIgnoreCase);

        await CollectBoundSourcesAsync(database, query.Source, sources, derivedSources, aliases, nested: null).ConfigureAwait(false);

        // A * reads the sources of the body only, so its positions resolve before the outer sources join.
        IReadOnlyList<OrderByItem>? orderBy = ResolveOrderByPositions(
            new BoundSelectQuery(query, [.. sources], new QueryRowNameResolver(sources, derivedSources), [.. derivedSources]));

        int nestedSourceCount = sources.Count;
        int nestedDerivedCount = derivedSources.Count;

        sources.AddRange(outerSources);
        derivedSources.AddRange(outerDerivedSources);

        // An uncorrelated body has no outer source here, so it reads its own row keys as usual.
        QueryRowNameResolver rowNames = outerSources.Count + outerDerivedSources.Count == 0
            ? new QueryRowNameResolver(sources, derivedSources)
            : new QueryRowNameResolver(sources, derivedSources, nestedSourceCount, nestedDerivedCount);

        ValidateQuery(query, rowNames, orderBy, outputIsDiscarded: true);
        ConditionalResultTypes.CheckQuery(new BoundSelectQuery(query, sources, rowNames, derivedSources));

        await CheckSubqueriesOfOutputAsync(database, query).ConfigureAwait(false);
    }

    /// <summary>
    /// Binds each subquery in the output of <paramref name="query"/>. The subquery rewrite would run them,
    /// so without this walk a discarded subquery could hold an unknown column with no error.
    /// </summary>
    private async Task CheckSubqueriesOfOutputAsync(DatabaseDescriptor database, SelectQuery query)
    {
        foreach (ProjectionItem projection in query.Projections)
            await CheckSubqueriesAsync(database, projection.Expression).ConfigureAwait(false);

        if (query.OrderBy is not null)
            foreach (OrderByItem item in query.OrderBy)
                await CheckSubqueriesAsync(database, item.Expression).ConfigureAwait(false);
    }

    private async Task CheckSubqueriesAsync(DatabaseDescriptor database, NodeAst expression)
    {
        // An async frame is large, and subqueries can nest. See StatementDepthGuard.HasStackHeadroom.
        if (!StatementDepthGuard.HasStackHeadroom())
        {
            await Task.Run(() => CheckSubqueriesAsync(database, expression)).ConfigureAwait(false);
            return;
        }

        Stack<NodeAst> pending = new();
        pending.Push(expression);

        while (pending.TryPop(out NodeAst? node))
        {
            if (node.nodeType == NodeType.Select)
            {
                SelectQuery subquery = selectQueryCreator.CreateSelectQuery(node);
                await BindAsync(database, subquery, nested: null).ConfigureAwait(false);
                await CheckSubqueriesOfOutputAsync(database, subquery).ConfigureAwait(false);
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
    }

    /// <summary>
    /// The grouping rule of a discarded select list: every column it reads must be grouped, or the whole
    /// expression must be a group key.
    /// </summary>
    private static void ValidateDiscardedGrouping(SelectQuery query, QueryRowNameResolver rowNames)
    {
        if (query.GroupBy is not { Count: > 0 } groupBy)
            return;

        foreach (ProjectionItem projection in query.Projections)
        {
            NodeAst expression = QueryExpressionClassifier.UnwrapAlias(projection.Expression);

            if (expression.nodeType == NodeType.ExprAllFields)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Non-aggregate projection must appear in GROUP BY");

            if (IsExpressionListedInGroupBy(expression, groupBy))
                continue;

            List<NodeAst> columns = [];
            QueryExpressionClassifier.CollectNonAggregateColumnRefs(expression, columns);

            foreach (NodeAst column in columns)
            {
                if (!IsColumnGrouped(column, groupBy, rowNames))
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Column '{column.yytext}' must appear in the GROUP BY clause or be used in an aggregate function");
                }
            }
        }
    }

    /// <summary>Compares resolved names, because <c>v</c> and <c>r.v</c> can be one column.</summary>
    private static bool IsColumnGrouped(NodeAst column, IReadOnlyList<NodeAst> groupBy, QueryRowNameResolver rowNames)
    {
        string key = rowNames.ResolveRowLookupKey(column.yytext!);

        foreach (NodeAst groupExpression in groupBy)
        {
            if (groupExpression.nodeType == NodeType.Identifier
                && string.Equals(rowNames.ResolveRowLookupKey(groupExpression.yytext!), key, StringComparison.OrdinalIgnoreCase))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Opens the relation <paramref name="tableName"/> for a read, with the rights of the principal in scope.
    /// Every read opens its sources here: a top-level source, a join side, a subquery and a semi join. The
    /// check for a materialized view that holds no rows yet is here and not in the table open, because
    /// <c>DESCRIBE</c>, <c>CREATE INDEX</c> and <c>ANALYZE</c> open such a view too and may.
    /// </summary>
    internal async ValueTask<TableDescriptor> OpenForReadAsync(DatabaseDescriptor database, string tableName)
    {
        TableDescriptor table = await tableOpener.Open(database, tableName).ConfigureAwait(false);

        MaterializedViewAccessGuard.RequireReadable(table);

        return table;
    }

    private async Task CollectBoundSourcesAsync(
        DatabaseDescriptor database,
        QuerySource source,
        List<BoundTableSource> sources,
        List<BoundDerivedTableSource> derivedSources,
        HashSet<string> aliases,
        NestedSelectBinder? nested)
    {
        switch (source)
        {
            case TableSource tableSource:
            {
                string alias = tableSource.Alias ?? tableSource.TableName;

                if (!aliases.Add(alias))
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Duplicate alias '{alias}'");
                }

                TableDescriptor table = await OpenForReadAsync(database, tableSource.TableName).ConfigureAwait(false);

                sources.Add(new BoundTableSource(tableSource, table, alias));
                return;
            }

            case DerivedTableSource derivedSource:
            {
                if (!aliases.Add(derivedSource.Alias))
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        $"Duplicate alias '{derivedSource.Alias}'");
                }

                // An expanded view is checked against the principal in scope before its body binds.
                // At the top of a statement that is the caller, already checked at expansion. Inside
                // another view's body it is that view's owner — which is the check that matters: the
                // inner view is read on the owner's behalf, so a grant revoked from the owner after the
                // outer view was created must stop the read, as it does in PostgreSQL.
                if (derivedSource.ViewId is { } viewId)
                    ViewAuthorization.RequireReadOnBehalfOfScope(
                        database, derivedSource.ViewName ?? derivedSource.Alias, viewId);

                // A LATERAL derived table after other FROM items can read them. The items to its left are
                // the sources bound so far, because a join binds its left side first.
                if (derivedSource.LateralBody is { } lateralBody
                    && (sources.Count > 0 || derivedSources.Count > 0)
                    && await TryBindLateralAsync(database, derivedSource, lateralBody, sources, derivedSources, nested).ConfigureAwait(false) is { } lateral)
                {
                    derivedSources.Add(lateral);
                    return;
                }

                // The work table of a recursive CTE has no inner query to bind: its columns are the
                // columns of the CTE, and it opens no table, so there is nothing to authorize.
                if (derivedSource.WorkTable is { } workTableSource)
                {
                    RecursiveWorkTable workTable = workTableSource.Table;

                    if (workTable.Columns is null)
                        await BindWorkTableForSchemaAsync(database, workTable).ConfigureAwait(false);

                    derivedSources.Add(new BoundDerivedTableSource(
                        derivedSource,
                        derivedSource.Alias,
                        workTable.Columns!,
                        new BoundSelectQuery(derivedSource.Query, [], new QueryRowNameResolver([])))
                    {
                        InnerRowKeys = workTable.RowKeys,
                    });
                    return;
                }

                // A function in FROM has no inner query to bind: its columns and types come from the
                // function, and it opens no table, so there is nothing to authorize.
                if (derivedSource.Function is { } call)
                {
                    TableFunction function = TableFunctionRegistry.Resolve(call.FunctionName, call.Arguments.Count);

                    // The arguments run only when the source is read, and a LIMIT 0 reads nothing.
                    foreach (NodeAst argument in call.Arguments)
                    {
                        // A name that the LATERAL bind around the call did not replace with a left value
                        // names no column that the call can read.
                        if (FirstColumnName(argument) is { } unknown)
                        {
                            throw new CamusDBException(
                                CamusDBErrorCodes.UnknownColumn,
                                $"Unknown column '{unknown}' in an argument of {call.FunctionName} in FROM");
                        }

                        ConditionalResultTypes.Check(argument, lookup: null, recorder: null, allowAggregates: false);
                    }

                    List<DerivedColumnSchema> functionColumns = new(call.ColumnNames.Count);
                    if (function.OutputColumns is { } outputs)
                    {
                        for (int i = 0; i < outputs.Count; i++)
                            functionColumns.Add(new DerivedColumnSchema(call.ColumnNames[i], outputs[i].Type));
                    }
                    else
                    {
                        // The argument types pick the variant, and so the column type: generate_series is
                        // an int64 series, or a datetime series when an argument is a datetime, a date or
                        // an interval. The leaf scan finds the variant again from this column type.
                        TableFunction variant = TableFunctionEvaluation.ForStaticArgumentTypes(function, call);
                        functionColumns.Add(new DerivedColumnSchema(call.ColumnNames[0], variant.OutputType) { ElementType = variant.OutputElementType });
                    }

                    derivedSources.Add(new BoundDerivedTableSource(
                        derivedSource,
                        derivedSource.Alias,
                        functionColumns,
                        new BoundSelectQuery(derivedSource.Query, [], new QueryRowNameResolver([]))));
                    return;
                }

                // A set operation has no inner query to bind either: its two operands are bound
                // instead, each one as a complete query of its own, so each one opens its own tables
                // and so needs SELECT on them. The shell around them has no sources.
                if (derivedSource.SetOperation is { } setOperation)
                {
                    BoundSetOperation bound = await BindSetOperationAsync(database, setOperation, nested).ConfigureAwait(false);

                    (string InnerKey, string RowKey)[]? setRowKeys = null;
                    IReadOnlyList<DerivedColumnSchema> setColumns = derivedSource.ColumnAliases is { } setAliases
                        ? DerivedTableSchemaBuilder.WithColumnAliases(bound.Columns, setAliases, derivedSource.Alias, ref setRowKeys)
                        : bound.Columns;

                    derivedSources.Add(new BoundDerivedTableSource(
                        derivedSource,
                        derivedSource.Alias,
                        setColumns,
                        new BoundSelectQuery(derivedSource.Query, [], new QueryRowNameResolver([])))
                    {
                        SetOperation = bound,
                        InnerRowKeys = setRowKeys,
                    });
                    return;
                }

                // An expanded view's body binds as its OWNER, not as the caller. That is what a view
                // is for: the caller was already checked on the view itself, and the tables underneath
                // it are checked against whoever created it — so a view can expose a slice of a table
                // the caller has no access to, and nothing else.
                //
                // The swap is scoped to this subtree rather than to the statement, which is the part
                // that has to be right. A query may name the same table both through a view and
                // directly; only the reference that came through the view runs with the owner's
                // rights, and the direct one is still checked against the caller.
                // Two steps, and the split is load-bearing. Resolving the owner is asynchronous, but an
                // AsyncLocal written *inside* an async method is invisible to its caller — the same trap
                // the request entry points document. So the lookup happens in an awaited call and the
                // scope is entered by a synchronous constructor here, where the write does flow into the
                // BindAsync below.
                Principal? owner = await ResolveOwnerAsync(derivedSource.OwnerName, derivedSource.OwnerId, derivedSource.Alias).ConfigureAwait(false);

                using OwnerScope _ = new(owner);

                // The functions that a view body calls are the owner's too, as its tables are. A derived table
                // the user wrote has no body here: its calls are in the statement, which was checked.
                Auth.RoutineAuthorization.RequireCalls(database, derivedSource.ViewBody);

                // The whole inner bind runs inside the scope, the subquery stages included: an IN or
                // EXISTS in a view body reads its table as the view's owner, like the body's FROM.
                (BoundSelectQuery innerBound, SubqueryBindProducts innerSubqueries) =
                    await BindNestedAsync(database, derivedSource.Query, nested).ConfigureAwait(false);

                // The columns come from the bound query, which the derived-table executor runs: there the
                // pipeline folded each uncorrelated subquery into its value, or into a NULL that keeps the
                // subquery's column type. The query as written still holds the subquery node, which has
                // no type, so its column fell back to String and a CTAS refused the Int64 value.
                IReadOnlyList<DerivedColumnSchema> columns = DerivedTableSchemaBuilder.WithPlainRowKeys(
                    DerivedTableSchemaBuilder.Build(innerBound.Query, innerBound),
                    out (string InnerKey, string RowKey)[]? innerRowKeys);

                // A windowed SELECT's derived table also holds one result column per window call,
                // which the window operator adds to each row after the inner query ran.
                if (derivedSource.Windows is { } windows)
                    columns = WindowResultSchema.Build(columns, windows);

                if (derivedSource.ColumnAliases is { } columnAliases)
                    columns = DerivedTableSchemaBuilder.WithColumnAliases(columns, columnAliases, derivedSource.Alias, ref innerRowKeys);

                derivedSources.Add(new BoundDerivedTableSource(
                    derivedSource,
                    derivedSource.Alias,
                    columns,
                    innerBound)
                {
                    InnerSubqueries = innerSubqueries,
                    InnerRowKeys = innerRowKeys,
                });
                return;
            }

            case JoinSource joinSource:
                await CollectBoundSourcesAsync(database, joinSource.Left, sources, derivedSources, aliases, nested)
                    .ConfigureAwait(false);
                await CollectBoundSourcesAsync(database, joinSource.Right, sources, derivedSources, aliases, nested)
                    .ConfigureAwait(false);
                return;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Unsupported query source: {source.GetType().Name}");
        }
    }

    /// <summary>
    /// The first name of a column in the argument <paramref name="argument"/> of a function in FROM, or null. A
    /// function call keeps its own name in <c>leftAst</c> and a cast keeps its type in <c>rightAst</c>, and a
    /// subquery argument was refused when the query was created.
    /// </summary>
    private static string? FirstColumnName(NodeAst argument)
    {
        Stack<NodeAst> pending = new();
        pending.Push(argument);

        while (pending.TryPop(out NodeAst? node))
        {
            switch (node.nodeType)
            {
                case NodeType.Identifier:
                    return node.yytext;

                case NodeType.ExprFuncCall:
                    if (node.rightAst is not null)
                        pending.Push(node.rightAst);
                    continue;

                case NodeType.ExprCast:
                    if (node.leftAst is not null)
                        pending.Push(node.leftAst);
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

        return null;
    }

    /// <summary>
    /// Binds a <c>LATERAL</c> derived table whose SELECT names a column of the <c>FROM</c> items to its left
    /// (<paramref name="leftTables"/> and <paramref name="leftDerived"/>), or returns null when it names none:
    /// such a derived table binds and runs as a plain one.
    ///
    /// <para>The SELECT becomes a correlated body (<see cref="CorrelatedSubqueryBody"/>): each left name is a
    /// hidden placeholder with the type of its column, and the body runs once for each left row. Names
    /// resolve as in a subquery: first inside the SELECT, then to the left items. Through
    /// <paramref name="nested"/> the body is prepared to run. Without one (a view definition under check)
    /// it binds for its schema only, and the source must not run.</para>
    /// </summary>
    private async Task<BoundDerivedTableSource?> TryBindLateralAsync(
        DatabaseDescriptor database,
        DerivedTableSource derivedSource,
        NodeAst lateralBody,
        List<BoundTableSource> leftTables,
        List<BoundDerivedTableSource> leftDerived,
        NestedSelectBinder? nested)
    {
        // Copies: the lists grow as the binder goes on to the items on the right.
        IReadOnlyList<BoundTableSource> outerTables = [.. leftTables];
        IReadOnlyList<BoundDerivedTableSource> outerDerived = [.. leftDerived];

        IReadOnlyList<NodeAst> outerReferences = await new SubqueryScopeAnalyzer(this)
            .FindOuterReferencesAsync(database, lateralBody, OuterNameScope.Of(outerTables, outerDerived))
            .ConfigureAwait(false);

        if (outerReferences.Count == 0)
            return null;

        CorrelatedSubqueryBody? body = null;
        BoundSelectQuery bodyBound;

        if (nested is { } binder)
        {
            body = await binder
                .PrepareLateralAsync(database, lateralBody, derivedSource.Query, outerReferences, outerTables, outerDerived)
                .ConfigureAwait(false);

            bodyBound = body.Checked;
        }
        else
        {
            CorrelatedSubqueryBody.Substitution substitution = CorrelatedSubqueryBody.Substitute(
                lateralBody, derivedSource.Query, outerReferences, outerTables, outerDerived);

            bodyBound = await BindAsync(database, new SelectQueryCreator().CreateSelectQuery(substitution.Select), nested: null)
                .ConfigureAwait(false);
        }

        IReadOnlyList<DerivedColumnSchema> columns = DerivedTableSchemaBuilder.WithPlainRowKeys(
            DerivedTableSchemaBuilder.Build(bodyBound.Query, bodyBound),
            out (string InnerKey, string RowKey)[]? innerRowKeys);

        if (derivedSource.ColumnAliases is { } columnAliases)
            columns = DerivedTableSchemaBuilder.WithColumnAliases(columns, columnAliases, derivedSource.Alias, ref innerRowKeys);

        // A body that only names expressions of the left row, or a VALUES list of them, is evaluated for each
        // left row, with no run of the body and no kept results of the body.
        LateralExpressionBody? expressions = body is null || nested is not { } expressionBinder
            ? null
            : await LateralExpressionBody.TryCreateAsync(body, columns, expressionBinder, database).ConfigureAwait(false);

        return new BoundDerivedTableSource(derivedSource, derivedSource.Alias, columns, bodyBound)
        {
            InnerRowKeys = innerRowKeys,
            Lateral = body,
            LateralResults = expressions is null && body is { ResultsCanBeKept: true }
                ? new CorrelatedResultCache<QueryResultRow[]>(body.Outer)
                : null,
            LateralExpressions = expressions,
        };
    }

    /// <summary>
    /// Binds a SELECT met inside a source tree. Through <paramref name="nested"/> it runs the whole
    /// bind pipeline, so its subqueries are resolved and the products its ticket needs come back with
    /// it. Without one it binds for its schema only, and the products are default.
    /// </summary>
    private async Task<(BoundSelectQuery Bound, SubqueryBindProducts Subqueries)> BindNestedAsync(
        DatabaseDescriptor database,
        SelectQuery query,
        NestedSelectBinder? nested)
    {
        if (nested is { } binder)
        {
            SelectBindResult result = await binder.BindAsync(database, query).ConfigureAwait(false);
            return (result.Bound, result.Subqueries);
        }

        return (await BindAsync(database, query, nested: null).ConfigureAwait(false), default);
    }

    /// <summary>
    /// Binds both operands of a set operation and resolves its output columns
    /// (<see cref="SetOperationSchema"/>). The operands bind in the authorization scope that is
    /// current here: the caller's for a set operation the statement writes, the view owner's for
    /// one that is a view's body, because the derived-table case above enters that scope before it
    /// binds the body. An operand that is itself an expanded view swaps to that view's owner for its
    /// own subtree only, exactly as it would in a plain FROM.
    /// </summary>
    private async Task<BoundSetOperation> BindSetOperationAsync(
        DatabaseDescriptor database,
        SetOperationSource setOperation,
        NestedSelectBinder? nested)
    {
        (BoundSelectQuery left, SubqueryBindProducts leftSubqueries) =
            await BindNestedAsync(database, setOperation.Left, nested).ConfigureAwait(false);

        // The columns come from each bound operand, as for a derived table above: there each
        // uncorrelated subquery is folded into its value, or into a NULL that keeps its column type.
        IReadOnlyList<DerivedColumnSchema> leftColumns = DerivedTableSchemaBuilder.Build(left.Query, left);

        // The recursive term reads the work table, whose columns come from the non-recursive term, so
        // they are set before the recursive term binds.
        IReadOnlyList<DerivedColumnSchema>? recursiveColumns = setOperation.WorkTable is { } workTable
            ? SetWorkTableColumns(workTable, left, leftColumns)
            : null;

        (BoundSelectQuery right, SubqueryBindProducts rightSubqueries) =
            await BindNestedAsync(database, setOperation.Right, nested).ConfigureAwait(false);

        IReadOnlyList<DerivedColumnSchema> rightColumns = DerivedTableSchemaBuilder.Build(right.Query, right);

        (IReadOnlyList<DerivedColumnSchema> columns, IReadOnlyList<bool> untyped) =
            SetOperationSchema.Resolve(setOperation, left, leftColumns, right, rightColumns);

        if (recursiveColumns is not null)
            SetOperationSchema.CheckRecursiveTypes(setOperation.WorkTable!.Name, recursiveColumns, columns);

        return new BoundSetOperation(setOperation, left, right, leftColumns, rightColumns, columns, untyped)
        {
            LeftSubqueries = leftSubqueries,
            RightSubqueries = rightSubqueries,
        };
    }

    /// <summary>
    /// Sets the columns of <paramref name="workTable"/> from its bound non-recursive term and returns them
    /// before the CTE's column-alias list. The kept rows are the UNION's output rows, keyed by the
    /// non-recursive term's keys; the work table reads them under plain keys with the alias names, as a
    /// derived table reads its inner rows (<see cref="BoundDerivedTableSource.InnerRowKeys"/>).
    /// </summary>
    private static IReadOnlyList<DerivedColumnSchema> SetWorkTableColumns(
        RecursiveWorkTable workTable,
        BoundSelectQuery nonRecursiveTerm,
        IReadOnlyList<DerivedColumnSchema> nonRecursiveColumns)
    {
        IReadOnlyList<DerivedColumnSchema> recursiveColumns =
            SetOperationSchema.RecursiveColumns(nonRecursiveTerm.Query, nonRecursiveTerm, nonRecursiveColumns);

        IReadOnlyList<DerivedColumnSchema> columns =
            DerivedTableSchemaBuilder.WithPlainRowKeys(recursiveColumns, out (string InnerKey, string RowKey)[]? rowKeys);

        if (workTable.ColumnAliases is { } aliases)
            columns = DerivedTableSchemaBuilder.WithColumnAliases(columns, aliases, workTable.Name, ref rowKeys);

        workTable.Columns = columns;
        workTable.RowKeys = rowKeys;
        return recursiveColumns;
    }

    /// <summary>
    /// Binds the non-recursive term of <paramref name="workTable"/> for its schema only and sets the work
    /// table's columns. Only a recursive term that binds outside the bind of its UNION needs this: a
    /// scope analysis that made its own query model. Nothing runs and no row is read.
    /// </summary>
    private async Task BindWorkTableForSchemaAsync(DatabaseDescriptor database, RecursiveWorkTable workTable)
    {
        SelectQuery nonRecursiveTerm = workTable.NonRecursiveTerm
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                $"The work table of recursive query '{workTable.Name}' belongs to no recursive UNION");

        BoundSelectQuery bound = await BindAsync(database, nonRecursiveTerm, nested: null).ConfigureAwait(false);
        SetWorkTableColumns(workTable, bound, DerivedTableSchemaBuilder.Build(bound.Query, bound));
    }

    /// <summary>
    /// Refuses an aggregate in a SELECT whose FROM reads the work table of a recursive CTE, as PostgreSQL
    /// does: each step would aggregate the rows of the step before it only, so the answer would depend on
    /// how the rows fall into steps. A SELECT over a derived table that reads the work table may
    /// aggregate, as in PostgreSQL: only the SELECT whose own FROM holds the work table is refused.
    /// </summary>
    private static void RefuseAggregateOverWorkTable(SelectQuery query, List<BoundDerivedTableSource> derivedSources)
    {
        foreach (BoundDerivedTableSource derived in derivedSources)
        {
            if (derived.Source.WorkTable is not { } workTable)
                continue;

            bool aggregates = query.Having is { } having && QueryExpressionClassifier.ContainsAggregate(having.Expression);

            foreach (ProjectionItem projection in query.Projections)
                aggregates |= QueryExpressionClassifier.ContainsAggregate(projection.Expression);

            foreach (OrderByItem item in query.OrderBy ?? [])
                aggregates |= QueryExpressionClassifier.ContainsAggregate(item.Expression);

            if (aggregates)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Aggregate functions are not allowed in the recursive term of recursive query '{workTable.Table.Name}'");
        }
    }

    /// <summary>
    /// Finds the owner of the view that the statement reads as <paramref name="viewAlias"/>: the principal whose
    /// rights the body of the view has. Null for a derived table that the user wrote, and on an engine with
    /// authentication off. The caller enters the rights with <see cref="OwnerScope"/>.
    /// </summary>
    /// <remarks>
    /// Fails closed. An owner that is gone (the user was dropped, or the view was created before owners were
    /// recorded) refuses the read. With the rights of the caller in its place, the view would give access that it
    /// was written to withhold.
    /// </remarks>
    internal async Task<Principal?> ResolveOwnerAsync(string? ownerName, string? ownerId, string viewAlias)
    {
        if (resolveOwner is null || string.IsNullOrEmpty(ownerId))
            return null;

        // Nothing to swap on an unauthenticated flow: there is no principal, and the per-table check
        // is skipped anyway.
        if (AuthorizationContext.Current.Principal is null)
            return null;

        Principal? owner = await resolveOwner(ownerName ?? "", ownerId).ConfigureAwait(false);

        if (owner is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege,
                $"The owner of view '{viewAlias}' no longer exists, so the view cannot be read. " +
                "Recreate it under a current user, or transfer it with ALTER VIEW ... OWNER TO.");

        return owner;
    }

    /// <summary>
    /// Restores the previous authorization scope when disposed, on every path including an exception
    /// thrown while binding the view's body — a body that throws must not leave the owner's principal
    /// ambient for the rest of the statement. With no owner it changes nothing.
    /// </summary>
    internal readonly struct OwnerScope : IDisposable
    {
        private readonly AuthorizationScope previous;
        private readonly bool entered;

        internal OwnerScope(Principal? owner)
        {
            if (owner is null)
            {
                previous = default;
                entered = false;
                return;
            }

            previous = AuthorizationContext.Current;
            entered = true;

            // The body reads on the owner's grants. MONITOR of the caller or of the owner does not open a
            // table of the body: the body is not in the statement that was checked for subqueries.
            AuthorizationContext.Current = previous with { Principal = owner, MetadataReadUnderMonitor = false };
        }

        public void Dispose()
        {
            if (entered)
                AuthorizationContext.Current = previous;
        }
    }

    /// <summary>
    /// Validates the <c>ON</c> of each join against the sources of its two inputs, and returns the
    /// tree with each bare column name of an <c>ON</c> qualified (<see cref="JoinPredicateQualifier"/>).
    /// The tree is the same instance when no <c>ON</c> has a bare name.
    ///
    /// <para>An <c>ON</c> reads only the sources of its join, so a bare name there resolves in that
    /// scope: in <c>a JOIN b ON x = y JOIN c ON …</c> the name <c>x</c> is a column of <c>a</c> or
    /// <c>b</c>, also when <c>c</c> has a column <c>x</c>. Evaluation resolves a name against every
    /// source of the query, where that <c>x</c> has two owners, so the qualified name is the one that
    /// evaluation can read.</para>
    /// </summary>
    /// <param name="rowNames">The resolver of the whole query, which evaluation uses.</param>
    private static QuerySource BindJoinPredicates(
        QuerySource source,
        IReadOnlyList<BoundTableSource> allSources,
        IReadOnlyList<BoundDerivedTableSource> allDerivedSources,
        QueryRowNameResolver rowNames)
    {
        switch (source)
        {
            case JoinSource joinSource:
                QuerySource left = BindJoinPredicates(joinSource.Left, allSources, allDerivedSources, rowNames);

                List<BoundTableSource> inScopeTables = new();
                List<BoundDerivedTableSource> inScopeDerived = new();
                CollectBoundSourcesFromSubtree(joinSource.Left, allSources, allDerivedSources, inScopeTables, inScopeDerived);
                CollectBoundSourcesFromSubtree(joinSource.Right, allSources, allDerivedSources, inScopeTables, inScopeDerived);
                ValidateNoAggregateInPreAggregateScope(joinSource.OnPredicate, "JOIN ON");

                QueryRowNameResolver scope = new(inScopeTables, inScopeDerived);
                ValidateExpression(joinSource.OnPredicate, scope);

                NodeAst onPredicate = JoinPredicateQualifier.Qualify(joinSource.OnPredicate, scope, rowNames);

                return ReferenceEquals(left, joinSource.Left) && ReferenceEquals(onPredicate, joinSource.OnPredicate)
                    ? joinSource
                    : joinSource with { Left = left, OnPredicate = onPredicate };

            case TableSource:
            case DerivedTableSource:
                return source;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Unsupported query source: {source.GetType().Name}");
        }
    }

    /// <summary>
    /// The query that the join planner reads: <paramref name="source"/> in place of the source tree, each
    /// bare column name of the <c>WHERE</c> qualified, and the equi-join conjuncts of a FROM list
    /// hoisted into its joins (<see cref="CommaJoinNormalizer.HoistResolvedNames"/>). Returns
    /// <paramref name="query"/> itself for a query with one source and for a join with no bare name,
    /// so the bound-query cache still sees the instance it created.
    ///
    /// <para>Called after <see cref="ValidateQuery"/>, so a name with no owner or with two owners
    /// fails there with the error of the statement as written. The select list, GROUP BY, HAVING and
    /// ORDER BY stay as written: they name the output columns, and no join reads a source from them.</para>
    /// </summary>
    private static SelectQuery QualifyJoinFilter(SelectQuery query, QuerySource source, QueryRowNameResolver rowNames)
    {
        if (source is not JoinSource)
            return query;

        BoundPredicate? where = query.Where;

        if (where is not null)
        {
            NodeAst qualified = JoinPredicateQualifier.Qualify(where.Expression, rowNames, rowNames);

            if (!ReferenceEquals(qualified, where.Expression))
                where = new BoundPredicate(qualified);
        }

        (source, where) = CommaJoinNormalizer.HoistResolvedNames(source, where);

        return ReferenceEquals(source, query.Source) && ReferenceEquals(where, query.Where)
            ? query
            : query with { Source = source, Where = where };
    }

    private static void CollectBoundSourcesFromSubtree(
        QuerySource source,
        IReadOnlyList<BoundTableSource> allSources,
        IReadOnlyList<BoundDerivedTableSource> allDerivedSources,
        List<BoundTableSource> tableOutput,
        List<BoundDerivedTableSource> derivedOutput)
    {
        switch (source)
        {
            case TableSource tableSource:
            {
                string alias = tableSource.Alias ?? tableSource.TableName;
                tableOutput.Add(FindBoundTableSource(allSources, tableSource.TableName, alias));
                return;
            }

            case DerivedTableSource derivedSource:
                derivedOutput.Add(FindBoundDerivedSource(allDerivedSources, derivedSource.Alias));
                return;

            case JoinSource joinSource:
                CollectBoundSourcesFromSubtree(joinSource.Left, allSources, allDerivedSources, tableOutput, derivedOutput);
                CollectBoundSourcesFromSubtree(joinSource.Right, allSources, allDerivedSources, tableOutput, derivedOutput);
                return;

            default:
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Unsupported query source: {source.GetType().Name}");
        }
    }

    private static BoundTableSource FindBoundTableSource(
        IReadOnlyList<BoundTableSource> sources,
        string tableName,
        string alias)
    {
        foreach (BoundTableSource source in sources)
        {
            if (source.Source.TableName == tableName && source.Alias == alias)
                return source;
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Bound source not found for table '{tableName}' alias '{alias}'");
    }

    private static BoundDerivedTableSource FindBoundDerivedSource(
        IReadOnlyList<BoundDerivedTableSource> sources,
        string alias)
    {
        foreach (BoundDerivedTableSource source in sources)
        {
            if (source.Alias == alias)
                return source;
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"Bound derived source not found for alias '{alias}'");
    }

    /// <summary>
    /// Validates projections, WHERE, GROUP BY, ORDER BY, HAVING, and DISTINCT against the resolved
    /// sources.
    /// <para><b>Parameter independence (audited):</b> validation walks identifiers and expression
    /// structure only; placeholder nodes are never evaluated. It is also what populates the
    /// resolver's lookup memo with every identifier the statement references, which is the
    /// precondition for freezing that resolver when the binding is shared across concurrent
    /// executions (<see cref="QueryRowNameResolver.FreezeForSharedReuse"/>).</para>
    /// </summary>
    /// <param name="orderBy">The ORDER BY of <paramref name="query"/> with its positions resolved
    /// (<see cref="ResolveOrderByPositions"/>).</param>
    private static void ValidateQuery(
        SelectQuery query,
        QueryRowNameResolver rowNames,
        IReadOnlyList<OrderByItem>? orderBy,
        bool outputIsDiscarded = false)
    {
        QueryLimiter.RefuseNegativeLiteral(query);

        foreach (ProjectionItem projection in query.Projections)
        {
            QueryExpressionClassifier.ValidateNoNestedAggregate(projection.Expression);
            ValidateExpression(projection.Expression, rowNames);
        }

        if (query.Where is not null)
        {
            ValidateNoAggregateInPreAggregateScope(query.Where.Expression, "WHERE");
            ValidateExpression(query.Where.Expression, rowNames);
        }

        if (query.GroupBy is not null)
        {
            foreach (NodeAst groupExpr in query.GroupBy)
            {
                // A group key is matched to the select list by its shape, and the subquery rewrite
                // does not visit it, so a subquery there would reach the evaluator unresolved.
                if (QueryTicketAdapter.ContainsSubquery(groupExpr))
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "GROUP BY does not support subqueries");

                ValidateNoAggregateInPreAggregateScope(groupExpr, "GROUP BY");
                ValidateExpression(groupExpr, rowNames);
            }
        }

        RequireKnownFunctions(query);

        ValidateOrderBy(query, rowNames, orderBy);

        if (query.Having is not null)
            QueryExpressionClassifier.ValidateNoNestedAggregate(query.Having.Expression);

        QueryPostAggregateScopeValidator.ValidateHaving(query, rowNames);

        ValidateDistinct(query);

        if (outputIsDiscarded)
            ValidateDiscardedGrouping(query, rowNames);
        else
            ValidateProjectionAndGrouping(query);
    }

    private static void ValidateDistinct(SelectQuery query)
    {
        if (!query.IsDistinct)
            return;

        if (query.GroupBy is { Count: > 0 })
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "SELECT DISTINCT with GROUP BY is not supported");
        }

        foreach (ProjectionItem projection in query.Projections)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(projection.Expression)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "SELECT DISTINCT cannot be used with aggregate projections");
            }
        }
    }

    private static void ValidateOrderBy(SelectQuery query, QueryRowNameResolver rowNames, IReadOnlyList<OrderByItem>? resolvedOrderBy)
    {
        if (resolvedOrderBy is null)
            return;

        bool sortAfterProjection = query.GroupBy is { Count: > 0 }
            || (query.IsDistinct && !IsFullProjection(query.Projections));

        bool ungroupedAggregate = QueryTicketAdapter.IsUngroupedAggregate(query);

        foreach (OrderByItem item in resolvedOrderBy)
        {
            // A position whose cell is known (a column of a *, or an item with its own row key): nothing is
            // left to check. The select list checks the expression of an item.
            if (item.RowKey is not null)
                continue;

            OrderByItem orderBy = item;

            QueryProjectionResolver.RejectAmbiguousOrderName(
                orderBy.Expression,
                query.Projections,
                (first, other) => SameOrderTarget(first, other, rowNames),
                name => StarColumnOf(name, rowNames));

            QueryExpressionClassifier.ValidateNoNestedAggregate(orderBy.Expression);

            if (ungroupedAggregate)
            {
                ValidateUngroupedAggregateOrderKey(orderBy.Expression, query, rowNames);
                continue;
            }

            if (sortAfterProjection
                && QueryProjectionResolver.TryResolvePostAggregateOrderColumn(
                    orderBy.Expression,
                    query.Projections,
                    query.GroupBy,
                    out _))
            {
                continue;
            }

            if (sortAfterProjection)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "ORDER BY must reference a SELECT projection or GROUP BY expression");
            }

            // A plain SELECT sorts before it projects, so an explicit select-list alias is resolved
            // back to the expression it names and that expression is what gets validated. Validating
            // the alias itself would reject `SELECT name AS n … ORDER BY n` as an unknown column,
            // since no row carries a column called "n". Same precedence as the grouped path above —
            // an alias outranks a base column of the same name — reached from the other side.
            NodeAst validated =
                QueryProjectionResolver.TryResolveProjectionAliasTarget(orderBy.Expression, query.Projections, out NodeAst aliased)
                    ? aliased
                    : orderBy.Expression;

            ValidateExpression(validated, rowNames);
        }
    }

    /// <summary>
    /// Resolves each ORDER BY position at or after a <c>*</c> (see <see cref="OrderByItem.OutputPosition"/>)
    /// against the output columns, as PostgreSQL counts them: a <c>*</c> counts once per column it puts out.
    /// A position that names a column of a <c>*</c> gets the row key of that column's cell. A position that
    /// names an item after the <c>*</c> becomes that item's expression, as a position before the <c>*</c>
    /// already did in the query creator.
    ///
    /// <para>A query that sorts after the projection reads its sort keys from the output cells, and two output
    /// columns can have one name (<c>SELECT DISTINCT id, 0 - id AS id … ORDER BY 2</c>). A position that names
    /// the later one gets the row key of its cell (<see cref="WithRowKeysOfRepeatedNames"/>).</para>
    ///
    /// <para><b>Why the query keeps its positions.</b> The stages around the binder keep copies of the query
    /// as it was before the bind (the bind pipeline rebuilds the bound query from its own copy after the
    /// EXISTS preparation), so a rewrite of the bound query would be lost. The binder therefore resolves the
    /// positions only to check them, and the ticket resolves them again from the bound sources
    /// (<c>QueryTicketAdapter.ToQueryTicket</c>). Both reach the same columns, because both read the same
    /// sources.</para>
    /// </summary>
    /// <returns>The ORDER BY of <paramref name="bound"/>, the same list when no key changed, or null when the
    /// query has no ORDER BY.</returns>
    internal static IReadOnlyList<OrderByItem>? ResolveOrderByPositions(BoundSelectQuery bound)
    {
        SelectQuery query = bound.Query;

        if (query.OrderBy is not { } orderBy)
            return null;

        if (!HasUnresolvedPosition(orderBy))
            return WithRowKeysOfRepeatedNames(bound, orderBy, starColumns: null);

        List<DerivedColumnSchema> starColumns = DerivedTableSchemaBuilder.ExpandStar(bound);
        List<OrderByItem> resolved = new(orderBy.Count);

        foreach (OrderByItem item in orderBy)
        {
            resolved.Add(item.OutputPosition is int position && item.RowKey is null
                ? ResolveOutputPosition(item, position, query.Projections, starColumns)
                : item);
        }

        return WithRowKeysOfRepeatedNames(bound, resolved, starColumns);
    }

    /// <summary>
    /// For a query that sorts after the projection, gives a key that names a select-list item by its position
    /// the row key of that item (<see cref="OrderByItem.RowKey"/>) when an earlier output column has the same
    /// name. The sort would otherwise look the item up by its name and read the cell of the earlier column. A
    /// scalar subquery takes the name of its inner column, so <c>SELECT DISTINCT id, (SELECT r.w AS id …)</c>
    /// has two such columns with no alias in the select list. A bare name never gets here with this conflict:
    /// it is ambiguous (<see cref="QueryProjectionResolver.RejectAmbiguousOrderName"/>).
    ///
    /// <para>The keys come from <see cref="QueryProjectionResolver.GetRowKeys"/> with the columns of the
    /// <c>*</c>, as the projector computes them.</para>
    /// </summary>
    private static IReadOnlyList<OrderByItem> WithRowKeysOfRepeatedNames(
        BoundSelectQuery bound,
        IReadOnlyList<OrderByItem> orderBy,
        List<DerivedColumnSchema>? starColumns)
    {
        IReadOnlyList<ProjectionItem> projections = bound.Query.Projections;

        if (!QueryTicketAdapter.SortAfterProjection(bound.Query))
            return orderBy;

        string[]? rowKeys = null;
        OrderByItem[]? keyed = null;

        for (int i = 0; i < orderBy.Count; i++)
        {
            int item = orderBy[i].RowKey is null
                ? QueryProjectionResolver.IndexOfSelectListItem(orderBy[i].Expression, projections)
                : -1;

            if (item < 0)
                continue;

            if (rowKeys is null)
            {
                NodeAst[] expressions = new NodeAst[projections.Count];

                for (int j = 0; j < expressions.Length; j++)
                {
                    expressions[j] = projections[j].Expression;

                    if (expressions[j].nodeType == NodeType.ExprAllFields)
                        starColumns ??= DerivedTableSchemaBuilder.ExpandStar(bound);
                }

                rowKeys = QueryProjectionResolver.GetRowKeys(expressions, starColumns?.Select(static column => column.RowKey));
            }

            string name = QueryProjectionResolver.GetOutputNameFromProjectionExpression(projections[item].Expression, item);

            if (string.Equals(rowKeys[item], name, StringComparison.Ordinal))
                continue;

            keyed ??= [.. orderBy];
            keyed[i] = orderBy[i] with { RowKey = rowKeys[item] };
        }

        return keyed ?? orderBy;
    }

    private static bool HasUnresolvedPosition(IReadOnlyList<OrderByItem> orderBy)
    {
        foreach (OrderByItem item in orderBy)
        {
            if (item.OutputPosition is not null && item.RowKey is null)
                return true;
        }

        return false;
    }

    private static OrderByItem ResolveOutputPosition(
        OrderByItem item,
        int position,
        IReadOnlyList<ProjectionItem> projections,
        List<DerivedColumnSchema> starColumns)
    {
        int remaining = position;

        foreach (ProjectionItem projection in projections)
        {
            NodeAst target = QueryExpressionClassifier.UnwrapAlias(projection.Expression);
            bool isStar = target.nodeType == NodeType.ExprAllFields;
            int width = isStar ? starColumns.Count : 1;

            if (remaining <= width)
            {
                return isStar
                    ? item with { RowKey = starColumns[remaining - 1].RowKey }
                    : new OrderByItem(target, item.Direction);
            }

            remaining -= width;
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"ORDER BY position {position} is out of range");
    }

    /// <summary>
    /// True when two select-list expressions that an ORDER BY name matches are one meaning: the same tree,
    /// or two column references to the same input column (<c>r.id</c> and <c>id</c> over one table). A
    /// reference that does not resolve is never the same as another one; its own error comes later.
    /// </summary>
    private static bool SameOrderTarget(NodeAst first, NodeAst other, QueryRowNameResolver rowNames)
    {
        if (QueryAstComparer.AreEquivalent(first, other))
            return true;

        if (first.nodeType != NodeType.Identifier || other.nodeType != NodeType.Identifier
            || first.yytext is null || other.yytext is null)
            return false;

        return TryLookupKey(first.yytext, rowNames) is { } firstKey
            && string.Equals(firstKey, TryLookupKey(other.yytext, rowNames), StringComparison.Ordinal);
    }

    /// <summary>
    /// The input column that a <c>*</c> item puts out under <paramref name="name"/>, as a column reference,
    /// or null when no input column has the name or the name is ambiguous among the inputs (its own error
    /// comes later).
    /// </summary>
    private static NodeAst? StarColumnOf(string name, QueryRowNameResolver rowNames) =>
        TryLookupKey(name, rowNames) is null
            ? null
            : new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, name);

    /// <summary>
    /// The row key of a column reference, or null when it does not resolve. Only the ORDER BY ambiguity
    /// check calls it, at bind time, for a name that two select-list items have or that a <c>*</c> item
    /// may put out, so the exception path costs nothing on the execution of a bound query.
    /// </summary>
    private static string? TryLookupKey(string identifier, QueryRowNameResolver rowNames)
    {
        try
        {
            return rowNames.ResolveRowLookupKey(identifier);
        }
        catch (CamusDBException)
        {
            return null;
        }
    }

    /// <summary>
    /// Checks one ORDER BY key of an aggregate query with no GROUP BY, by the PostgreSQL rule. The query
    /// has one output row, so the key orders nothing and the sort never runs
    /// (<see cref="QueryTicketAdapter.IsUngroupedAggregate"/>), but the statement must still make sense.
    /// An output alias, an aggregate and a constant are valid keys. A column outside an aggregate is not,
    /// because that row has no one value for the column. The error does not depend on LIMIT or on the
    /// table contents, because this runs at bind time. A subquery is refused when the statement wrote it in the
    /// ORDER BY; a position that names a subquery item of the select list is a valid key.
    /// </summary>
    private static void ValidateUngroupedAggregateOrderKey(NodeAst key, SelectQuery query, QueryRowNameResolver rowNames)
    {
        if (QueryTicketAdapter.ContainsSubquery(key) && !QueryProjectionResolver.IsSelectListItem(key, query.Projections))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "ORDER BY does not support subqueries");

        if (QueryProjectionResolver.TryResolvePostAggregateOrderColumn(key, query.Projections, null, out _))
            return;

        ValidateExpression(key, rowNames);

        List<NodeAst> columns = [];
        QueryExpressionClassifier.CollectNonAggregateColumnRefs(key, columns);

        if (columns.Count > 0)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Column '{columns[0].yytext}' must appear in the GROUP BY clause or be used in an aggregate function");
        }
    }

    private static bool IsFullProjection(IReadOnlyList<ProjectionItem> projections) =>
        projections is [{ Expression.nodeType: NodeType.ExprAllFields }];

    /// <summary>
    /// Refuses a call to a function that does not exist, in the select list, WHERE, GROUP BY, HAVING or
    /// ORDER BY, before the grouping rules run (<see cref="ValidateOrderBy"/>, <see cref="QueryPostAggregateScopeValidator"/>,
    /// <see cref="ValidateProjectionAndGrouping"/>). A call to an unknown function is not an aggregate and is
    /// not a group key, so the grouping rules refused it first, and the error told the user to fix a GROUP BY
    /// that was correct. PostgreSQL also resolves each function name before it applies the grouping rule.
    ///
    /// <para><see cref="ConditionalResultTypes.CheckQuery"/> checks the same calls again with the same rule
    /// (<see cref="ScalarFunctionEvaluator.RequireCallable"/>), so this check refuses no statement that the
    /// statement checks accept. It changes only which error a statement with more than one fault gets.</para>
    ///
    /// <para>A group key <c>ROLLUP (k)</c> or <c>CUBE (k)</c> parses as a call. It is refused as a form that
    /// is not supported, unless a function of that name exists.</para>
    /// </summary>
    private static void RequireKnownFunctions(SelectQuery query)
    {
        foreach (ProjectionItem projection in query.Projections)
            RequireKnownFunctionsIn(projection.Expression);

        RequireKnownFunctionsIn(query.Where?.Expression);

        if (query.GroupBy is not null)
        {
            foreach (NodeAst key in query.GroupBy)
            {
                RefuseGroupingSetForm(key);
                RequireKnownFunctionsIn(key);
            }
        }

        RequireKnownFunctionsIn(query.Having?.Expression);

        if (query.OrderBy is not null)
        {
            foreach (OrderByItem item in query.OrderBy)
                RequireKnownFunctionsIn(item.Expression);
        }
    }

    /// <summary>
    /// Refuses <c>GROUP BY ROLLUP (k)</c> and <c>GROUP BY CUBE (k)</c>, which CamusDB does not support. The
    /// parser reads each one as a call, so without this check the call failed as an unknown function, or the
    /// grouping rules refused the select list. A function with the same name keeps its meaning.
    /// </summary>
    private static void RefuseGroupingSetForm(NodeAst key)
    {
        if (QueryExpressionClassifier.UnwrapAlias(key) is not { nodeType: NodeType.ExprFuncCall, leftAst.yytext: { } name })
            return;

        string form = name.ToUpperInvariant();

        if (form is not ("ROLLUP" or "CUBE") || ScalarFunctionEvaluator.IsRegisteredScalarFunction(name.ToLowerInvariant()))
            return;

        throw new CamusDBException(CamusDBErrorCodes.FeatureNotSupported, $"GROUP BY {form} is not supported");
    }

    /// <summary>
    /// Applies <see cref="ScalarFunctionEvaluator.RequireCallable"/> to each call of <paramref name="expression"/>,
    /// in the order of the statement checks: the arguments of a call before the call, and the children of a node
    /// from left to right. The walk does not enter a subquery, whose own bind checks its calls, or a window call,
    /// which the statement checks refuse with their own error.
    /// </summary>
    private static void RequireKnownFunctionsIn(NodeAst? expression)
    {
        if (expression is null)
            return;

        // Each node goes on the stack two times: first to push its children, then to check it after them.
        Stack<(NodeAst Node, bool ChildrenDone)> pending = new();
        pending.Push((expression, false));

        while (pending.TryPop(out (NodeAst Node, bool ChildrenDone) entry))
        {
            NodeAst node = entry.Node;

            if (entry.ChildrenDone)
            {
                if (node.nodeType == NodeType.ExprFuncCall)
                    ScalarFunctionEvaluator.RequireCallable(node, allowAggregates: true);

                continue;
            }

            switch (node.nodeType)
            {
                // The tested value of an IN subquery is an expression of this query; the body is not.
                case NodeType.ExprInSubquery or NodeType.ExprNotInSubquery:
                    if (node.leftAst is not null)
                        pending.Push((node.leftAst, false));
                    continue;

                case NodeType.Select or NodeType.ExprScalarSubquery or NodeType.ExprExistsSubquery
                    or NodeType.ExprExistsCorrelated or NodeType.ExprWindowCall:
                    continue;
            }

            pending.Push((node, true));

            // Pushed from right to left, so they come off the stack from left to right. The left child of a
            // call is its name, and the right child of a cast is its target type: neither is an expression.
            PushChild(pending, node.extendedSeven);
            PushChild(pending, node.extendedSix);
            PushChild(pending, node.extendedFive);
            PushChild(pending, node.extendedFour);
            PushChild(pending, node.extendedThree);
            PushChild(pending, node.extendedTwo);
            PushChild(pending, node.extendedOne);

            if (node.nodeType != NodeType.ExprCast)
                PushChild(pending, node.rightAst);

            if (node.nodeType != NodeType.ExprFuncCall)
                PushChild(pending, node.leftAst);
        }

        static void PushChild(Stack<(NodeAst Node, bool ChildrenDone)> pending, NodeAst? child)
        {
            if (child is not null)
                pending.Push((child, false));
        }
    }

    private static void ValidateProjectionAndGrouping(SelectQuery query)
    {
        bool hasGroupBy = query.GroupBy is { Count: > 0 };
        bool hasAggregation = false;
        bool hasNonAggregateProjection = false;

        foreach (ProjectionItem projection in query.Projections)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(projection.Expression)
                || QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
                hasAggregation = true;
            else
                hasNonAggregateProjection = true;
        }

        if (hasGroupBy)
        {
            foreach (ProjectionItem projection in query.Projections)
            {
                if (QueryExpressionClassifier.IsAggregateProjection(projection.Expression))
                    continue;

                if (QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
                {
                    // The accumulators read the columns inside the aggregate calls. Every other
                    // column must be grouped.
                    if (FirstUngroupedColumn(projection.Expression, query.GroupBy!) is { } colRef)
                    {
                        throw new CamusDBException(
                            CamusDBErrorCodes.InvalidInput,
                            $"Column '{colRef.yytext}' must appear in the GROUP BY clause or be used in an aggregate function");
                    }
                    continue;
                }

                NodeAst projectionExpr = QueryExpressionClassifier.UnwrapAlias(projection.Expression);

                // A * reads every column, and the walk below does not count it as a column.
                if (projectionExpr.nodeType == NodeType.ExprAllFields)
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        "Non-aggregate projection must appear in GROUP BY");
                }

                // A group key, an expression over group keys (v + 1 with GROUP BY v), and an item
                // that reads no column each have one value in a group. The aggregator computes the
                // item from the first row of each group.
                if (FirstUngroupedColumn(projectionExpr, query.GroupBy!) is null)
                    continue;

                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "Non-aggregate projection must appear in GROUP BY");
            }

            return;
        }

        if (!hasAggregation)
            return;

        // No GROUP BY but aggregation is present. A compound expression that references a bare
        // column is invalid: without GROUP BY there is no group key to bind the column to.
        foreach (ProjectionItem projection in query.Projections)
        {
            if (!QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
                continue;

            List<NodeAst> colRefs = [];
            QueryExpressionClassifier.CollectNonAggregateColumnRefs(projection.Expression, colRefs);
            if (colRefs.Count > 0)
            {
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    $"Column '{colRefs[0].yytext}' cannot appear in a compound aggregate expression without GROUP BY");
            }
        }

        if (!hasNonAggregateProjection)
            return;

        // Several aggregates are fine: without GROUP BY they all reduce the same single group. An item
        // with no aggregate must read no column, because there is no group key to bind a column to.
        foreach (ProjectionItem projection in query.Projections)
        {
            if (!QueryExpressionClassifier.ContainsAggregate(projection.Expression))
                QueryExpressionClassifier.RequireNoColumnBesideGlobalAggregate(projection.Expression);
        }
    }

    private static bool IsExpressionListedInGroupBy(
        NodeAst projectionExpression,
        IReadOnlyList<NodeAst> groupBy)
    {
        foreach (NodeAst groupExpression in groupBy)
        {
            if (QueryAstComparer.AreEquivalent(projectionExpression, groupExpression))
                return true;
        }

        return false;
    }

    /// <summary>
    /// The first column that a select-list item of a grouped query reads outside its group keys, or
    /// null when it reads none. This is the PostgreSQL rule. A part of the item that matches a
    /// <c>GROUP BY</c> expression has one value in a group, so the columns inside it are grouped:
    /// <c>v + 1</c> with <c>GROUP BY v</c>, and <c>to_char(date_trunc('month', ts), 'YYYY-MM')</c> with
    /// <c>GROUP BY date_trunc('month', ts)</c>. The columns inside an aggregate call are read by the
    /// accumulator, so they are grouped too. Any other column has many values in a group.
    ///
    /// <para>The columns come from <see cref="QueryExpressionWalker"/>, the same walk that binds the item,
    /// so a node kind it does not know fails the bind and is never accepted by mistake. A column inside a
    /// subquery belongs to the subquery and is not counted. A part matches a group key by its shape
    /// (<see cref="QueryAstComparer"/>), so <c>d.v</c> does not match <c>GROUP BY v</c>.</para>
    ///
    /// <para>The aggregator evaluates such an item on the first row of each group
    /// (<see cref="QueryAggregator"/>), which gives the value of every row of the group.</para>
    /// </summary>
    private static NodeAst? FirstUngroupedColumn(NodeAst expression, IReadOnlyList<NodeAst> groupBy)
    {
        List<NodeAst> columns = [];
        QueryExpressionWalker.CollectColumnReferenceNodes(expression, columns);

        if (columns.Count == 0)
            return null;

        // The column nodes inside each part that is a group key or an aggregate call. The walk visits
        // every child, also a function name or a cast type: a node there is never a column of the
        // item, so marking it changes nothing.
        HashSet<NodeAst> grouped = new(ReferenceEqualityComparer.Instance);
        Stack<(NodeAst Node, bool Covered)> pending = new();
        pending.Push((expression, false));

        while (pending.TryPop(out (NodeAst Node, bool Covered) entry))
        {
            NodeAst node = entry.Node;
            bool covered = entry.Covered
                || IsExpressionListedInGroupBy(node, groupBy)
                || (node.nodeType == NodeType.ExprFuncCall
                    && node.leftAst?.yytext is { } name
                    && QueryExpressionClassifier.IsAggregateName(name));

            if (covered && node.nodeType == NodeType.Identifier)
                grouped.Add(node);

            foreach (NodeAst? child in (ReadOnlySpan<NodeAst?>)[
                node.leftAst, node.rightAst,
                node.extendedOne, node.extendedTwo, node.extendedThree, node.extendedFour,
                node.extendedFive, node.extendedSix, node.extendedSeven])
            {
                if (child is not null)
                    pending.Push((child, covered));
            }
        }

        foreach (NodeAst column in columns)
        {
            if (!grouped.Contains(column))
                return column;
        }

        return null;
    }

    /// <summary>
    /// Throws <see cref="CamusDBException"/> with <see cref="CamusDBErrorCodes.InvalidInput"/>
    /// if <paramref name="expression"/> contains an aggregate function call. Used to guard
    /// pre-aggregate scopes (WHERE, JOIN ON, GROUP BY) where aggregate calls are illegal.
    /// HAVING and post-aggregate ORDER BY are intentionally excluded from this check.
    /// </summary>
    private static void ValidateNoAggregateInPreAggregateScope(NodeAst expression, string scope)
    {
        if (!QueryExpressionClassifier.ContainsAggregate(expression))
            return;

        string funcName = FindFirstAggregateName(expression) ?? "aggregate";
        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Aggregate function '{funcName}' is not allowed in {scope}");
    }

    private static string? FindFirstAggregateName(NodeAst node)
    {
        if (node.nodeType == NodeType.ExprFuncCall
            && node.leftAst?.yytext is string name
            && QueryExpressionClassifier.IsAggregateName(name))
            return name;

        string? found = node.leftAst is not null ? FindFirstAggregateName(node.leftAst) : null;
        if (found is not null) return found;
        found = node.rightAst is not null ? FindFirstAggregateName(node.rightAst) : null;
        if (found is not null) return found;
        found = node.extendedOne is not null ? FindFirstAggregateName(node.extendedOne) : null;
        if (found is not null) return found;
        return node.extendedTwo is not null ? FindFirstAggregateName(node.extendedTwo) : null;
    }

    private static void ValidateExpression(NodeAst expression, QueryRowNameResolver rowNames)
    {
        if (expression.nodeType == NodeType.ExprExistsSubquery)
        {
            ExistsSubqueryValidator.ValidateOuterReferences(expression, rowNames);
            return;
        }

        HashSet<string> identifiers = new(StringComparer.Ordinal);

        QueryExpressionWalker.CollectColumnReferences(expression, identifiers);

        foreach (string identifier in identifiers)
            rowNames.ValidateColumnReference(identifier);
    }
}
