
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;

using CamusDB.Core;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Controllers.Queries;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.DML;

/// <summary>
/// Converts a parsed single-table <see cref="NodeType.Select"/> AST into a logical <see cref="SelectQuery"/>.
/// </summary>
internal sealed class SelectQueryCreator
{
    /// <summary>
    /// Builds the logical query from the AST.
    /// <para><b>Parameter independence (audited):</b> the result is a pure function of the AST. No
    /// code path here reads a ticket, a parameter dictionary, a transaction, or ambient session
    /// state — placeholders stay placeholder nodes and resolve at evaluation time. The bound-query
    /// cache relies on this: one execution's <see cref="SelectQuery"/> is reused verbatim by later
    /// executions with different parameter values. A change that makes this method consult a
    /// parameter value must also make the affected statement shape ineligible for that cache.</para>
    ///
    /// <para><b>A SELECT with no FROM.</b> Only a top-level statement runs on the path with no binding,
    /// and that path never comes here. So a SELECT with no FROM that reaches this method is a subquery, a
    /// derived table or a stored view body, and it runs over one row (see <see cref="WithOneRowSource"/>).</para>
    ///
    /// <para><b>A sequence call there is refused.</b> A statement with no FROM reserves one value for each
    /// call site before it evaluates anything, and a nested <c>LIMIT 0</c>, <c>WHERE FALSE</c> or a discarded
    /// <c>EXISTS</c> list can decide later that the call does not run. So the reservation could not know
    /// how many values the statement draws.</para>
    /// </summary>
    /// <param name="rewriteWindows">False only for a scope analysis of the names of the query, see
    /// <see cref="Queries.SubqueryScopeAnalyzer"/>. The window rewrite moves the window inputs into a
    /// derived table, where such an analysis cannot see them. A query created without it must not bind.</param>
    public SelectQuery CreateSelectQuery(NodeAst ast, bool rewriteWindows = true)
    {
        if (ast.nodeType != NodeType.Select)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Expected SELECT statement");

        if (ast.leftAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid SELECT statement");

        if (ast.rightAst is null)
        {
            if (SequenceStatementBinder.ContainsSequenceCall(ast))
                throw new CamusDBException(
                    CamusDBErrorCodes.SequenceCallNotAllowedHere,
                    "A sequence function cannot be used in a subquery with no FROM clause: the statement must know how many values it draws before it runs");

            ast = WithOneRowSource(ast);
        }

        // The one-row rewrite above replaces ast, so the null checks made before it no longer
        // apply to the new node. Check again on the node that is bound.
        if (ast.leftAst is null || ast.rightAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid SELECT statement");

        (QuerySource source, BoundPredicate? where) = CreateFromClause(ast.rightAst, ast.extendedOne);
        IReadOnlyList<ProjectionItem> projections = CreateProjections(ast.leftAst);

        // The ORDER BY of a set operation names output columns, which are only known once the
        // operands are bound, so its positions stay positions here and resolve against the bound
        // output columns (QueryTicketAdapter).
        IReadOnlyList<OrderByItem>? orderBy = source is DerivedTableSource { SetOperation: not null }
            ? CreateSetOperationOrderBy(ast.extendedTwo)
            : CreateOrderBy(ast.extendedTwo, projections);
        IReadOnlyList<NodeAst>? groupBy = CreateGroupBy(ast.extendedFive, projections);
        BoundPredicate? having = CreateHaving(ast.extendedSix);
        CacheHintOptions? cacheHint = ExtractQueryCacheHint(source);

        // A window call in the select list or ORDER BY turns the query into an ordinary query over a
        // derived table that runs the windows (see WindowQueryRewriter). Last, so the rewrite sees the
        // ordinals and GROUP BY positions already resolved against the select list as written.
        SelectQuery query = new(
            Source: source,
            Projections: projections,
            Where: where,
            GroupBy: groupBy,
            Having: having,
            OrderBy: orderBy,
            Limit: ast.extendedThree,
            Offset: ast.extendedFour,
            IsDistinct: ast.yytext is not null,
            CacheHint: cacheHint);

        return rewriteWindows ? WindowQueryRewriter.Rewrite(query) : query;
    }

    private (QuerySource Source, BoundPredicate? Where) CreateFromClause(NodeAst fromAst, NodeAst? whereAst)
    {
        BoundPredicate? where = whereAst is not null ? new BoundPredicate(whereAst) : null;

        if (fromAst.nodeType == NodeType.CommaJoin)
            return CommaJoinNormalizer.Normalize(fromAst, where, CreateTableReferenceSource);

        // A FROM made only of cross joins is the comma form spelled differently: the same leaves in
        // the same order go through the same equi-join hoist, so both spellings get one plan.
        if (fromAst.nodeType == NodeType.Join && IsCrossJoinOnlyTree(fromAst))
        {
            List<QuerySource> sources = new();
            CollectCrossJoinLeaves(fromAst, sources);
            return CommaJoinNormalizer.NormalizeSources(sources, where);
        }

        return (CreateQuerySource(fromAst), where);
    }

    private static bool IsCrossJoinOnlyTree(NodeAst ast)
    {
        if (ast.nodeType != NodeType.Join)
            return ast.nodeType is NodeType.TableReference or NodeType.DerivedTableReference or NodeType.TableFunctionReference
                or NodeType.WorkTableReference or NodeType.Identifier or NodeType.IdentifierWithOpts;

        return JoinAstKind.Read(ast) == JoinAstKind.Kind.Cross
            && IsCrossJoinOnlyTree(ast.leftAst!)
            && IsCrossJoinOnlyTree(ast.rightAst!);
    }

    private static void CollectCrossJoinLeaves(NodeAst ast, List<QuerySource> sources)
    {
        if (ast.nodeType != NodeType.Join)
        {
            sources.Add(CreateTableReferenceSource(ast));
            return;
        }

        CollectCrossJoinLeaves(ast.leftAst!, sources);
        CollectCrossJoinLeaves(ast.rightAst!, sources);
    }

    private static QuerySource CreateTableReferenceSource(NodeAst tableAst) =>
        tableAst.nodeType switch
        {
            NodeType.TableReference => CreateTableSource(tableAst),
            NodeType.DerivedTableReference => CreateDerivedTableSource(tableAst),
            NodeType.TableFunctionReference => CreateTableFunctionSource(tableAst),
            NodeType.WorkTableReference => CreateWorkTableSource(tableAst),

            // The stored body of a view drops an alias that repeats the table's name, so a table of its
            // comma list or cross-join chain can be a bare name.
            NodeType.Identifier or NodeType.IdentifierWithOpts => CreateTableSource(tableAst),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid comma join table reference"),
        };

    private static QuerySource CreateQuerySource(NodeAst fromAst)
    {
        return fromAst.nodeType switch
        {
            NodeType.TableReference => CreateTableSource(fromAst),
            NodeType.DerivedTableReference => CreateDerivedTableSource(fromAst),
            NodeType.TableFunctionReference => CreateTableFunctionSource(fromAst),
            NodeType.WorkTableReference => CreateWorkTableSource(fromAst),
            NodeType.SetOperationReference => CreateSetOperationSource(fromAst),
            NodeType.Join => CreateJoinSource(fromAst),
            NodeType.Identifier => new TableSource(fromAst.yytext!),
            NodeType.IdentifierWithOpts => new TableSource(
                fromAst.leftAst!.yytext!,
                Alias: null,
                ForcedIndexName: GetForcedIndex(fromAst)),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid FROM clause"),
        };
    }

    /// <summary>
    /// Turns one parsed join node into a <see cref="JoinSource"/>. A right join becomes a left outer
    /// join with its operands swapped, which is allowed only when the left operand is a leaf: the
    /// planner requires the right operand of a join to be one table or one derived table, so a join
    /// subtree has nowhere to go after the swap. A cross join that sits among <c>ON</c> joins becomes
    /// an inner join on the literal true; a tree made of cross joins only never reaches here, because
    /// <see cref="CreateFromClause"/> routes it through the comma-join hoist.
    /// </summary>
    private static JoinSource CreateJoinSource(NodeAst joinAst)
    {
        NodeAst leftAst = joinAst.leftAst!;
        NodeAst rightAst = joinAst.rightAst!;

        switch (JoinAstKind.Read(joinAst))
        {
            case JoinAstKind.Kind.Left:
                return new JoinSource(
                    CreateQuerySource(leftAst),
                    CreateQuerySource(rightAst),
                    JoinKind.LeftOuter,
                    joinAst.extendedOne!);

            case JoinAstKind.Kind.Right:
                // A RIGHT JOIN keeps every row of its right side, so a LATERAL right side would have no
                // left row to run for. PostgreSQL refuses it when the right side reads the left; here the
                // keyword alone refuses it, because the swap below puts the right side first.
                if (LateralAst.IsLateral(rightAst))
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.InvalidInput,
                        "The join type of a LATERAL derived table must be INNER, LEFT or CROSS");
                }

                // A bare identifier is a table leaf too: the parser never builds one here, but the stored
                // body of a view does, because it drops an alias that repeats the table's name.
                if (leftAst.nodeType is not (NodeType.TableReference or NodeType.DerivedTableReference or NodeType.TableFunctionReference
                        or NodeType.WorkTableReference or NodeType.Identifier or NodeType.IdentifierWithOpts))
                {
                    throw new CamusDBException(
                        CamusDBErrorCodes.FeatureNotSupported,
                        "A RIGHT JOIN whose left operand is another join is not supported; " +
                        "rewrite it as a LEFT JOIN with the preserved table on the left");
                }

                return new JoinSource(
                    CreateQuerySource(rightAst),
                    CreateQuerySource(leftAst),
                    JoinKind.LeftOuter,
                    joinAst.extendedOne!,
                    OperandsSwapped: true);

            case JoinAstKind.Kind.Cross:
                return new JoinSource(
                    CreateQuerySource(leftAst),
                    CreateQuerySource(rightAst),
                    JoinKind.Inner,
                    CommaJoinNormalizer.CreateCrossJoinOnPredicate());

            default:
                return new JoinSource(
                    CreateQuerySource(leftAst),
                    CreateQuerySource(rightAst),
                    JoinKind.Inner,
                    joinAst.extendedOne!);
        }
    }

    private static TableSource CreateTableSource(NodeAst tableAst)
    {
        if (tableAst.nodeType == NodeType.TableReference)
        {
            string tableName = tableAst.leftAst!.yytext!;
            string? alias = tableAst.rightAst?.yytext;
            NodeAst? hintAst = tableAst.extendedOne;
            string? forcedIndex = hintAst is not null ? GetForcedIndex(hintAst) : null;
            CacheHintOptions? cacheHint = hintAst is not null ? ExtractCacheHint(hintAst) : null;

            return new TableSource(tableName, alias, forcedIndex, cacheHint);
        }

        return tableAst.nodeType switch
        {
            NodeType.Identifier => new TableSource(tableAst.yytext!),
            NodeType.IdentifierWithOpts => new TableSource(
                tableAst.leftAst!.yytext!,
                Alias: null,
                ForcedIndexName: GetForcedIndex(tableAst)),
            _ => throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid table reference"),
        };
    }

    private static DerivedTableSource CreateDerivedTableSource(NodeAst derivedAst)
    {
        if (derivedAst.leftAst is null || derivedAst.rightAst?.yytext is null)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "Derived table requires a subquery and alias");
        }

        SelectQuery innerQuery = new SelectQueryCreator().CreateSelectQuery(derivedAst.leftAst);

        // Only view expansion puts a hint here — there is no syntax for one on a hand-written derived
        // table — and only a cache hint survives that far; an index hint on a view is refused outright.
        CacheHintOptions? cacheHint = derivedAst.extendedOne is not null
            ? ExtractCacheHint(derivedAst.extendedOne)
            : null;

        // Set only by view expansion; a hand-written derived table has no owner and runs as the caller.
        string? ownerId = derivedAst.extendedTwo?.yytext;
        string? ownerName = derivedAst.extendedTwo?.leftAst?.yytext;

        return new DerivedTableSource(innerQuery, derivedAst.rightAst.yytext, cacheHint, ownerName, ownerId)
        {
            ViewId = derivedAst.extendedTwo?.rightAst?.yytext,
            ViewName = derivedAst.extendedTwo?.rightAst?.leftAst?.yytext,
            ViewBody = derivedAst.extendedTwo?.rightAst is null ? null : derivedAst.leftAst,
            ColumnAliases = derivedAst.extendedThree is { } columns ? ColumnAliasNames(columns) : null,
            ComputedOnce = derivedAst.extendedFour,
            LateralBody = LateralAst.IsLateral(derivedAst) ? derivedAst.leftAst : null,
            ValuesRowCount = ValuesAst.IsValues(derivedAst) ? ValuesAst.RowCount(derivedAst) : null,
        };
    }

    /// <summary>The names of a column-alias list, in written order. The list is left-deep, so the walk follows the left spine.</summary>
    private static string[] ColumnAliasNames(NodeAst list)
    {
        List<string> names = [];
        NodeAst node = list;

        while (node.nodeType == NodeType.IdentifierList)
        {
            names.Add(node.rightAst!.yytext!);
            node = node.leftAst!;
        }

        names.Add(node.yytext!);
        names.Reverse();
        return names.ToArray();
    }

    /// <summary>
    /// Turns the FROM slot of a set operation's Select wrapper into a derived table over a
    /// <see cref="SetOperationSource"/> (see that type for why it is not a relation kind of its own).
    /// Each operand becomes a complete <see cref="SelectQuery"/> of its own.
    /// </summary>
    private static DerivedTableSource CreateSetOperationSource(NodeAst setOperationAst)
    {
        SetOperationKind kind = SetOperationAst.KindOf(setOperationAst) switch
        {
            SetOperationAst.Union => SetOperationKind.Union,
            SetOperationAst.Intersect => SetOperationKind.Intersect,
            SetOperationAst.Except => SetOperationKind.Except,
            _ => throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Unknown set operation '{setOperationAst.yytext}'"),
        };

        SelectQuery left = CreateSetOperationOperand(setOperationAst.leftAst, setOperationAst.yytext);
        SelectQuery right = CreateSetOperationOperand(setOperationAst.rightAst, setOperationAst.yytext);

        // The UNION of a recursive CTE takes the work table that its recursive term reads.
        RecursiveWorkTable? workTable = setOperationAst.extendedOne is { nodeType: NodeType.RecursiveCte } marker
            ? AttachWorkTable(left, right, marker)
            : null;

        SetOperationSource setOperation = new(kind, SetOperationAst.IsAll(setOperationAst), left, right)
        {
            WorkTable = workTable,
        };

        SelectQuery shell = new(setOperation, [new ProjectionItem(NodeAst.ExprAllFields, null)]);
        return new DerivedTableSource(shell, SetOperationSource.DerivedAlias);
    }

    /// <summary>
    /// A derived table over the work table of a recursive CTE (see <see cref="WorkTableSource"/>), with
    /// the alias that the reference wrote, or the CTE name. The work table is new: the recursive UNION
    /// around the reference takes it when the creator builds that UNION.
    /// </summary>
    private static DerivedTableSource CreateWorkTableSource(NodeAst workTableAst)
    {
        string name = workTableAst.leftAst!.yytext!;
        WorkTableSource source = new(new RecursiveWorkTable(name));
        SelectQuery shell = new(source, [new ProjectionItem(NodeAst.ExprAllFields, null)]);

        return new DerivedTableSource(shell, workTableAst.rightAst?.yytext ?? name);
    }

    /// <summary>
    /// The work table that the recursive term <paramref name="recursiveTerm"/> reads, given to the UNION
    /// that <paramref name="marker"/> marks. The creator builds a query from the inside out, so a recursive
    /// CTE written inside this term took its own work table already, and a work table that is taken is
    /// passed over. The parser leaves exactly one reference to the CTE in a relation of the term.
    /// </summary>
    private static RecursiveWorkTable AttachWorkTable(SelectQuery nonRecursiveTerm, SelectQuery recursiveTerm, NodeAst marker)
    {
        string name = marker.yytext!;
        Stack<QuerySource> pending = new();
        pending.Push(recursiveTerm.Source);

        while (pending.TryPop(out QuerySource? source))
        {
            switch (source)
            {
                case DerivedTableSource { WorkTable: { } work }:
                    if (!work.Table.IsAttached && string.Equals(work.Table.Name, name, StringComparison.OrdinalIgnoreCase))
                    {
                        work.Table.IsAttached = true;
                        work.Table.NonRecursiveTerm = nonRecursiveTerm;
                        work.Table.ColumnAliases = marker.leftAst is { } columns ? ColumnAliasNames(columns) : null;
                        return work.Table;
                    }
                    break;

                case DerivedTableSource derived:
                    pending.Push(derived.Query.Source);
                    break;

                case JoinSource join:
                    pending.Push(join.Right);
                    pending.Push(join.Left);
                    break;

                case SetOperationSource setOperation:
                    pending.Push(setOperation.Right.Source);
                    pending.Push(setOperation.Left.Source);
                    break;
            }
        }

        throw new CamusDBException(
            CamusDBErrorCodes.InvalidInternalOperation,
            $"The recursive term of query '{name}' has no reference to it");
    }

    /// <summary>
    /// Builds one operand of a set operation.
    ///
    /// <para><b>No AS OF SYSTEM TIME.</b> Every operand reads in the one snapshot of the statement, so
    /// an operand with its own snapshot is refused rather than read at a second point in time.</para>
    ///
    /// <para><b>A FROM-less operand gets a one-row source.</b> <c>SELECT 1</c> as a statement runs on
    /// its own path, but an operand must run through the bound-query path like every other one, so it
    /// becomes <c>SELECT 1 FROM *single_row*()</c> (see <see cref="SingleRowTableFunction"/>). A
    /// <c>*</c> there has nothing to expand and is refused, as it is for the statement form.</para>
    /// </summary>
    private static SelectQuery CreateSetOperationOperand(NodeAst? operandAst, string? operatorText)
    {
        if (operandAst is null || operandAst.nodeType != NodeType.Select || operandAst.leftAst is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Each operand of {operatorText} must be a SELECT");

        if (operandAst.extendedSeven is not null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidAsOfSystemTime,
                $"AS OF SYSTEM TIME is not supported on an operand of {operatorText}; " +
                "every operand reads in the snapshot of the statement");

        if (operandAst.rightAst is not null)
            return new SelectQueryCreator().CreateSelectQuery(operandAst);

        List<ProjectionItem> projections = [];
        CollectProjectionItems(operandAst.leftAst, projections);

        foreach (ProjectionItem projection in projections)
        {
            if (QueryExpressionClassifier.UnwrapAlias(projection.Expression).nodeType == NodeType.ExprAllFields)
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "SELECT * requires a FROM clause");
        }

        return new SelectQueryCreator().CreateSelectQuery(WithSingleRowSource(operandAst, operandAst.extendedOne));
    }

    /// <summary>The same FROM-less SELECT with <see cref="SingleRowTableFunction"/> as its FROM and the given WHERE.</summary>
    private static NodeAst WithSingleRowSource(NodeAst fromless, NodeAst? where)
    {
        NodeAst singleRow = new(
            NodeType.TableFunctionReference,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, SingleRowTableFunction.InternalName),
            null, null, null, null, null, null, null);

        return new NodeAst(
            NodeType.Select,
            fromless.leftAst,
            singleRow,
            where,
            fromless.extendedTwo,
            fromless.extendedThree,
            fromless.extendedFour,
            fromless.extendedFive,
            fromless.yytext,
            fromless.extendedSix,
            null);
    }

    /// <summary>
    /// The planned form of each SELECT with no FROM that runs over one row, per parse tree. The tree comes from
    /// the parser cache, and the bound-query cache keys on the planned tree, so a repeat of the statement
    /// must get the same planned tree or it never hits that cache.
    /// </summary>
    private static readonly ConditionalWeakTable<NodeAst, NodeAst> OneRowSources = new();

    /// <summary>
    /// Gives a <c>SELECT … WHERE</c> with no FROM the one-row source that the set-operation operands use,
    /// and returns every other SELECT as it is.
    ///
    /// <para><b>Why the bound-query path.</b> A plain FROM-less SELECT evaluates its projections once,
    /// with no binding. A WHERE needs what that path does not have: a check that the condition is
    /// boolean, a condition that decides whether the projections run at all, and a declared column type
    /// when no row exists to read it from. The bound path has all of them.</para>
    ///
    /// <para><b>The condition must be boolean,</b> as for the WHERE of a table: TRUE keeps the row, FALSE
    /// and NULL drop it, and any other type is an error, as in PostgreSQL.</para>
    ///
    /// <para><b>A sequence call is refused in this form,</b> as it is in the projection of any relation:
    /// a statement must know how many values it draws before the condition decides.</para>
    /// </summary>
    internal static NodeAst BindFromlessWhere(NodeAst select)
    {
        if (select.nodeType != NodeType.Select || select.rightAst is not null || select.extendedOne is null)
            return select;

        return WithOneRowSource(select);
    }

    /// <summary>
    /// The same SELECT with the one-row source as its FROM. The refusals here are the rule of the FROM-less
    /// form, so a subquery, a view body and a statement with a WHERE follow one rule: <c>*</c> has nothing to
    /// expand, and an aggregate is refused.
    ///
    /// <para>The AST of the parser stays FROM-less for everything that reads the statement as written, such
    /// as a stored view body, because the one-row source has no SQL spelling. Only the planned form has it.</para>
    /// </summary>
    internal static NodeAst WithOneRowSource(NodeAst select)
    {
        return OneRowSources.GetValue(select, static fromless =>
        {
            List<ProjectionItem> projections = [];
            CollectProjectionItems(fromless.leftAst!, projections);

            foreach (ProjectionItem projection in projections)
            {
                if (QueryExpressionClassifier.UnwrapAlias(projection.Expression).nodeType == NodeType.ExprAllFields)
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "SELECT * requires a FROM clause");

                if (QueryExpressionClassifier.IsAggregateProjection(projection.Expression)
                    || QueryExpressionClassifier.IsCompoundAggregateProjection(projection.Expression))
                {
                    throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Aggregate functions require a FROM clause");
                }
            }

            return WithSingleRowSource(fromless, fromless.extendedOne);
        });
    }

    /// <summary>
    /// The ORDER BY of a set operation. Each item must be an output column name or an output
    /// position, as in PostgreSQL: the input columns of the operands are gone by the time the
    /// combined rows are sorted, and an expression over the output columns is refused too, so the
    /// rule stays the one a reader of the standard expects. A position stays an
    /// <see cref="NodeType.Integer"/> node until the output columns are bound.
    /// </summary>
    private static IReadOnlyList<OrderByItem>? CreateSetOperationOrderBy(NodeAst? orderByAst)
    {
        if (orderByAst is null)
            return null;

        List<OrderByItem> items = [];
        Stack<NodeAst> pending = new();
        pending.Push(orderByAst);

        // Left before right, so the items keep the order they were written in.
        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            if (node.nodeType == NodeType.IdentifierList)
            {
                if (node.rightAst is not null)
                    pending.Push(node.rightAst);

                if (node.leftAst is not null)
                    pending.Push(node.leftAst);

                continue;
            }

            OrderType direction = node.nodeType == NodeType.SortDesc ? OrderType.Descending : OrderType.Ascending;
            NodeAst expression = node.nodeType is NodeType.SortAsc or NodeType.SortDesc ? node.leftAst! : node;

            bool isOutputName = expression.nodeType == NodeType.Identifier
                                && expression.yytext is { Length: > 0 } name
                                && !name.Contains('.');

            if (!isOutputName && expression.nodeType != NodeType.Integer)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "ORDER BY on the result of UNION, INTERSECT or EXCEPT must name an output column or its " +
                    "position; to sort by an expression, wrap the set operation in a derived table");

            items.Add(new OrderByItem(expression, direction));
        }

        return items;
    }

    /// <summary>
    /// Turns <c>FROM fn(args) [AS alias[(column)]]</c> into a derived table over a
    /// <see cref="TableFunctionSource"/> (see that type for why it is not a relation kind of its own).
    ///
    /// <para><b>Alias rule.</b> A function with one output column names both the relation and the
    /// column after its alias, as PostgreSQL does: <c>generate_series(1, 3) AS i</c> exposes the column
    /// <c>i</c>, reachable as <c>i</c> or <c>i.i</c>. With no alias, both take the function's name.
    /// <c>AS t(n)</c> names the relation <c>t</c> and the column <c>n</c>. A function that names its own
    /// column (an extension's <c>Column = "word"</c>) keeps that name unless the alias renames it.</para>
    ///
    /// <para><b>Arguments.</b> A call whose arguments name a column reads the items to its left, so the
    /// parser wraps it in a <c>LATERAL</c> derived table (<see cref="LateralAst.FunctionInFrom"/>) and marks
    /// the call inside it; only that marked call may name a column here. A subquery argument is refused.
    /// Everything else (literals, parameters, operators, scalar function calls) is evaluated once, before
    /// the first row of each run.</para>
    /// </summary>
    private static DerivedTableSource CreateTableFunctionSource(NodeAst functionAst)
    {
        string name = functionAst.leftAst!.yytext!;

        List<NodeAst> arguments = new();
        CollectFunctionArguments(functionAst.rightAst, arguments);

        TableFunction function = TableFunctionRegistry.Resolve(name, arguments.Count);

        // The call inside a LATERAL derived table may name the columns of the items to its left; the bind
        // of that derived table replaces each such name with the left row's value.
        bool argumentsMayNameColumns = LateralAst.IsLateralFunction(functionAst);

        foreach (NodeAst argument in arguments)
            RejectNonConstantArgument(function.Name, argument, argumentsMayNameColumns);

        string? alias = functionAst.extendedOne?.yytext;

        List<NodeAst> columnAliases = new();
        CollectFunctionArguments(functionAst.extendedTwo, columnAliases, NodeType.IdentifierList);

        int outputCount = function.OutputColumns?.Count ?? 1;
        if (columnAliases.Count > outputCount)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{function.Name} returns {outputCount} column{(outputCount == 1 ? "" : "s")}, but the alias names {columnAliases.Count} columns");
        }

        string relationName = alias ?? function.Name;

        // A column alias list renames the output columns from the left, as in PostgreSQL. A
        // one-column function with no column alias names its column after the relation.
        string[] columnNames = new string[outputCount];
        for (int i = 0; i < outputCount; i++)
        {
            columnNames[i] = i < columnAliases.Count
                ? columnAliases[i].yytext!
                : function.OutputColumns is { } columns ? columns[i].Name : function.DefaultColumnName ?? relationName;
        }

        TableFunctionSource call = new(function.Name, arguments, columnNames);

        List<ProjectionItem> projections = new(outputCount);
        foreach (string columnName in columnNames)
            projections.Add(new ProjectionItem(new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, columnName), columnName));

        SelectQuery shell = new(call, projections);
        return new DerivedTableSource(shell, relationName);
    }

    /// <summary>
    /// Flattens a left-recursive list (<paramref name="listType"/> nodes whose left child is the rest of
    /// the list) into call order. Iterative, because the spine is one node deep per element.
    /// </summary>
    private static void CollectFunctionArguments(
        NodeAst? listAst,
        List<NodeAst> output,
        NodeType listType = NodeType.ExprArgumentList)
    {
        NodeAst? node = listAst;

        while (node is not null && node.nodeType == listType)
        {
            output.Add(node.rightAst!);
            node = node.leftAst;
        }

        if (node is not null)
            output.Add(node);

        output.Reverse();
    }

    private static void RejectNonConstantArgument(string functionName, NodeAst argument, bool mayNameColumns)
    {
        Stack<NodeAst> pending = new();
        pending.Push(argument);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            switch (node.nodeType)
            {
                case NodeType.Identifier when mayNameColumns:
                    continue;

                case NodeType.Identifier:
                    throw new CamusDBException(
                        CamusDBErrorCodes.FeatureNotSupported,
                        $"An argument of {functionName} in FROM references the column '{node.yytext}'; " +
                        "arguments that read another relation (LATERAL) are not supported");

                case NodeType.ExprScalarSubquery or NodeType.ExprExistsSubquery or NodeType.ExprInSubquery
                    or NodeType.ExprNotInSubquery or NodeType.Select:
                    throw new CamusDBException(
                        CamusDBErrorCodes.FeatureNotSupported,
                        $"An argument of {functionName} in FROM cannot be a subquery");

                case NodeType.ExprFuncCall:
                    // The left child is the function's own name, not a column.
                    PushChild(pending, node.rightAst);
                    continue;

                case NodeType.ExprCast:
                    // The right child is the target type, which may be an identifier node.
                    PushChild(pending, node.leftAst);
                    continue;
            }

            PushChild(pending, node.leftAst);
            PushChild(pending, node.rightAst);
            PushChild(pending, node.extendedOne);
            PushChild(pending, node.extendedTwo);
            PushChild(pending, node.extendedThree);
            PushChild(pending, node.extendedFour);
            PushChild(pending, node.extendedFive);
            PushChild(pending, node.extendedSix);
            PushChild(pending, node.extendedSeven);
        }
    }

    private static void PushChild(Stack<NodeAst> pending, NodeAst? child)
    {
        if (child is not null)
            pending.Push(child);
    }

    private static string? GetForcedIndex(NodeAst rightAst)
    {
        if (rightAst.nodeType != NodeType.IdentifierWithOpts)
            return null;

        if (!rightAst.rightAst!.yytext!.Equals("FORCE_INDEX", StringComparison.InvariantCultureIgnoreCase))
            return null;

        string index = rightAst.extendedOne!.yytext!;
        return index.Equals("pk", StringComparison.InvariantCultureIgnoreCase)
            ? CamusDBConstants.PrimaryKeyInternalName
            : index;
    }

    private static IReadOnlyList<ProjectionItem> CreateProjections(NodeAst projectionAst)
    {
        List<ProjectionItem> projections = new();
        CollectProjectionItems(projectionAst, projections);
        return projections;
    }

    private static void CollectProjectionItems(NodeAst ast, List<ProjectionItem> projections)
    {
        if (ast.nodeType == NodeType.IdentifierList)
        {
            if (ast.leftAst is not null)
                CollectProjectionItems(ast.leftAst, projections);

            if (ast.rightAst is not null)
                CollectProjectionItems(ast.rightAst, projections);

            return;
        }

        // A statement entry point writes out each t.* before a query is built (QualifiedStarExpander).
        // One that is left came through a path that does not, and no later stage can read it.
        if (ast.nodeType == NodeType.ExprQualifiedAllFields)
            throw new CamusDBException(
                CamusDBErrorCodes.FeatureNotSupported,
                $"'{ast.yytext}.*' cannot be used in this statement; list the columns of '{ast.yytext}'");

        NodeAst item = NameScalarSubquery(ast);
        projections.Add(new ProjectionItem(item, TryGetProjectionOutputName(item)));
    }

    /// <summary>
    /// Gives a select-list item that is a bare scalar subquery the name of its single column, as an
    /// alias: <c>SELECT (SELECT 5 AS id)</c> reads as <c>SELECT (SELECT 5 AS id) AS id</c>, as in
    /// PostgreSQL (<see cref="QueryProjectionResolver.ScalarSubqueryColumnName"/>). The name must be an
    /// alias here, because the subquery rewrite replaces the subquery node with its value before the
    /// output is named, and an alias over the value keeps the name. An item whose subquery column has no
    /// name stays as it is and keeps its position as its name. The parse tree is shared and is not
    /// changed: the alias is a new node over the same subquery node.
    /// </summary>
    private static NodeAst NameScalarSubquery(NodeAst ast)
    {
        if (ast.nodeType != NodeType.ExprScalarSubquery
            || QueryProjectionResolver.ScalarSubqueryColumnName(ast) is not { } name)
            return ast;

        return new NodeAst(
            NodeType.ExprAlias,
            ast,
            new NodeAst(NodeType.Identifier, null, null, null, null, null, null, null, name),
            null, null, null, null, null, null);
    }

    private static string? TryGetProjectionOutputName(NodeAst ast)
    {
        return ast.nodeType switch
        {
            NodeType.ExprAlias => ast.rightAst?.yytext,
            NodeType.Identifier => ast.yytext,
            _ => null,
        };
    }

    private static IReadOnlyList<NodeAst>? CreateGroupBy(
        NodeAst? groupByAst,
        IReadOnlyList<ProjectionItem> projections)
    {
        if (groupByAst is null)
            return null;

        if (groupByAst.nodeType != NodeType.GroupBy || groupByAst.leftAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid GROUP BY clause");

        List<NodeAst> expressions = new();
        CollectGroupByExpressions(groupByAst.leftAst, expressions, projections);

        if (expressions.Count == 0)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "GROUP BY requires at least one expression");

        return expressions;
    }

    private static void CollectGroupByExpressions(
        NodeAst ast,
        List<NodeAst> expressions,
        IReadOnlyList<ProjectionItem> projections)
    {
        if (ast.nodeType == NodeType.ExprList)
        {
            if (ast.leftAst is not null)
                CollectGroupByExpressions(ast.leftAst, expressions, projections);

            if (ast.rightAst is not null)
                CollectGroupByExpressions(ast.rightAst, expressions, projections);

            return;
        }

        NodeAst expression = ResolveSelectOrdinal(ast, projections, "GROUP BY");

        if (QueryExpressionClassifier.IsAggregateProjection(expression)
            || QueryExpressionClassifier.IsCompoundAggregateProjection(expression))
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "GROUP BY ordinal cannot reference an aggregate projection");
        }

        expressions.Add(expression);
    }

    private static BoundPredicate? CreateHaving(NodeAst? havingAst)
    {
        if (havingAst is null)
            return null;

        if (havingAst.nodeType != NodeType.Having || havingAst.leftAst is null)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "Invalid HAVING clause");

        return new BoundPredicate(havingAst.leftAst);
    }

    private static IReadOnlyList<OrderByItem>? CreateOrderBy(
        NodeAst? orderByAst,
        IReadOnlyList<ProjectionItem> projections)
    {
        if (orderByAst is null)
            return null;

        List<OrderByItem> orderItems = new();
        CollectOrderByItems(orderByAst, orderItems, projections);
        return orderItems;
    }

    private static void CollectOrderByItems(
        NodeAst orderByAst,
        List<OrderByItem> orderItems,
        IReadOnlyList<ProjectionItem> projections)
    {
        switch (orderByAst.nodeType)
        {
            case NodeType.Identifier:
            case NodeType.Integer:
                orderItems.Add(CreateOrderByItem(orderByAst, OrderType.Ascending, projections));
                return;

            case NodeType.SortAsc:
                orderItems.Add(CreateOrderByItem(orderByAst.leftAst!, OrderType.Ascending, projections));
                return;

            case NodeType.SortDesc:
                orderItems.Add(CreateOrderByItem(orderByAst.leftAst!, OrderType.Descending, projections));
                return;

            case NodeType.IdentifierList:
                if (orderByAst.leftAst is not null)
                    CollectOrderByItems(orderByAst.leftAst, orderItems, projections);

                if (orderByAst.rightAst is not null)
                    CollectOrderByItems(orderByAst.rightAst, orderItems, projections);

                return;

            default:
                orderItems.Add(CreateOrderByItem(orderByAst, OrderType.Ascending, projections));
                return;
        }
    }

    /// <summary>
    /// One ORDER BY item. A position counts output columns, as in PostgreSQL. A position before the
    /// first <c>*</c> names one item, so it resolves here as before. A position at or after the first
    /// <c>*</c> depends on how many columns the <c>*</c> puts out, which only the bound sources tell,
    /// so it stays a position for the binder (see <see cref="OrderByItem.OutputPosition"/>).
    /// </summary>
    private static OrderByItem CreateOrderByItem(
        NodeAst expression,
        OrderType direction,
        IReadOnlyList<ProjectionItem> projections)
    {
        if (expression.nodeType == NodeType.Integer
            && int.TryParse(expression.yytext, out int position)
            && FirstStarIndex(projections) is int star
            && position > star)
        {
            return new OrderByItem(expression, direction) { OutputPosition = position };
        }

        return new OrderByItem(ResolveSelectOrdinal(expression, projections, "ORDER BY"), direction);
    }

    /// <summary>The 0-based index of the first <c>*</c> item of the select list, or null when it has none.</summary>
    private static int? FirstStarIndex(IReadOnlyList<ProjectionItem> projections)
    {
        for (int i = 0; i < projections.Count; i++)
        {
            if (QueryExpressionClassifier.UnwrapAlias(projections[i].Expression).nodeType == NodeType.ExprAllFields)
                return i;
        }

        return null;
    }

    private static NodeAst ResolveSelectOrdinal(
        NodeAst expression,
        IReadOnlyList<ProjectionItem> projections,
        string clauseName)
    {
        if (expression.nodeType != NodeType.Integer)
            return expression;

        if (!int.TryParse(expression.yytext, out int ordinal) || ordinal < 1 || ordinal > projections.Count)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{clauseName} position {expression.yytext} is out of range");
        }

        NodeAst projection = QueryExpressionClassifier.UnwrapAlias(projections[ordinal - 1].Expression);

        if (projection.nodeType == NodeType.ExprAllFields)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{clauseName} position {ordinal} cannot reference *");
        }

        return projection;
    }

    // ─────────────────────────────────────────────────────────────────────────
    // Cache hint extraction
    // ─────────────────────────────────────────────────────────────────────────

    /// <summary>
    /// Scans the <paramref name="source"/> tree for <see cref="TableSource"/> nodes that carry
    /// a cache hint. Returns null when none are found, the single hint when exactly one is present,
    /// and throws when multiple distinct table sources carry hints (only one hint per SELECT is
    /// allowed for v1).
    /// </summary>
    private static CacheHintOptions? ExtractQueryCacheHint(QuerySource source)
    {
        List<CacheHintOptions> found = new();
        CollectCacheHints(source, found);

        if (found.Count == 0)
            return null;

        if (found.Count > 1)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "A SELECT may carry at most one {cache=...} hint.");

        return found[0];
    }

    private static void CollectCacheHints(QuerySource source, List<CacheHintOptions> found)
    {
        switch (source)
        {
            case TableSource { CacheHint: { } hint }:
                found.Add(hint);
                break;

            case JoinSource js:
                CollectCacheHints(js.Left, found);
                CollectCacheHints(js.Right, found);
                break;

            case DerivedTableSource dts:
                if (dts.CacheHint is { } derivedHint)
                    found.Add(derivedHint);
                CollectCacheHints(dts.Query.Source, found);
                break;
        }
    }

    /// <summary>
    /// Extracts a <see cref="CacheHintOptions"/> from a <see cref="NodeType.CacheHint"/> AST node.
    /// Returns null for any other node type (including <see cref="NodeType.IdentifierWithOpts"/>
    /// which belongs to FORCE_INDEX hints).
    /// </summary>
    private static CacheHintOptions? ExtractCacheHint(NodeAst hintAst)
    {
        if (hintAst.nodeType != NodeType.CacheHint)
            return null;

        // Cache-family names are case-insensitive: fold to lower-case here so a name is matched
        // and evicted case-insensitively regardless of the case written in the hint. (The parser no
        // longer folds identifiers; this hint is a cache label, not a schema identifier, so it is
        // normalized at its own boundary — the eviction path lower-cases the name to match.)
        string cacheName = hintAst.yytext!.ToLowerInvariant();
        int? ttlMs = null;
        bool isStrict = false;

        if (hintAst.leftAst is not null)
            CollectCacheHintOptions(hintAst.leftAst, ref ttlMs, ref isStrict);

        return new CacheHintOptions(cacheName, ttlMs, isStrict);
    }

    private static void CollectCacheHintOptions(NodeAst node, ref int? ttlMs, ref bool isStrict)
    {
        if (node.nodeType == NodeType.ExprList)
        {
            if (node.leftAst is not null)
                CollectCacheHintOptions(node.leftAst, ref ttlMs, ref isStrict);

            if (node.rightAst is not null)
                CollectCacheHintOptions(node.rightAst, ref ttlMs, ref isStrict);

            return;
        }

        if (node.nodeType == NodeType.String && node.yytext == "strict")
        {
            isStrict = true;
        }
        else if (node.nodeType == NodeType.Integer && node.yytext is not null)
        {
            // The grammar already validates and normalises the TTL to milliseconds in [1, int.MaxValue],
            // so int.TryParse should always succeed here. We keep the failure branch as a safeguard
            // against internal misuse (e.g. a CacheHint node constructed in tests without going through
            // the grammar).
            if (!int.TryParse(node.yytext, out int ms) || ms <= 0)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInput,
                    "ttl value must be between 1 and " + int.MaxValue + " (ms); got: " + node.yytext);
            ttlMs = ms;
        }
    }
}
