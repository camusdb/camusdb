/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Transactions;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// A correlated subquery that runs through the whole bind pipeline once for each outer row, so every
/// form of SELECT can be its body: a join, a derived table, no FROM, an aggregate, HAVING, OFFSET, a
/// window function, or another subquery.
///
/// <para><b>How the outer row reaches the body.</b> Each name of the body that resolves to the outer query
/// is replaced, in a copy of the body tree, by a hidden placeholder (<see cref="ParameterPrefix"/> and a
/// number). The lexer accepts only letters, digits and underscores after <c>@</c>, so no statement can name
/// such a placeholder. For each outer row, <see cref="Outer"/> reads the outer values, <see cref="ParametersFor"/>
/// adds them to the statement parameters, and the body runs with those parameters. The same values key the
/// result cache of the caller (<see cref="CorrelatedResultCache{T}"/>). One placeholder stands for one
/// outer name, wherever the body writes it. A placeholder has the type of its outer column
/// (<see cref="SubqueryResultTypes.Remember"/>), so the static checks of the body see that type, as they
/// see the type of a column.</para>
///
/// <para><b>One bind or one bind for each row.</b> A bind runs each uncorrelated subquery of the body and
/// keeps its value. When no placeholder is inside a nested subquery, nothing that the bind runs depends on
/// the outer row: the body binds once here (<see cref="Bound"/>) and each row gets only a new query ticket.
/// Otherwise a nested subquery reads an outer value, so the body binds again for each row, and
/// <see cref="Bound"/> is null.</para>
///
/// <para><b>Errors do not depend on the rows.</b> This preparation always binds the body once, also when
/// no outer row reaches it: a real bind when it binds once, or a bind in the
/// <see cref="StoredDefinitionBind"/> flow, which runs no nested subquery and reads no row. So an unknown
/// name or a known type mismatch fails the statement over an empty outer table too.</para>
///
/// <para>An outer name inside a derived table or a set operation of the body is replaced too, see
/// <see cref="SubqueryScopeAnalyzer"/>, and so is an outer name in an argument of a table function in FROM.
/// A derived table is not a nested subquery here, so a body whose function reads an outer value still binds
/// once, and the function reads the placeholder value when it runs.</para>
/// </summary>
internal sealed class CorrelatedSubqueryBody
{
    /// <summary>The start of each hidden placeholder name.</summary>
    internal const string ParameterPrefix = "@#outer";

    private readonly SubqueryQueryExecutor executor;

    private readonly bool isExistsBody;

    /// <summary>True for the body of a <c>LATERAL</c> derived table, which returns rows of any number of
    /// columns. A body that binds again for each row runs through the entry point of a relation, so the
    /// check of one column does not apply to it.</summary>
    private readonly bool isRelationBody;

    /// <summary>The hidden placeholder name of each outer value, in the order of <see cref="Outer"/>.</summary>
    private readonly string[] parameterNames;

    /// <summary>The body, with a hidden placeholder for each outer name.</summary>
    public NodeAst Select { get; }

    /// <summary>
    /// The hidden placeholder name of each outer value, in the order of <see cref="Outer"/>: value <c>i</c> of
    /// <see cref="CorrelatedOuterValues.For(IReadOnlyDictionary{string, ColumnValue}, bool)"/> is the value of name <c>i</c>.
    /// </summary>
    internal IReadOnlyList<string> ParameterNames => parameterNames;

    /// <summary>Reads the outer values of the body from an outer row; see <see cref="CorrelatedResultCache{T}"/>.</summary>
    public CorrelatedOuterValues Outer { get; }

    /// <summary>
    /// True when two runs with the same outer values give the same result, so a
    /// <see cref="CorrelatedResultCache{T}"/> can keep it: the body has no volatile function and reads no hidden
    /// value of an enclosing query level.
    /// </summary>
    public bool ResultsCanBeKept { get; }

    /// <summary>The body bound for all its runs, or null when it binds again for each row.</summary>
    public SelectBindResult? Bound { get; }

    /// <summary>
    /// The body as the preparation checked it: the same binding as <see cref="Bound"/> when the body binds
    /// once, else a binding that ran no nested subquery. It gives the output columns of the body and must
    /// not run.
    /// </summary>
    public BoundSelectQuery Checked { get; }

    /// <summary>
    /// The static type of the one output column of a body that is not an EXISTS body, or null when the
    /// statement does not show it. The statement checks compare it as they compare the column of an
    /// uncorrelated subquery, see <see cref="SubqueryResultTypes"/>.
    /// </summary>
    public Models.ExpressionType? OutputType { get; }

    /// <summary>
    /// The type of a stored column for the one output column of a body that is not an EXISTS body:
    /// <see cref="OutputType"/>, else the type that the schema builder gives the column, as for an uncorrelated
    /// subquery (<see cref="SubqueryOutputType.DeclaredType"/>). The static rules give no type for an aggregate
    /// such as <c>MAX(v)</c>, and the result schema and <c>CREATE TABLE … AS SELECT</c> read this type for it. It
    /// can be the String fallback of the builder, so no statement check reads it.
    /// </summary>
    public Models.ExpressionType? DeclaredType { get; }

    private CorrelatedSubqueryBody(
        SubqueryQueryExecutor executor,
        bool isExistsBody,
        bool isRelationBody,
        NodeAst select,
        SelectBindResult? bound,
        BoundSelectQuery checkedBound,
        Models.ExpressionType? outputType,
        Models.ExpressionType? declaredType,
        string[] parameterNames,
        CorrelatedOuterValues outer,
        bool resultsCanBeKept)
    {
        this.executor = executor;
        this.isExistsBody = isExistsBody;
        this.isRelationBody = isRelationBody;
        Select = select;
        Bound = bound;
        Checked = checkedBound;
        OutputType = outputType;
        DeclaredType = declaredType;
        this.parameterNames = parameterNames;
        Outer = outer;
        ResultsCanBeKept = resultsCanBeKept;
    }

    /// <summary>
    /// Prepares <paramref name="select"/>, whose <paramref name="outerReferences"/> are the nodes that
    /// <see cref="SubqueryScopeAnalyzer.FindOuterReferencesAsync"/> returned for it. The bind runs under
    /// <paramref name="ticket"/>, with the statement parameters and no outer value: a stage that read an outer
    /// value at bind time would fail with an unknown placeholder, not use a wrong value.
    /// </summary>
    /// <param name="bodyQuery">The body as query creation made it, used only to type the outer names.</param>
    /// <param name="isExistsBody">True for the body of an EXISTS, whose output the pipeline can discard.</param>
    /// <param name="isRelationBody">True for the body of a <c>LATERAL</c> derived table, which returns rows
    /// of any number of columns. A body that is neither returns one column.</param>
    public static async Task<CorrelatedSubqueryBody> PrepareAsync(
        SubqueryQueryExecutor executor,
        DatabaseDescriptor database,
        NodeAst select,
        SelectQuery bodyQuery,
        IReadOnlyList<NodeAst> outerReferences,
        IReadOnlyList<BoundTableSource> outerSources,
        IReadOnlyList<BoundDerivedTableSource> outerDerivedSources,
        ExecuteSQLTicket ticket,
        bool isExistsBody,
        bool isRelationBody = false)
    {
        Substitution substitution = Substitute(select, bodyQuery, outerReferences, outerSources, outerDerivedSources);
        NodeAst substituted = substitution.Select;
        CorrelatedOuterValues outer = substitution.Outer;
        string[] parameterNames = substitution.ParameterNames;
        bool resultsCanBeKept = substitution.ResultsCanBeKept;

        SelectBindResult checkedBind;
        SelectBindResult? bound = null;

        // A value body returns one column, as an uncorrelated subquery must. A * (also the * over a set
        // operation) shows its column count only once it is bound.
        bool isValueBody = !isExistsBody && !isRelationBody;

        if (isValueBody)
            SubqueryQueryExecutor.ValidateSingleColumnProjection(bodyQuery);

        if (NestedSubqueryReadsOuterValue(substituted))
        {
            using (StoredDefinitionBind.Enter())
                checkedBind = await executor.BindForRunsAsync(database, substituted, ticket, isExistsBody).ConfigureAwait(false);
        }
        else
        {
            checkedBind = await executor.BindForRunsAsync(database, substituted, ticket, isExistsBody).ConfigureAwait(false);
            bound = checkedBind;
        }

        Models.ExpressionType? outputType = null;
        Models.ExpressionType? declaredType = null;

        if (isValueBody)
        {
            SubqueryQueryExecutor.ValidateSingleColumnOutput(checkedBind.Bound);

            outputType = SubqueryResultTypes.OutputTypeOf(checkedBind.Bound);
            declaredType = outputType ?? SubqueryQueryExecutor.DeclaredColumnType(checkedBind.Bound);
        }

        return new CorrelatedSubqueryBody(
            executor, isExistsBody, isRelationBody, substituted, bound, checkedBind.Bound, outputType, declaredType,
            parameterNames, outer, resultsCanBeKept);
    }

    /// <summary>
    /// The body with a hidden placeholder for each outer name, and the reader of the outer values.
    /// </summary>
    /// <param name="Select">A copy of the body in which each outer reference is a hidden placeholder.</param>
    /// <param name="Outer">Reads the value of each placeholder from an outer row.</param>
    /// <param name="ParameterNames">The placeholder name of each value of <paramref name="Outer"/>.</param>
    /// <param name="ResultsCanBeKept">See <see cref="CorrelatedSubqueryBody.ResultsCanBeKept"/>.</param>
    internal readonly record struct Substitution(
        NodeAst Select,
        CorrelatedOuterValues Outer,
        string[] ParameterNames,
        bool ResultsCanBeKept);

    /// <summary>
    /// Replaces each of <paramref name="outerReferences"/> in a copy of <paramref name="select"/> with a hidden
    /// placeholder that has the type of its outer column. It binds nothing and reads no row, so a bind for the
    /// schema only (a view definition) can use the copy, see <c>QueryBinder</c>.
    /// </summary>
    internal static Substitution Substitute(
        NodeAst select,
        SelectQuery bodyQuery,
        IReadOnlyList<NodeAst> outerReferences,
        IReadOnlyList<BoundTableSource> outerSources,
        IReadOnlyList<BoundDerivedTableSource> outerDerivedSources)
    {
        QueryRowNameResolver outerRowNames = new(outerSources, outerDerivedSources);
        ConditionalResultTypes.ColumnTypeLookup outerTypes = ConditionalResultTypes.LookupFor(
            new BoundSelectQuery(bodyQuery, outerSources, outerRowNames, outerDerivedSources),
            excludeOutputAliases: false);

        // One value for each distinct outer name, in the order of the reader; the placeholder of value i is
        // named ParameterPrefix + i.
        CorrelatedOuterValues outer = CorrelatedOuterValues.Create(outerReferences, outerSources, outerDerivedSources, outerRowNames);

        Dictionary<string, NodeAst> placeholders = new(StringComparer.OrdinalIgnoreCase);
        Dictionary<NodeAst, NodeAst> replacements = new(ReferenceEqualityComparer.Instance);
        string[] parameterNames = new string[outer.Names.Count];

        // A body inside another correlated body (a LATERAL derived table in a correlated subquery) already
        // holds the placeholders of the body around it, whose values come in with the statement parameters.
        // Its own placeholders take the next free numbers, so a value of this body cannot replace one of those.
        int first = NextFreePlaceholderNumber(select);

        for (int i = 0; i < outer.Names.Count; i++)
        {
            string name = outer.Names[i].yytext!;

            parameterNames[i] = ParameterPrefix + (first + i).ToString(System.Globalization.CultureInfo.InvariantCulture);
            placeholders[name] = SubqueryResultTypes.Remember(
                new NodeAst(NodeType.Placeholder, null, null, null, null, null, null, null, parameterNames[i]),
                outerTypes(name));
        }

        foreach (NodeAst reference in outerReferences)
            replacements[reference] = placeholders[reference.yytext!];

        NodeAst substituted = NodeAstWalk.Replace(select, replacements);

        bool resultsCanBeKept = CorrelatedResultCache<bool>.CanKeepResultsOf(
            substituted, new HashSet<NodeAst>(placeholders.Values, ReferenceEqualityComparer.Instance));

        return new Substitution(substituted, outer, parameterNames, resultsCanBeKept);
    }

    /// <summary>
    /// The rows of the body for <paramref name="outerRow"/>. A body that binds once gets a new query ticket
    /// for this row; any other body binds again, with this row's values. The body keeps the subquery
    /// executor that prepared it, because the operators that evaluate a filter are built before that
    /// executor exists.
    /// </summary>
    public IAsyncEnumerable<QueryResultRow> RunAsync(
        DatabaseDescriptor database,
        IReadOnlyDictionary<string, ColumnValue> outerRow,
        KvTransaction txnState,
        Dictionary<string, ColumnValue>? statementParameters,
        CancellationToken cancellationToken) =>
        RunAsync(database, Outer.For(outerRow), txnState, statementParameters, cancellationToken);

    /// <summary>
    /// The rows of the body for the outer values <paramref name="outerValues"/>, which <see cref="Outer"/> read
    /// from one outer row. A caller that keyed a <see cref="CorrelatedResultCache{T}"/> with them passes them
    /// here, so the row is read once.
    /// </summary>
    public IAsyncEnumerable<QueryResultRow> RunAsync(
        DatabaseDescriptor database,
        ColumnValue[] outerValues,
        KvTransaction txnState,
        Dictionary<string, ColumnValue>? statementParameters,
        CancellationToken cancellationToken)
    {
        CorrelatedRunProbe.CountRun();

        Dictionary<string, ColumnValue> parameters = ParametersFor(outerValues, statementParameters);

        if (Bound is { } bound)
            return executor.RunBoundAsync(database, bound, txnState, parameters, cancellationToken);

        if (isExistsBody)
            return executor.ExecuteExistsSelectAsync(database, Select, txnState, parameters, cancellationToken);

        return isRelationBody
            ? executor.ExecuteRelationSelectAsync(database, Select, txnState, parameters, cancellationToken)
            : executor.ExecuteSelectAsync(database, Select, txnState, parameters, cancellationToken);
    }

    /// <summary>
    /// The statement parameters and <paramref name="outerValues"/>, under their hidden placeholder names. A new
    /// dictionary for each row: the statement parameters are not changed, and a run that streams lazily keeps
    /// the values of its row. <see cref="LateralExpressionBody"/> evaluates a body with the same parameters, in
    /// a map that one join reuses (<see cref="LateralExpressionBody.ParameterBuffer"/>).
    /// </summary>
    internal Dictionary<string, ColumnValue> ParametersFor(
        ColumnValue[] outerValues,
        Dictionary<string, ColumnValue>? statementParameters)
    {
        // Sized for both sets, so the dictionary does not grow while it fills.
        Dictionary<string, ColumnValue> parameters = statementParameters is null
            ? new(parameterNames.Length)
            : new(statementParameters.Count + parameterNames.Length, statementParameters.Comparer);

        if (statementParameters is not null)
        {
            foreach (KeyValuePair<string, ColumnValue> parameter in statementParameters)
                parameters[parameter.Key] = parameter.Value;
        }

        for (int i = 0; i < parameterNames.Length; i++)
            parameters[parameterNames[i]] = outerValues[i];

        return parameters;
    }

    /// <summary>
    /// Writes <paramref name="outerValues"/> under their hidden placeholder names into <paramref name="parameters"/>,
    /// a map that <see cref="ParametersFor"/> built for an earlier row of the same statement execution. The
    /// statement parameters in it stay as they are.
    /// </summary>
    internal void SetOuterValues(Dictionary<string, ColumnValue> parameters, ColumnValue[] outerValues)
    {
        for (int i = 0; i < parameterNames.Length; i++)
            parameters[parameterNames[i]] = outerValues[i];
    }

    /// <summary>
    /// One more than the largest number of a hidden placeholder in <paramref name="select"/>, or 0 when it has
    /// none.
    /// </summary>
    private static int NextFreePlaceholderNumber(NodeAst select)
    {
        int next = 0;
        Stack<NodeAst> pending = new();
        pending.Push(select);

        while (pending.TryPop(out NodeAst? node))
        {
            if (IsHiddenPlaceholder(node)
                && int.TryParse(node.yytext.AsSpan(ParameterPrefix.Length), System.Globalization.NumberStyles.None,
                    System.Globalization.CultureInfo.InvariantCulture, out int number)
                && number >= next)
            {
                next = number + 1;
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

        return next;
    }

    /// <summary>
    /// True when a hidden placeholder is inside a nested subquery of <paramref name="select"/>. Then a
    /// bind runs a subquery that reads an outer value, and the body cannot bind once for all rows.
    /// </summary>
    internal static bool NestedSubqueryReadsOuterValue(NodeAst select)
    {
        Stack<NodeAst> pending = new();
        pending.Push(select);

        while (pending.TryPop(out NodeAst? node))
        {
            NodeAst? nested = node.nodeType switch
            {
                NodeType.ExprScalarSubquery or NodeType.ExprExistsSubquery => node.leftAst,
                NodeType.ExprInSubquery or NodeType.ExprNotInSubquery => node.rightAst,
                _ => null,
            };

            if (nested is not null && NodeAstWalk.Any(nested, static n => IsHiddenPlaceholder(n)))
                return true;

            foreach (NodeAst? child in (ReadOnlySpan<NodeAst?>)[
                node.leftAst, node.rightAst,
                node.extendedOne, node.extendedTwo, node.extendedThree, node.extendedFour,
                node.extendedFive, node.extendedSix, node.extendedSeven])
            {
                if (child is not null && !ReferenceEquals(child, nested))
                    pending.Push(child);
            }
        }

        return false;
    }

    /// <summary>True when <paramref name="node"/> is a hidden placeholder of an outer value (<see cref="ParameterPrefix"/>).</summary>
    internal static bool IsHiddenPlaceholder(NodeAst node) =>
        node.nodeType == NodeType.Placeholder
        && node.yytext is { } name
        && name.StartsWith(ParameterPrefix, StringComparison.Ordinal);
}
