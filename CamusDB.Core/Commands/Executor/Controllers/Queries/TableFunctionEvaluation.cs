
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Evaluates the arguments of a function in <c>FROM</c> (see <see cref="TableFunctionSource"/>), for the
/// leaf scan that streams its rows and for the planner that needs its row count, and picks the variant of
/// the function that runs the call (see <see cref="TableFunction.ForArgumentTypes"/>).
/// </summary>
internal static class TableFunctionEvaluation
{
    /// <summary>
    /// The variant of <paramref name="function"/> for the static types of the arguments of
    /// <paramref name="call"/>, for the binder. The types come from the statement only: a parameter, whose
    /// value can differ on the next execution of a cached plan, has no type here.
    /// </summary>
    public static TableFunction ForStaticArgumentTypes(TableFunction function, TableFunctionSource call)
    {
        ColumnType[] types = new ColumnType[call.Arguments.Count];

        for (int i = 0; i < types.Length; i++)
            types[i] = StaticType(call.Arguments[i]);

        return function.ForArgumentTypes(types);
    }

    /// <summary>
    /// The variant of the function that makes the rows of <paramref name="source"/>: the one the binder
    /// picked, found again from the type it declared for the column.
    /// </summary>
    public static TableFunction Resolve(BoundDerivedTableSource source, TableFunctionSource call)
    {
        TableFunction function = TableFunctionRegistry.Resolve(call.FunctionName, call.Arguments.Count);

        return function.OutputColumns is null && source.Columns.Count == 1
            ? function.ForOutputType(source.Columns[0].Type)
            : function;
    }

    /// <summary>
    /// The static type of an argument, or <see cref="ColumnType.Null"/> when the statement does not show
    /// it. An amount times an interval, and an interval divided by an amount, is an interval for every
    /// amount the evaluator accepts, so <c>INTERVAL @n DAY</c> (which is <c>@n * '1 day'::interval</c>)
    /// keeps the interval type when its amount is a parameter.
    /// </summary>
    private static ColumnType StaticType(NodeAst argument)
    {
        if (ConditionalResultTypes.TypeOf(argument, lookup: null, ConditionalResultTypes.CallTyping.BuiltIn) is { } type)
            return type.Type;

        NodeAst target = QueryExpressionClassifier.UnwrapAlias(argument);

        bool scaled = target.nodeType == NodeType.ExprMult && (IsInterval(target.leftAst) || IsInterval(target.rightAst))
                      || target.nodeType == NodeType.ExprDiv && IsInterval(target.leftAst);

        return scaled ? ColumnType.Interval : ColumnType.Null;
    }

    private static bool IsInterval(NodeAst? node) =>
        node is not null
        && ConditionalResultTypes.TypeOf(node, lookup: null, ConditionalResultTypes.CallTyping.BuiltIn) is { Type: ColumnType.Interval };

    /// <summary>
    /// Evaluates every argument once, with the statement's parameters. The query creator already
    /// refused any argument that reads a column, so an empty row is the whole evaluation context.
    /// </summary>
    public static ColumnValue[] EvaluateArguments(TableFunctionSource call, Dictionary<string, ColumnValue>? parameters)
    {
        ColumnValue[] arguments = new ColumnValue[call.Arguments.Count];

        for (int i = 0; i < arguments.Length; i++)
            arguments[i] = SqlExecutor.EvalExpr(call.Arguments[i], QueryResultRow.EmptyRow, parameters);

        return arguments;
    }

    /// <summary>
    /// The exact row count of a function source when its arguments are constants, or null otherwise.
    /// <para>Only literal arguments are counted. A parameter would make a cached plan's estimate depend on
    /// the first execution's value, and a function call (<c>now()</c>, <c>nextval</c>) may read the clock
    /// or have an effect, which planning must not trigger. Such a leaf gets the default estimate.</para>
    /// </summary>
    public static long? TryCountRows(BoundDerivedTableSource source)
    {
        if (source.Source.Function is not { } call)
            return null;

        foreach (NodeAst argument in call.Arguments)
        {
            if (NodeAstWalk.Any(argument, static n => n.nodeType is NodeType.Placeholder or NodeType.ExprFuncCall))
                return null;
        }

        TableFunction function = Resolve(source, call);

        try
        {
            return function.CountRows(EvaluateArguments(call, null));
        }
        catch (CamusDBException)
        {
            // An argument that cannot be evaluated (an overflow in 1 + 9223372036854775807) fails the
            // statement when the rows are generated; planning only goes without an estimate.
            return null;
        }
    }
}
