
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Functions;

internal delegate ColumnValue ScalarFunctionEvaluatorDelegate(string calledName, IReadOnlyList<ColumnValue> arguments);

internal delegate ColumnType ScalarReturnTypeInferenceDelegate(IReadOnlyList<ColumnType> argumentTypes);

/// <summary>
/// Evaluator for a function whose result comes from the session rather than from its arguments. It
/// receives the statement's parameter dictionary, which is where the SQL entry points snapshot the
/// session (see <see cref="SessionScalarFunctions"/>).
/// </summary>
internal delegate ColumnValue ScalarSessionEvaluatorDelegate(string calledName, IReadOnlyDictionary<string, ColumnValue>? parameters);

/// <summary>
/// Evaluator for a function whose result depends on state the <b>statement</b> carries, and that
/// may change that state as it answers. It receives the arguments and the statement's parameter
/// dictionary, mutable, so a function that hands out one value of a reserved run can advance the
/// cursor in the same call.
///
/// <para>Distinct from <see cref="ScalarSessionEvaluatorDelegate"/>, which gets the parameters
/// read-only and no arguments. Splitting them keeps a session function unable to write the
/// dictionary by accident.</para>
/// </summary>
internal delegate ColumnValue ScalarStatementEvaluatorDelegate(
    string calledName, IReadOnlyList<ColumnValue> arguments, Dictionary<string, ColumnValue>? parameters);

/// <summary>
/// Evaluator for a function that decides which of its arguments run. It receives the argument nodes
/// instead of their values, so an argument that does not run raises no error and has no side effect.
/// The evaluator checks the argument count before it calls this delegate.
/// </summary>
internal delegate ColumnValue ScalarLazyEvaluatorDelegate(
    string calledName,
    IReadOnlyList<NodeAst> arguments,
    IReadOnlyDictionary<string, ColumnValue> row,
    Dictionary<string, ColumnValue>? parameters,
    QueryRowNameResolver? rowNameResolver,
    ScalarFunctionArguments.EvaluateExpressionDelegate evaluateExpression);

/// <summary>
/// Evaluator for a function that compares its arguments with each other and returns one of them.
/// <paramref name="declaredType"/> is the common type the statement shows for the call
/// (<see cref="Queries.ConditionalResultTypes.KnownResultType"/>), or null when it shows none. The values
/// alone do not show it: in a row where a DATETIME column is NULL,
/// only the string literals beside it remain, and they must compare as datetimes and not as text.
/// </summary>
internal delegate ColumnValue ScalarCommonTypeEvaluatorDelegate(
    string calledName, IReadOnlyList<ColumnValue> arguments, ExpressionType? declaredType);

internal sealed class ScalarFunctionDescriptor
{
    public required string Name { get; init; }

    public IReadOnlyList<string> Aliases { get; init; } = [];

    public int MinArity { get; init; }

    /// <summary>
    /// Maximum accepted arity. Use <see cref="int.MaxValue"/> for variadic functions.
    /// </summary>
    public int MaxArity { get; init; }

    public required ScalarFunctionEvaluatorDelegate Evaluator { get; init; }

    /// <summary>
    /// Set instead of using <see cref="Evaluator"/> alone when the result is decided by the session
    /// (<c>current_user()</c> and friends). When present the evaluator dispatches here and hands over
    /// the statement's parameters; <see cref="Evaluator"/> is then only reached from paths that carry
    /// no session and exists to raise a clear error there.
    /// </summary>
    public ScalarSessionEvaluatorDelegate? SessionEvaluator { get; init; }

    /// <summary>
    /// Set instead of using <see cref="Evaluator"/> alone when the result comes from per-statement
    /// state the parameters carry — the sequence functions and their reserved runs, and the clock
    /// functions and the transaction and statement times (<see cref="ClockScalarFunctions"/>). When
    /// present the evaluator dispatches here; <see cref="Evaluator"/> is then only reached from
    /// paths that carry no statement and exists to raise a clear error there.
    /// </summary>
    public ScalarStatementEvaluatorDelegate? StatementEvaluator { get; init; }

    /// <summary>
    /// Set instead of using <see cref="Evaluator"/> alone when the function decides which arguments run
    /// (<c>COALESCE</c>, <c>IFNULL</c>). When present the evaluator dispatches here before it evaluates
    /// any argument. A static check that must see every argument, such as the result type of
    /// <see cref="Queries.ConditionalResultTypes"/>, still reads the statement and not this path.
    /// </summary>
    public ScalarLazyEvaluatorDelegate? LazyEvaluator { get; init; }

    /// <summary>
    /// Set instead of using <see cref="Evaluator"/> alone when the function compares its arguments by
    /// their common type (<c>GREATEST</c>, <c>LEAST</c>). When present the evaluator dispatches here with
    /// the type the statement check recorded for the call. <see cref="Evaluator"/> is then only reached
    /// from paths that have no call node, and it knows only the types of the values.
    /// </summary>
    public ScalarCommonTypeEvaluatorDelegate? CommonTypeEvaluator { get; init; }

    /// <summary>
    /// The type of the result for the given argument types. A CTAS or a derived table declares a
    /// column with it, and COALESCE, IFNULL, NVL, CASE and IF read it to type a call before any row is
    /// read (<see cref="Queries.ConditionalResultTypes"/>). It must be the type of every value the
    /// function returns for those argument types; a type that is only true for some values makes one
    /// column hold two types, or refuses a correct statement. A function whose result type depends on
    /// its value sets <see cref="ResultTypeFromValue"/> instead.
    /// </summary>
    public required ScalarReturnTypeInferenceDelegate InferReturnType { get; init; }

    /// <summary>
    /// True for a function whose result type comes from the value it reads, and not from its argument
    /// types: <c>json_value</c> returns an INT64, a FLOAT64, a BOOL or a STRING, as the JSON document
    /// holds it. A static check then reads such a call as a type it does not know, as it reads a
    /// parameter, and the value is checked when it is returned. <see cref="InferReturnType"/> still
    /// gives the column type that a CTAS declares for it.
    /// </summary>
    public bool ResultTypeFromValue { get; init; }

    /// <summary>
    /// The element type of the result when <see cref="InferReturnType"/> reports
    /// <see cref="ColumnType.Array"/> and the element type is fixed by the declaration (an extension
    /// function that returns <c>IReadOnlyList&lt;long&gt;</c>). Null for a scalar result, and for an
    /// array whose element type only its value knows. A CTAS or a derived table reads it to declare
    /// the column's element type; without it a CTAS refuses the array column.
    /// </summary>
    public ColumnType? ArrayElementType { get; init; }

    public bool IsVolatile { get; init; }

    /// <summary>
    /// True for a function that reports the start of the transaction or of the statement
    /// (<c>now()</c>, <c>current_date()</c>, <c>statement_timestamp()</c>, a no-argument
    /// <c>unix_timestamp()</c>). A statement that calls one gets those times attached to its
    /// parameters (<see cref="ClockScalarFunctions.AttachStatementClock(Models.Tickets.ExecuteSQLTicket, SQLParser.NodeAst)"/>),
    /// and a column default that names one is evaluated with them. Such a function is also
    /// <see cref="IsVolatile"/>, so a query that calls it bypasses the shared result cache.
    /// </summary>
    public bool ReadsStatementClock { get; init; }

    /// <summary>
    /// True for a function whose value is fixed within a session but varies between sessions. Such a
    /// function is also <see cref="IsVolatile"/> so that a query naming it bypasses the shared result
    /// cache, but unlike a per-row generator it must not be accepted as a column <c>DEFAULT</c>: the
    /// default is replayed by the insert path, which has no session to report.
    /// </summary>
    public bool IsSessionScoped { get; init; }

    /// <summary>
    /// The position of the function's optional time zone argument, or null when it takes none. A call
    /// that passes it depends on the zone rules of the build that evaluates it, so a query fragment that
    /// ships such a call carries the coordinator's zone data version
    /// (<see cref="ScalarFunctionEvaluator.ContainsTimeZoneDependentCall"/>, <see cref="TimeZoneRules"/>).
    /// </summary>
    public int? TimeZoneArgumentIndex { get; init; }

    public IEnumerable<string> AllNames
    {
        get
        {
            yield return Name;

            foreach (string alias in Aliases)
                yield return alias;
        }
    }
}
