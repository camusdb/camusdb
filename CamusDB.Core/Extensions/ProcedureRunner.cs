/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Extensions.Inline;
using CamusDB.Core.SQLParser;
using CamusDB.Extensions;

namespace CamusDB.Core.Extensions;

/// <summary>
/// Runs <c>CALL name(args)</c>: resolves the procedure, checks that the caller may run it, evaluates the
/// arguments, and runs the procedure inside the statement's transaction. The name is an inline procedure of
/// the database (<c>CREATE PROCEDURE</c>) or a procedure of an extension that is installed in it. The two
/// share one name space, so the order of the lookups does not matter.
///
/// <para><b>Privileges.</b> This is the only place that runs a procedure, and the privilege check is here,
/// after the name is resolved and before an argument is evaluated. The statement gate runs before the
/// database is open and cannot tell the two kinds apart. The caller needs the <c>EXECUTE</c> privilege: on
/// the procedure for an inline one, and on the extension for a procedure of an extension. A user has it from a
/// grant, as the owner of an inline procedure, or as a superuser. See
/// <see cref="RoutineAuthorization"/>.</para>
///
/// <para><b>Arguments</b> are evaluated like the arguments of a function call in a FROM-less SELECT:
/// against no row, with the statement's parameters, so <c>CALL p(@x, 1 + 2, now())</c> works. The count is
/// checked before the first argument is evaluated. An extension's procedure gets the plain CLR values of the extension
/// value mapping. An inline procedure gets each value in the type of its parameter, with the conversions of
/// an inline function call.</para>
///
/// <para><b>Transaction.</b> The procedure's SQL runs through an <see cref="ExtensionSqlSession"/> over
/// the caller's transaction, so everything the <c>CALL</c> wrote commits or rolls back as one
/// statement. An exception from the procedure ends the statement as
/// <see cref="CamusDBErrorCodes.ProcedureFailed"/>; the transport then rolls the transaction back. A
/// <see cref="CamusDBException"/> raised by the procedure's own SQL keeps its code. A refusal for the rights of
/// an inline procedure's owner names the procedure and the owner.</para>
///
/// <para><b>Whose rights.</b> The SQL of an extension's procedure runs with the rights of the caller, so a
/// grant of <c>EXECUTE</c> on the extension gives the caller no right on a table. The SQL of an inline procedure runs with the rights of its owner, for every caller: the body is
/// text that a user wrote, and a superuser who calls it must not lend it superuser rights. An owner that no
/// longer exists fails the <c>CALL</c> with <see cref="CamusDBErrorCodes.ProcedureOwnerMissing"/>, and the
/// rights never fall back to the caller's. The owner also needs <c>EXECUTE</c> on the inline functions that
/// the body calls as methods, at each call, as the owner of a view does. A procedure with no owner, created while authentication was off,
/// gets a session that refuses each statement; the body itself still runs. Without an auth service or a
/// principal there are no rights to switch between, and the statement's own session is used.</para>
///
/// <para><b>One schema version.</b> The record of an inline procedure and the inline functions its body calls
/// are read together, once, when the <c>CALL</c> starts (<see cref="InlineProcedureCatalog.TryCapture"/>). A
/// schema change that applies while the call evaluates its arguments or compiles the body does not change
/// what it runs. The SQL of the body binds as any statement does, when it runs.</para>
///
/// <para>The <c>CALL</c> reports, as its affected-row count, the total number of rows its SQL changed.
/// It returns no result set in this version.</para>
/// </summary>
internal static class ProcedureRunner
{
    public static async Task<int> CallAsync(
        CommandExecutor executor,
        DatabaseDescriptor database,
        ExecuteSQLTicket ticket,
        NodeAst ast)
    {
        string name = ast.leftAst?.yytext ?? "";
        NodeAst[] arguments = NodeShapes.BuildArguments(ast.rightAst);

        if (database.Schema.ProcedureCatalog is { } procedures &&
            procedures.TryCapture(name, executor.ExtensionScopes.InlineFunctions, database.Name, out InlineProcedureCapture? inline))
        {
            RoutineAuthorization.RequireProcedure(database, inline.Record, ticket.Principal);
            return await CallInlineAsync(executor, database, ticket, procedures, inline, arguments).ConfigureAwait(false);
        }

        // Resolved against the extensions installed in this database, as this node loads them; a
        // procedure of an extension that is only available here, not installed, is not found.
        if (!executor.ExtensionScopes.Resolve(database).TryGetProcedure(name, out ExtensionProcedure procedure))
            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureNotFound,
                $"Database '{database.Name}' has no procedure '{name}': no CREATE PROCEDURE defined it, and no installed extension does");

        RequireExtensionProcedure(database, procedure, ticket.Principal);

        if (arguments.Length < procedure.MinArguments || arguments.Length > procedure.MaxArguments)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Procedure '{name}' expects {DescribeArity(procedure)} argument(s) but received {arguments.Length}");

        IReadOnlyList<ColumnValue> evaluated = Evaluate(arguments, ticket);

        object?[] values = new object?[evaluated.Count];
        for (int i = 0; i < values.Length; i++)
            values[i] = ExtensionValueMapping.ToObject(evaluated[i]);

        ExtensionSqlSession session = new(executor, database.Name, ticket.TxnState, ticket.Principal);

        ProcedureContext context = new(name, values, session);
        await RunAsync(procedure.Name, () => procedure.Instance.ExecuteAsync(context), session).ConfigureAwait(false);

        return AffectedRows(session);
    }

    /// <summary>
    /// Requires <c>EXECUTE</c> on the extension that defines <paramref name="procedure"/>. The record of the
    /// extension is read again after the name resolved, so a <c>DROP EXTENSION</c> can apply in between. The
    /// call is then refused as a call of a procedure that does not exist.
    /// </summary>
    private static void RequireExtensionProcedure(DatabaseDescriptor database, ExtensionProcedure procedure, Principal? caller)
    {
        if (!database.Schema.Extensions.TryGetValue(procedure.Source.Name, out ExtensionDefinition? extension))
            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureNotFound,
                $"Database '{database.Name}' has no procedure '{procedure.Name}': its extension '{procedure.Source.Name}' was dropped");

        RoutineAuthorization.RequireExtensionMember(database, extension, ExtensionMemberKind.Procedure, procedure.Name, caller);
    }

    private static async Task<int> CallInlineAsync(
        CommandExecutor executor, DatabaseDescriptor database, ExecuteSQLTicket ticket,
        InlineProcedureCatalog procedures, InlineProcedureCapture call, NodeAst[] arguments)
    {
        InlineProcedureDefinition procedure = call.Record;

        if (arguments.Length != procedure.Parameters.Count)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Procedure '{procedure.Name}' expects {procedure.Parameters.Count} argument(s) but received {arguments.Length}");

        IReadOnlyList<ColumnValue> evaluated = Evaluate(arguments, ticket);

#if CAMUSDB_BROWSER
        // This build has no compiler, so the binding fails before a body could read an argument.
        object?[] values = [];
#else
        object?[] values = InlineFunctionRuntime.ProcedureArguments(procedure, evaluated);
#endif

        InlineFunctionRuntime runtime = executor.ExtensionScopes.InlineFunctions
            ?? throw new CamusDBException(
                CamusDBErrorCodes.InlineFunctionUnavailableOnNode,
                $"Procedure '{procedure.Name}' cannot run on this node: this engine has no runtime for inline C# code");

        ExtensionSqlSession session = await OwnerSessionAsync(executor, database, ticket, procedure).ConfigureAwait(false);

        InlineProcedureBinding binding = procedures.Bind(call, runtime, database.Name);

        await RunAsync(procedure.Name, () => binding.RunAsync(call.Functions, values, session), session).ConfigureAwait(false);

        return AffectedRows(session);
    }

    /// <summary>The session an inline procedure's SQL runs in; see the class summary for the rules.</summary>
    private static async ValueTask<ExtensionSqlSession> OwnerSessionAsync(
        CommandExecutor executor, DatabaseDescriptor database, ExecuteSQLTicket ticket, InlineProcedureDefinition procedure)
    {
        if (ticket.Principal is null || executor.OwnerPrincipalResolver is not { } resolve)
            return new ExtensionSqlSession(executor, database.Name, ticket.TxnState, ticket.Principal);

        if (procedure.OwnerId is not { Length: > 0 } ownerId)
        {
            // Before the body runs: its direct calls of functions need no session.
            RoutineAuthorization.RequirePublicCalls(database, procedure);

            return ExtensionSqlSession.Refusing(
                executor, database.Name, ticket.TxnState, CamusDBErrorCodes.ProcedureOwnerMissing,
                $"Procedure '{procedure.Name}' has no owner, because it was created while authentication was off, so its SQL has no rights " +
                $"to run with; a superuser gives it an owner with ALTER PROCEDURE {procedure.Name} OWNER TO a user who may run its SQL");
        }

        Principal owner = await resolve(procedure.Owner ?? "", ownerId).ConfigureAwait(false)
            ?? throw new CamusDBException(
                CamusDBErrorCodes.ProcedureOwnerMissing,
                $"Procedure '{procedure.Name}' runs its SQL as its owner '{procedure.Owner}', who no longer exists; " +
                $"a superuser gives it a new owner with ALTER PROCEDURE {procedure.Name} OWNER TO a user who may run its SQL");

        RoutineAuthorization.RequireFunctions(database, procedure.CalledFunctions, owner);

        return ExtensionSqlSession.ForOwner(
            executor, database, ticket.TxnState, owner,
            $"Procedure '{procedure.Name}'",
            $"a superuser gives the procedure an owner who has it, with ALTER PROCEDURE {procedure.Name} OWNER TO");
    }

    private static readonly IReadOnlyDictionary<string, ColumnValue> EmptyRow = new Dictionary<string, ColumnValue>();

    private static IReadOnlyList<ColumnValue> Evaluate(NodeAst[] arguments, ExecuteSQLTicket ticket) =>
        ScalarFunctionArguments.EvaluateArguments(
            arguments,
            EmptyRow,
            ticket.Parameters,
            rowNameResolver: null,
            static (expression, row, parameters, resolver) => SQLExecutorBaseCreator.EvalExpr(expression, row, parameters, resolver));

    private static int AffectedRows(ExtensionSqlSession session) => (int)Math.Min(session.AffectedRows, int.MaxValue);

    /// <summary>
    /// Runs the code of either kind of procedure one nesting level deeper, and turns what it throws into the
    /// error of the <c>CALL</c>.
    /// </summary>
    private static async Task RunAsync(string name, Func<Task> body, ExtensionSqlSession session)
    {
        ExtensionNesting.Enter("Procedure '" + name + "'");

        try
        {
            try
            {
                await body().ConfigureAwait(false);
            }
            finally
            {
                // A procedure of an extension can start a statement and return without awaiting it. The CALL
                // ends with that statement; see ExtensionSqlSession.
                await session.WaitForStatementsAsync().ConfigureAwait(false);
            }

            // The procedure caught an error from its own SQL and returned, or returned before a statement it
            // started failed; see ExtensionSqlSession.
            if (session.Failure is { } failure)
                throw new CamusDBException(
                    CamusDBErrorCodes.ExtensionCaughtSqlError,
                    $"Procedure '{name}' returned after {failure}; without savepoints the CALL cannot continue");
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (CamusDBException ex) when (ex.Code != CamusDBErrorCodes.SchemaCatchingUp)
        {
            throw;
        }
        catch (Exception ex)
        {
            throw new CamusDBException(
                CamusDBErrorCodes.ProcedureFailed,
                $"Procedure '{name}' failed: {ex.Message}",
                ex);
        }
    }

    private static string DescribeArity(ExtensionProcedure procedure) =>
        procedure.MinArguments == procedure.MaxArguments ? procedure.MinArguments.ToString()
        : procedure.MaxArguments == int.MaxValue ? "at least " + procedure.MinArguments
        : procedure.MinArguments + " to " + procedure.MaxArguments;

    private sealed class ProcedureContext : IProcedureContext
    {
        public ProcedureContext(string procedureName, IReadOnlyList<object?> arguments, ISqlSession sql)
        {
            ProcedureName = procedureName;
            Arguments = arguments;
            Sql = sql;
        }

        public string ProcedureName { get; }

        public IReadOnlyList<object?> Arguments { get; }

        public ISqlSession Sql { get; }

        // A statement that writes is not cancellable once it has started writing; see the contract.
        public CancellationToken CancellationToken => CancellationToken.None;
    }
}
