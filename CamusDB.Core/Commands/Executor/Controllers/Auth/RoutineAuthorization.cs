/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Runtime.CompilerServices;
using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Auth;

/// <summary>
/// The <see cref="Privilege.Execute"/> check: who may call an inline function, an inline procedure, or a member
/// of an installed extension.
///
/// <para><b>Who may call.</b> A superuser; the owner of an inline function or procedure; a user with a grant on
/// the routine; and every user, when <c>PUBLIC</c> has the privilege. <c>PUBLIC</c> has it on every function
/// until a <c>REVOKE</c> takes it away, and on no procedure until a <c>GRANT</c> gives it. A function computes a
/// value from its arguments. A procedure runs SQL, for an inline one with its owner's rights.</para>
///
/// <para><b>The calls that a statement writes are checked on the parsed statement, at each execution.</b> The
/// check runs before the statement is bound, so a result cache and a bound-query cache cannot answer a user who
/// lost the privilege: both are read after it. It runs for <c>SELECT</c>, for every write, and for DDL. DDL
/// matters because it stores calls: with no check there, a user without the privilege could put the call in a
/// default of a table of their own and read the result.</para>
///
/// <para><b>A stored call needs no further check when it runs.</b> A column default, a CHECK constraint and a
/// trigger run for every writer of the table, and the parsed statement of that writer does not hold them. The
/// user who created the object had the privilege and accepted the dependency for the table.</para>
///
/// <para><b>A view is different, as it is for tables.</b> The calls in a view body are checked at each read
/// against the owner of the view, because the body runs with the owner's rights. The binder makes that check
/// where it enters those rights. A caller of the view needs no privilege on the functions behind it.</para>
///
/// <para><b>The routines that run.</b> The check records the version of the routines that it read in the
/// function scope of the statement (<see cref="Extensions.ExtensionScopeFrame.NoteChecked"/>). A function that a
/// commit replaces while the statement runs is then not called under the decision for the old one: the next
/// lookup stops the statement, and the server runs an autocommit statement again.</para>
///
/// <para><b>Resolved from the replicated records.</b> A name is looked up as the evaluator looks it up:
/// built-in functions first, then the members of the installed extensions (plain or
/// <c>extension.member</c>), then the inline functions. The lookup reads the schema and not the code this node
/// loads, so every node gives the same answer. A name that is none of these is not refused here; the binder
/// reports it as an unknown function.</para>
/// </summary>
internal static class RoutineAuthorization
{
    /// <summary>
    /// The function names that a tree calls, without the built-in ones. The parser cache gives the same tree for
    /// the same text, so a repeated statement is walked once.
    /// </summary>
    private static readonly ConditionalWeakTable<NodeAst, string[]> callsByTree = new();

    /// <summary>
    /// Makes sure that this node holds its schema lease before a statement checks <c>EXECUTE</c> against the
    /// records of the routines (<see cref="Storage.Kv.NodeSchemaLease"/>). A node whose lease ran out takes it again
    /// and reloads the schema first, as <c>TableOpener</c> does before it binds a table. Call it at the start of a
    /// statement, before the first check and before a view body is checked.
    ///
    /// <para><b>Why.</b> A <c>REVOKE … FROM PUBLIC</c> returns when every live node applied it. The schema leader goes
    /// on without a node it cannot reach only once that node's lease ran out, and the node stops running statements
    /// before that. A call that reads no table, such as <c>SELECT f(1)</c> or <c>CALL p()</c>, never binds a table, so
    /// without this a node that was cut off kept answering it from the record before the <c>REVOKE</c> for as long as
    /// it stayed cut off.</para>
    ///
    /// <para>Free when the lease is valid, and when there is none: standalone, the strict lease setting, a database
    /// without routines, and authentication off, where nothing is checked.</para>
    /// </summary>
    internal static ValueTask RequireSchemaLeaseAsync(DatabaseDescriptor database, CatalogsManager catalogs)
    {
        if (!database.Options.AuthenticationEnabled)
            return ValueTask.CompletedTask;

        Schema schema = database.Schema;

        // A node whose schema has no routine refuses each call as unknown, which needs no current record.
        if (schema.Extensions.Count == 0 && schema.Functions.Count == 0 && schema.Procedures.Count == 0)
            return ValueTask.CompletedTask;

        if (database.SchemaLease.TryUse())
            return ValueTask.CompletedTask;

        return new ValueTask(database.SchemaLease.AcquireAsync(
            ct => catalogs.ReconcileSchemaAfterLeaseLapseAsync(database, ct), CancellationToken.None));
    }

    /// <summary>
    /// Throws unless the principal in scope may call each function that <paramref name="ast"/> calls. Does
    /// nothing with authentication off, and for work of the engine itself, which has no principal.
    /// </summary>
    internal static void RequireCalls(DatabaseDescriptor database, NodeAst? ast) =>
        RequireCalls(database, ast, AuthorizationContext.Current.Principal);

    internal static void RequireCalls(DatabaseDescriptor database, NodeAst? ast, Principal? principal)
    {
        if (ast is null || !database.Options.AuthenticationEnabled || principal is null || principal.IsSuperuser)
            return;

        Schema schema = database.Schema;

        // Read before the records, so a change during the check moves the value away from the one recorded.
        long stamp = schema.CallableStamp;

        // The common case: the database has no function that a grant applies to, and the tree is not walked.
        if (schema.Extensions.Count == 0 && schema.Functions.Count == 0)
            return;

        string[] calls = callsByTree.GetValue(ast, static tree => CollectCalls(tree));

        if (calls.Length == 0)
            return;

        foreach (string name in calls)
            RequireFunction(database, schema, name, principal);

        Extensions.ExtensionFunctionScope.Current?.NoteChecked(database, stamp);
    }

    /// <summary>
    /// Throws unless <paramref name="principal"/> may call each inline function in <paramref name="names"/>: the
    /// functions that the C# body of a trigger or a procedure calls as methods, which no SQL statement names.
    /// </summary>
    internal static void RequireFunctions(DatabaseDescriptor database, IEnumerable<string> names, Principal? principal)
    {
        if (!database.Options.AuthenticationEnabled || principal is null || principal.IsSuperuser)
            return;

        foreach (string name in names)
            RequireFunction(database, database.Schema, name, principal);
    }

    /// <summary>
    /// Throws unless every function that the body of <paramref name="procedure"/>, which has no owner, calls
    /// directly is open to <c>PUBLIC</c>. With an owner, the owner's <c>EXECUTE</c> stands behind these calls. With
    /// no owner, nobody's does, and the compiled body calls them with no other check. A body that calls only
    /// functions of <c>PUBLIC</c>, or none, runs as before.
    /// </summary>
    internal static void RequirePublicCalls(DatabaseDescriptor database, InlineProcedureDefinition procedure)
    {
        if (!database.Options.AuthenticationEnabled)
            return;

        Schema schema = database.Schema;

        foreach (string name in procedure.CalledFunctions)
        {
            bool isPublic = FindExtension(schema, name) is ({ } extension, { } member)
                ? extension.IsPublicFor(member.Kind)
                : !schema.Functions.TryGetValue(name, out InlineFunctionDefinition? function) || function.IsPublic;

            if (!isPublic)
                throw new CamusDBException(
                    CamusDBErrorCodes.ProcedureOwnerMissing,
                    $"Procedure '{procedure.Name}' has no owner, because it was created while authentication was off, and it calls " +
                    $"function '{name}', which PUBLIC may not execute; a superuser gives it an owner with ALTER PROCEDURE " +
                    $"{procedure.Name} OWNER TO a user who may call '{name}'");
        }
    }

    /// <summary>Throws unless the caller of <c>CALL</c> may run the inline procedure <paramref name="procedure"/>.</summary>
    internal static void RequireProcedure(DatabaseDescriptor database, InlineProcedureDefinition procedure, Principal? caller)
    {
        if (!database.Options.AuthenticationEnabled)
            return;

        if (!MayExecute(database, ExecutableRoutine.Of(procedure), procedure.IsPublic, RequirePrincipal(caller)))
            throw new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege,
                $"Missing EXECUTE privilege on procedure '{database.Name}.{procedure.Name}' for user '{caller!.UserName}'");
    }

    /// <summary>
    /// Throws unless <paramref name="caller"/> may use the member <paramref name="memberName"/> of
    /// <paramref name="extension"/>: a procedure that <c>CALL</c> runs, or a trigger type that
    /// <c>CREATE TRIGGER</c> names.
    /// </summary>
    internal static void RequireExtensionMember(
        DatabaseDescriptor database, ExtensionDefinition extension, ExtensionMemberKind kind, string memberName, Principal? caller)
    {
        if (!database.Options.AuthenticationEnabled)
            return;

        if (!MayExecute(database, ExecutableRoutine.Of(extension), extension.IsPublicFor(kind), RequirePrincipal(caller)))
            throw MissingOnExtension(database, extension, ExtensionMemberKinds.Describe(kind), memberName, caller!);
    }

    private static void RequireFunction(DatabaseDescriptor database, Schema schema, string name, Principal principal)
    {
        if (FindExtension(schema, name) is ({ } extension, { } member))
        {
            if (!MayExecute(database, ExecutableRoutine.Of(extension), extension.IsPublicFor(member.Kind), principal))
                throw MissingOnExtension(database, extension, ExtensionMemberKinds.Describe(member.Kind), member.Name, principal);

            return;
        }

        if (schema.Functions.TryGetValue(name, out InlineFunctionDefinition? function)
            && !MayExecute(database, ExecutableRoutine.Of(function), function.IsPublic, principal))
            throw MissingOnFunction(database, function, principal);
    }

    /// <param name="isPublic">Whether <c>PUBLIC</c> has the privilege on what is called. For an extension it depends on the kind of the member.</param>
    private static bool MayExecute(DatabaseDescriptor database, ExecutableRoutine routine, bool isPublic, Principal principal) =>
        principal.IsSuperuser
        || isPublic
        || IsOwner(routine, principal)
        || principal.HasExecuteGrant(database.Id, routine.Kind, routine.Id);

    /// <summary>
    /// True when <paramref name="principal"/> owns the routine. The owner is matched by its immutable id, so a
    /// later account with the name of a dropped owner gets nothing. A routine created while authentication was
    /// off has no owner.
    /// </summary>
    internal static bool IsOwner(ExecutableRoutine routine, Principal principal) =>
        routine.OwnerId is { Length: > 0 } ownerId && string.Equals(principal.UserId, ownerId, StringComparison.Ordinal);

    /// <summary>The installed extension and its member that the call <paramref name="name"/> names, plain or as <c>extension.member</c>.</summary>
    private static (ExtensionDefinition Extension, ExtensionMemberDefinition Member)? FindExtension(Schema schema, string name)
    {
        int dot = name.IndexOf('.');

        if (dot < 0)
            return CallablesOf(schema.Extensions).TryGetValue(name, out (ExtensionDefinition, ExtensionMemberDefinition) found) ? found : null;

        return schema.Extensions.TryGetValue(name[..dot], out ExtensionDefinition? named) && FindCallable(named, name[(dot + 1)..]) is { } qualified
            ? (named, qualified)
            : null;
    }

    /// <summary>
    /// The callable members of the installed extensions by name, for each published snapshot of them. The check
    /// runs at each execution, also of a cached plan, and a search of every member for each name would cost the
    /// number of names times the number of members. A snapshot does not change, so its index does not either.
    /// </summary>
    private static readonly ConditionalWeakTable<IReadOnlyDictionary<string, ExtensionDefinition>, Dictionary<string, (ExtensionDefinition, ExtensionMemberDefinition)>>
        callablesByInstalled = new();

    /// <summary>The index of <paramref name="installed"/>. For two members of one name, the first extension in its order wins, as in a search.</summary>
    private static Dictionary<string, (ExtensionDefinition, ExtensionMemberDefinition)> CallablesOf(IReadOnlyDictionary<string, ExtensionDefinition> installed) =>
        callablesByInstalled.GetValue(installed, static snapshot =>
        {
            Dictionary<string, (ExtensionDefinition, ExtensionMemberDefinition)> byName = new(StringComparer.OrdinalIgnoreCase);

            foreach (ExtensionDefinition extension in snapshot.Values)
            {
                foreach (ExtensionMemberDefinition member in extension.Members)
                {
                    if (ExtensionMemberKinds.IsCallable(member.Kind))
                        byName.TryAdd(member.Name, (extension, member));
                }
            }

            return byName;
        });

    private static ExtensionMemberDefinition? FindCallable(ExtensionDefinition extension, string name)
    {
        foreach (ExtensionMemberDefinition member in extension.Members)
        {
            if (ExtensionMemberKinds.IsCallable(member.Kind) && string.Equals(member.Name, name, StringComparison.OrdinalIgnoreCase))
                return member;
        }

        return null;
    }

    private static CamusDBException MissingOnFunction(DatabaseDescriptor database, InlineFunctionDefinition function, Principal principal) =>
        new(
            CamusDBErrorCodes.InsufficientPrivilege,
            $"Missing EXECUTE privilege on function '{database.Name}.{function.Name}' for user '{principal.UserName}'");

    private static CamusDBException MissingOnExtension(
        DatabaseDescriptor database, ExtensionDefinition extension, string memberKind, string memberName, Principal principal) =>
        new(
            CamusDBErrorCodes.InsufficientPrivilege,
            $"Missing EXECUTE privilege on extension '{database.Name}.{extension.Name}' for user '{principal.UserName}': it defines {memberKind} '{memberName}'");

    private static Principal RequirePrincipal(Principal? caller) =>
        caller ?? throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Authentication is required");

    /// <summary>
    /// The names that the tree calls, each once, in lower case. The walk does not go into an expanded view: its
    /// body runs with the rights of its own owner, and the binder checks it there.
    /// </summary>
    private static string[] CollectCalls(NodeAst tree)
    {
        HashSet<string>? names = null;
        Stack<NodeAst> pending = new();
        pending.Push(tree);

        while (pending.TryPop(out NodeAst? node))
        {
            if (node.nodeType is NodeType.ExprFuncCall or NodeType.TableFunctionReference
                && node.leftAst?.yytext is { Length: > 0 } name)
            {
                string lowered = name.ToLowerInvariant();

                // No inline function and no member of an extension has the name of a built-in (see
                // InlineDefinitionDdl.FindBuiltInMeaning and the extension loader), so these call nothing to check.
                if (!ScalarFunctionEvaluator.IsBuiltInScalarFunction(lowered)
                    && !Queries.AggregateFunctionCatalog.IsReservedName(lowered)
                    && !TableFunctionRegistry.IsBuiltInTableFunction(lowered))
                    (names ??= new HashSet<string>(StringComparer.Ordinal)).Add(lowered);
            }

            if (node.nodeType == NodeType.DerivedTableReference && node.extendedTwo?.rightAst is not null && !ReferenceEquals(node, tree))
                continue;

            Push(pending, node.leftAst);
            Push(pending, node.rightAst);
            Push(pending, node.extendedOne);
            Push(pending, node.extendedTwo);
            Push(pending, node.extendedThree);
            Push(pending, node.extendedFour);
            Push(pending, node.extendedFive);
            Push(pending, node.extendedSix);
            Push(pending, node.extendedSeven);
        }

        return names is null ? [] : [.. names];
    }

    private static void Push(Stack<NodeAst> pending, NodeAst? child)
    {
        if (child is not null)
            pending.Push(child);
    }
}
