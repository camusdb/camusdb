/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs;
using CamusDB.Core.Catalogs.Apply;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Catalogs.Replication;
using CamusDB.Core.Catalogs.Transactional;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Extensions;
using CamusDB.Core.SQLParser;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.Auth;

/// <summary>
/// Runs <c>GRANT</c> and <c>REVOKE EXECUTE ON EXTENSION | FUNCTION | PROCEDURE</c>, and lists what
/// <c>PUBLIC</c> may execute.
///
/// <para><b>Two places hold the state.</b> The grant of a user is a record of the authentication catalog, as
/// for a table. What <c>PUBLIC</c> may do is a field of the schema record of the routine, for the reason in
/// <see cref="ExtensionDefinition.PublicExecute"/>.</para>
///
/// <para><b>Who may grant.</b> A superuser, for every routine. The owner, for an inline function or an inline
/// procedure: the SQL of a procedure runs with the owner's rights, so the owner decides who may use them. An
/// extension has no owner.</para>
///
/// <para><b>Warnings.</b> A statement that leaves a way to the code open says so in its result. A
/// <c>REVOKE</c> names what still lets the user call the routine (<c>PUBLIC</c>, ownership), and the schema
/// objects that call it and keep running it after the <c>REVOKE</c> (<see cref="StoredCallersWarning"/>). A
/// <c>GRANT ... TO PUBLIC</c> on a procedure that a superuser owns says that every user now runs SQL with
/// superuser rights.</para>
///
/// <para><b>Any node.</b> A change for <c>PUBLIC</c> is one schema delta, and the publisher sends it to the
/// schema leader, as for a view. Inside an explicit transaction it is a part of the transaction, as every
/// schema statement is with transactional DDL on: <c>CREATE FUNCTION</c> and <c>REVOKE ... FROM PUBLIC</c> in
/// one transaction leave no time in which every user can call the function. A grant to a user commits at once,
/// as every change of the authentication catalog does.</para>
/// </summary>
internal sealed class RoutineGrantService
{
    private readonly ExecutorContext context;

    private readonly CatalogsManager catalogs;

    /// <summary>Commits the changes of a DDL transaction that this service opened the private schema of.</summary>
    private readonly ChangeSetCommitter changeSetCommitter;

    internal RoutineGrantService(ExecutorContext context, CatalogsManager catalogs)
    {
        this.context = context;
        this.catalogs = catalogs;
        changeSetCommitter = new ChangeSetCommitter(catalogs, context.Logger);
    }

    /// <summary>Applies the statement, and returns the warning for its result, or null.</summary>
    /// <param name="ticket">A validated ticket with a routine scope.</param>
    /// <param name="authCatalog">Opens the authentication catalog. Not called for <c>PUBLIC</c>.</param>
    internal async Task<string?> GrantAsync(GrantTicket ticket, Func<Task<AuthCatalog>> authCatalog)
    {
        DatabaseDescriptor database = await context.DatabaseOpener.Open(ticket.DatabaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        return ticket.ToPublic
            ? await SetPublicAsync(database, ticket, authCatalog).ConfigureAwait(false)
            : await GrantToUserAsync(database, ticket, authCatalog).ConfigureAwait(false);
    }

    /// <summary>The most stored callers one warning names; the rest are counted.</summary>
    private const int MaxNamedCallers = 20;

    /// <summary>The routines of <paramref name="databaseName"/> that every user may execute, by kind and then by name.</summary>
    internal async Task<IReadOnlyList<PublicExecuteGrant>> ListPublicAsync(string databaseName)
    {
        if (string.IsNullOrEmpty(databaseName))
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                "SHOW GRANTS FOR PUBLIC lists the extensions, the functions and the procedures of one database; run it in a database");

        DatabaseDescriptor database = await context.DatabaseOpener.Open(databaseName).ConfigureAwait(false);
        using DatabaseUseHandle _ = database.Use();

        Schema schema = database.Schema;

        IEnumerable<ExecutableRoutine> routines =
        [
            .. schema.Extensions.Values.Select(ExecutableRoutine.Of),
            .. schema.Functions.Values.Select(ExecutableRoutine.Of),
            .. schema.Procedures.Values.Select(ExecutableRoutine.Of),
        ];

        return
        [
            .. routines
                .Where(routine => routine.IsPublic)
                .OrderBy(routine => routine.Kind)
                .ThenBy(routine => routine.Name, StringComparer.OrdinalIgnoreCase)
                .Select(routine => new PublicExecuteGrant(routine.ToScope(database), routine.IsPublicForFunctionsOnly))
        ];
    }

    private async Task<string?> SetPublicAsync(DatabaseDescriptor database, GrantTicket ticket, Func<Task<AuthCatalog>> authCatalog)
    {
        ticket.Transaction?.RequireReadWriteMode(ticket.Revoke ? "REVOKE" : "GRANT");

        // Refused before it waits for a lock. The lock can take time, so the routine is read again with it.
        ExecutableRoutine named = await ResolveAsync(database, ticket).ConfigureAwait(false);

        // A node of an older build stops at this change and applies no later schema change of the database. Asked
        // here, before any lock; inside a transaction the commit asks again, as the change reaches the log there.
        string statement = PublicStatementText(database, ticket, named);
        await SchemaOpsPeerGate.RequirePeersKnowAsync(database.Kahuna, PublicExecuteProposals.OpFor(named.Kind), nodes =>
            $"{statement} cannot run while these nodes run an older build that cannot apply it: {nodes}. Upgrade them, " +
            "then run the statement again").ConfigureAwait(false);

        if (ticket.Transaction is { } tx && (tx.SchemaChanges is not null || database.Options.TransactionalDdlEnabled))
        {
            await DdlStatementDispatcher.JoinTransactionSchemaAsync(context, changeSetCommitter, database, tx).ConfigureAwait(false);
            TransactionSchemaScope.Enter(tx);
        }

        // Outside a DDL transaction, the change holds the lock of such a transaction for its length, as each
        // schema statement does, and takes it before the DDL gate.
        await using StatementDdlLock.Share? statementLock =
            database.Options.TransactionalDdlEnabled && TransactionSchemaScope.OverlayFor(database) is null
                ? await DdlStatementDispatcher.AcquireStatementDdlLockAsync(context, database).ConfigureAwait(false)
                : null;

        ExecutableRoutine routine = await ResolveAsync(database, ticket).ConfigureAwait(false);
        bool changed = false;

        try
        {
            await InlineDefinitionDdl.InDdlGateAsync(database, async () =>
                changed = await catalogs.SetPublicExecuteAsync(
                    database, routine, !ticket.Revoke, Now(),
                    current => RequireMayGrant(database, ticket, current)).ConfigureAwait(false)).ConfigureAwait(false);
        }
        finally
        {
            // A checkpoint that could not be written leaves a leader that refuses every later schema change.
            await catalogs.StepDownIfRequestedAsync(database).ConfigureAwait(false);
        }

        if (!ticket.Revoke)
            return changed ? await AfterApplyAsync(() => SuperuserProcedureWarningAsync(database, routine, authCatalog)).ConfigureAwait(false) : null;

        return Join(
            changed ? null : $"REVOKE removed nothing: PUBLIC has no EXECUTE on {routine.ToScope(database).DisplayObject()}.",
            await AfterApplyAsync(() => Task.FromResult(StoredCallersWarning(database, routine))).ConfigureAwait(false));
    }

    /// <summary>The statement as a refusal names it, such as <c>REVOKE EXECUTE ON FUNCTION db.f FROM PUBLIC</c>.</summary>
    private static string PublicStatementText(DatabaseDescriptor database, GrantTicket ticket, ExecutableRoutine routine) =>
        ticket.Revoke
            ? $"REVOKE EXECUTE ON {routine.ToScope(database).DisplayObject()} FROM PUBLIC"
            : $"GRANT EXECUTE ON {routine.ToScope(database).DisplayObject()} TO PUBLIC";

    /// <summary>
    /// Computes a warning of a statement whose change already applied. A failure to compute it is logged and
    /// gives no warning, so that the client is not told that a statement failed after its change committed.
    /// </summary>
    private async Task<string?> AfterApplyAsync(Func<Task<string?>> warning)
    {
        try
        {
            return await warning().ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            context.Logger.LogWarning(ex, "A GRANT or REVOKE of EXECUTE applied, and its warning could not be computed");
            return null;
        }
    }

    /// <summary>
    /// The warning of a <c>GRANT EXECUTE ... TO PUBLIC</c> on an inline procedure whose owner is a superuser, or
    /// null. The body's SQL runs with the owner's rights, so every user can now do with superuser rights what the
    /// body lets a caller do.
    /// </summary>
    private static async Task<string?> SuperuserProcedureWarningAsync(
        DatabaseDescriptor database, ExecutableRoutine routine, Func<Task<AuthCatalog>> authCatalog)
    {
        if (routine.Kind != GrantScopeKind.Procedure || !database.Options.AuthenticationEnabled
            || !database.Schema.Procedures.TryGetValue(routine.Name, out InlineProcedureDefinition? procedure)
            || procedure.Owner is not { Length: > 0 } ownerName || procedure.OwnerId is not { Length: > 0 } ownerId)
            return null;

        AuthCatalog auth = await authCatalog().ConfigureAwait(false);
        UserRecord? owner = await auth.TryGetUserAsync(ownerName).ConfigureAwait(false);

        if (owner is not { IsSuperuser: true } || !string.Equals(owner.Id, ownerId, StringComparison.Ordinal))
            return null;

        return $"Procedure '{procedure.Name}' runs its SQL with the rights of its owner '{owner.Name}', a superuser, and every user can " +
               $"now call it. Give it an owner with only the privileges its body needs (ALTER PROCEDURE {procedure.Name} OWNER TO ...), " +
               "or grant it to named users.";
    }

    /// <summary>
    /// The warning of a <c>REVOKE</c> that names the schema objects that call <paramref name="routine"/>, or null
    /// when none does. A column default, a CHECK constraint and a trigger run the code for every writer of their
    /// table and check no privilege when they run, so the <c>REVOKE</c> does not stop them: only dropping them
    /// does. A view and the body of an inline procedure run it with the rights of their owner. A CHECK constraint
    /// also answers whether the function accepts a value that the writer chose. No object can call a procedure.
    /// </summary>
    private static string? StoredCallersWarning(DatabaseDescriptor database, ExecutableRoutine routine)
    {
        Schema schema = database.Schema;

        List<string> callers = routine.Kind switch
        {
            GrantScopeKind.Function => ExtensionDependencyFinder.FindCallers(schema, routine.Name, SQLParserProcessor.Parse),
            GrantScopeKind.Extension when schema.Extensions.TryGetValue(routine.Name, out ExtensionDefinition? extension) =>
                ExtensionDependencyFinder.Find(schema, extension, extension.Members, SQLParserProcessor.Parse),
            _ => [],
        };

        if (callers.Count == 0)
            return null;

        string named = callers.Count <= MaxNamedCallers
            ? string.Join(", ", callers)
            : string.Join(", ", callers.Take(MaxNamedCallers)) + $" and {callers.Count - MaxNamedCallers} more";

        return $"These objects call {routine.ToScope(database).DisplayObject()} and still run it for users without EXECUTE: {named}. " +
               "A default, a CHECK constraint and a trigger are not checked when they run; a view and a procedure are checked " +
               "against their owner. Drop or change an object to stop it.";
    }

    private static string? Join(params string?[] parts)
    {
        string text = string.Join(' ', parts.Where(part => part is not null));
        return text.Length == 0 ? null : text;
    }

    private async Task<string?> GrantToUserAsync(DatabaseDescriptor database, GrantTicket ticket, Func<Task<AuthCatalog>> authCatalog)
    {
        if (ticket.Revoke)
            return await RevokeFromUserAsync(database, ticket, authCatalog).ConfigureAwait(false);

        ExecutableRoutine routine = await ResolveAsync(database, ticket).ConfigureAwait(false);
        AuthCatalog auth = await authCatalog().ConfigureAwait(false);

        await auth.GrantAsync(ticket.UserName, routine.ToScope(database), Privilege.Execute, revoke: false, OwnerFence(database, ticket))
            .ConfigureAwait(false);

        return null;
    }

    /// <summary>
    /// Removes the grant of the user on the routine that the statement names. From a superuser, it also removes
    /// the grants of the user on dropped routines of that kind and name, which <c>SHOW GRANTS</c> shows as
    /// <c>EXECUTE (routine dropped)</c>. The statement can name no other identity of the routine. When no
    /// routine has the name now, such grants are the only thing that the statement can remove.
    /// </summary>
    private async Task<string?> RevokeFromUserAsync(DatabaseDescriptor database, GrantTicket ticket, Func<Task<AuthCatalog>> authCatalog)
    {
        ExecutableRoutine? live = await FindAsync(database, ticket).ConfigureAwait(false);
        RequireMayGrant(database, ticket, live);

        AuthCatalog auth = await authCatalog().ConfigureAwait(false);
        int removed = await RevokeDroppedAsync(database, ticket, auth).ConfigureAwait(false);

        if (live is not { } routine)
            return removed > 0 ? null : throw NotFound(database, ticket);

        RevokeShortfall? shortfall = await auth
            .GrantAsync(ticket.UserName, routine.ToScope(database), Privilege.Execute, revoke: true, OwnerFence(database, ticket))
            .ConfigureAwait(false);

        // A grant on a dropped routine of the name is not one the operator means to keep.
        if (removed > 0 && shortfall is { Removed: Privilege.None })
            shortfall = null;

        UserRecord? user = await auth.TryGetUserAsync(ticket.UserName).ConfigureAwait(false);

        return Join(
            RevokeWarning(database, routine, user, shortfall),
            await AfterApplyAsync(() => Task.FromResult(StoredCallersWarning(database, routine))).ConfigureAwait(false));
    }

    /// <summary>
    /// Removes the grants of the user on routines of the kind and the name of the statement that no longer exist,
    /// and returns how many it removed. Only for a superuser: the owner of the routine of now is not the owner of
    /// a dropped one.
    /// </summary>
    private static async Task<int> RevokeDroppedAsync(DatabaseDescriptor database, GrantTicket ticket, AuthCatalog auth)
    {
        if (database.Options.AuthenticationEnabled && ticket.Grantor is { IsSuperuser: false })
            return 0;

        int removed = 0;

        foreach (GrantRecord grant in await auth.ListGrantsAsync(ticket.UserName).ConfigureAwait(false))
        {
            GrantScope scope = grant.Scope;

            if (scope.Kind != ticket.ScopeKind || scope.DatabaseId != database.Id
                || (grant.Privileges & Privilege.Execute) == 0
                || !string.Equals(scope.RoutineName, ticket.RoutineName, StringComparison.OrdinalIgnoreCase)
                || ExecutableRoutine.IsLive(scope, database.Schema))
                continue;

            await auth.GrantAsync(ticket.UserName, scope, Privilege.Execute, revoke: true).ConfigureAwait(false);
            removed++;
        }

        return removed;
    }

    /// <summary>
    /// The owner id that a change of a user's grant must find in the owner fence of the routine: the grantor's,
    /// when the grantor is the owner and no superuser. Null when no fence applies.
    /// </summary>
    private static string? OwnerFence(DatabaseDescriptor database, GrantTicket ticket) =>
        database.Options.AuthenticationEnabled && ticket.Grantor is { IsSuperuser: false } grantor ? grantor.UserId : null;

    /// <summary>
    /// What still lets <paramref name="user"/> call the routine after the <c>REVOKE</c>, so the operator does
    /// not believe that the access is gone: the privilege of <c>PUBLIC</c>, or ownership. A superuser is named
    /// by <paramref name="shortfall"/>.
    /// </summary>
    private static string? RevokeWarning(DatabaseDescriptor database, ExecutableRoutine routine, UserRecord? user, RevokeShortfall? shortfall)
    {
        List<string> parts = [];
        string target = routine.ToScope(database).DisplayObject();

        if (shortfall is not null)
            parts.Add(shortfall.ToWarning());

        if (routine.OwnerId is { Length: > 0 } ownerId && string.Equals(user?.Id, ownerId, StringComparison.Ordinal))
            parts.Add($"{user!.Name} owns the {routine.KindText} and can still call it.");

        if (routine.IsPublic)
            parts.Add(
                $"PUBLIC still has EXECUTE on {target}{(routine.IsPublicForFunctionsOnly ? " for its functions" : "")}, so every user can call it; " +
                $"REVOKE EXECUTE ON {target} FROM PUBLIC removes that.");

        return parts.Count == 0 ? null : string.Join(' ', parts);
    }

    /// <summary>
    /// Finds the routine that the statement names and checks that the caller may grant it. A caller who is no
    /// superuser gets one answer for a routine of somebody else and for a name that does not exist.
    /// </summary>
    private async Task<ExecutableRoutine> ResolveAsync(DatabaseDescriptor database, GrantTicket ticket)
    {
        ExecutableRoutine? found = await FindAsync(database, ticket).ConfigureAwait(false);

        RequireMayGrant(database, ticket, found);

        return found ?? throw NotFound(database, ticket);
    }

    /// <summary>The routine that the statement names, or null. No check of the caller.</summary>
    private async Task<ExecutableRoutine?> FindAsync(DatabaseDescriptor database, GrantTicket ticket)
    {
        ExecutableRoutine? found = ExecutableRoutine.Find(database.Schema, ticket.ScopeKind, ticket.RoutineName);

        // Another node may have created it a moment ago, and the delta may not have reached this one.
        if (found is null && context.IsClusterMode && TransactionSchemaScope.OverlayFor(database) is null
            && await catalogs.ReconcileSchemaFreshnessAsync(database).ConfigureAwait(false))
            found = ExecutableRoutine.Find(database.Schema, ticket.ScopeKind, ticket.RoutineName);

        return found;
    }

    private static void RequireMayGrant(DatabaseDescriptor database, GrantTicket ticket, ExecutableRoutine? routine)
    {
        if (!database.Options.AuthenticationEnabled || ticket.Grantor is not { IsSuperuser: false } grantor)
            return;

        if (routine is { } found && RoutineAuthorization.IsOwner(found, grantor))
            return;

        string target = $"{ExecutableRoutine.KindTextOf(ticket.ScopeKind)} '{database.Name}.{ticket.RoutineName}'";

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientPrivilege,
            ticket.ScopeKind == GrantScopeKind.Extension
                ? $"Only a superuser may grant or revoke EXECUTE on {target}"
                : $"Only a superuser or the owner may grant or revoke EXECUTE on {target}");
    }

    private static CamusDBException NotFound(DatabaseDescriptor database, GrantTicket ticket)
    {
        string name = ticket.RoutineName;

        if (ticket.ScopeKind == GrantScopeKind.Extension)
            return new CamusDBException(
                CamusDBErrorCodes.ExtensionNotInstalled, $"Extension '{name}' is not installed in database '{database.Name}'");

        bool function = ticket.ScopeKind == GrantScopeKind.Function;
        string kind = function ? "function" : "procedure";

        ExtensionDefinition? extension = function
            ? InlineFunctionDeltaApplier.ExtensionThatDefines(database.Schema, name)
            : InlineProcedureDeltaApplier.ExtensionThatDefinesProcedure(database.Schema, name);

        if (extension is not null)
            return new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"The installed extension '{extension.Name}' defines {kind} '{name}', and EXECUTE is granted on the whole extension: " +
                $"use ON EXTENSION {database.Name}.{extension.Name}");

        return new CamusDBException(
            function ? CamusDBErrorCodes.FunctionNotFound : CamusDBErrorCodes.ProcedureNotFound,
            $"Database '{database.Name}' has no inline {kind} '{name}'");
    }

    /// <summary>The time to record for a change: the cluster clock, or zero on an engine with no node.</summary>
    private HLCTimestamp Now() =>
        context.SharedNode is { } node
            ? node.Raft.HybridLogicalClock.SendOrLocalEvent(node.Raft.GetLocalNodeId())
            : default;
}
