
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Auth;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Auth;

/// <summary>
/// The authorization gate every SQL entry point passes through before a statement touches any lock or
/// mutation. A no-op when <see cref="CamusDBOptions.AuthenticationEnabled"/> is off (the default).
///
/// <para><b>Enforcement happens at two levels, and this class is only the first.</b> Statements whose
/// target is the server or a whole database — user/grant administration, database lifecycle DDL,
/// engine metrics, configuration — are decided here, because there is no table to hang a check on.
/// Everything else is deliberately <em>not</em> decided here: it is enforced per table at the
/// resolution chokepoint in <c>TableOpener.Open</c>, which sees every referenced table including the
/// join and subquery sources that never reach a statement-level gate. This class publishes the
/// caller and the statement's required privilege to the ambient <see cref="AuthorizationContext"/>
/// so that check has what it needs.</para>
///
/// <para><b><see cref="SetAuthorizationScope"/> must be called synchronously from the entry method.</b>
/// It writes an <see cref="AsyncLocal{T}"/>, which flows from a synchronous write down into the
/// caller's callees — a write made inside an awaited method would not reach them, and the per-table
/// check would silently see no scope at all.</para>
///
/// <para>Catalog listings are <em>filtered</em> rather than refused: see
/// <see cref="VisibilityPrincipal"/>. A database the caller cannot see is reported as non-existent by
/// every statement that names one, so the error itself cannot be used to probe for one: see
/// <see cref="DatabaseVisibility"/>.</para>
///
/// <para><b>MONITOR.</b> The node-wide diagnostic views accept a superuser or a holder of
/// <see cref="Privilege.Monitor"/> (<see cref="Principal.CanMonitorNode"/>). MONITOR gives no access to a
/// row, and four places keep that true: the activity lists and the statement views show the SQL text of
/// another user with its literals masked (<see cref="Diagnostics.ActivityViewer"/>); the per-table check
/// opens a table on MONITOR alone only for a statement that reads no row of it
/// (<see cref="ReadsOnlyMetadata"/>, <see cref="AuthorizationScope.MetadataReadUnderMonitor"/>);
/// <c>SHOW STATISTICS</c> then leaves out the column bounds; and the plan-time leaf lookup of
/// <c>EXPLAIN</c> skips such a table.</para>
/// </summary>
internal sealed class StatementAuthorizer
{
    private readonly ExecutorContext context;

    /// <summary>Configuration for this engine; injected, never ambient. See <see cref="ApplyOptions"/>.</summary>
    private CamusDBOptions options;

    internal StatementAuthorizer(ExecutorContext context, CamusDBOptions options)
    {
        this.context = context;
        this.options = options;
    }

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Each statement pins the field once, so an
    /// in-flight statement is authorized against the snapshot it started with.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    /// <summary>
    /// Rejects an unauthenticated request and checks the parsed statement against the caller's
    /// privileges before any lock or mutation:
    /// <list type="bullet">
    ///   <item>a statement that runs in its context database is refused with <c>CADB0010</c>, as if the
    ///     database did not exist, when the caller holds no grant on that database;</item>
    ///   <item>user/grant administration and database lifecycle DDL require the superuser attribute;</item>
    ///   <item>the schema edition statements require <c>ALTER</c> at the scope of their database, and
    ///     <c>COMPLETE</c> and <c>ROLLBACK</c> require <c>DROP</c> too;</item>
    ///   <item>server-level <c>SHOW</c> statements are allowed to any authenticated caller — the
    ///     catalog listings are not rejected but <em>filtered</em>, see <see cref="VisibilityPrincipal"/>;</item>
    ///   <item>an in-database statement requires its mapped privilege at the context database's scope
    ///     (a <c>db.*</c> or global grant satisfies it).</item>
    /// </list>
    ///
    /// <para><b>Scope note:</b> enforcement here is at the database scope. Table-scoped grants
    /// (<c>db.table</c>) and per-object checks for join / subquery / <c>INSERT … SELECT</c> sources are
    /// handled at the per-table chokepoint; this gate fails <em>closed</em> (a table-only grant is
    /// denied a database-wide check, never over-permitted).</para>
    /// </summary>
    internal async Task EnforceAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        if (!options.AuthenticationEnabled)
            return;

        Principal? principal = ticket.Principal;
        if (principal is null)
            throw new CamusDBException(CamusDBErrorCodes.AuthenticationFailed, "Authentication required");

        // A statement that runs in its context database first proves the caller may know that
        // database exists. A caller with no grant on it is told it does not exist, with the error a
        // name that is not registered gets, so no statement can be used to probe for a database.
        //
        // **This runs before every other arm, and that placement is the check.** The arms below
        // answer CADB0517 for a database-scope refusal, and a CADB0517 confirms that the name is
        // registered. The database opener applies the same rule, but it runs after this gate, and
        // some statements here refuse before they reach it. Server-level statements are excluded:
        // they ignore the context database, so a client's default database must not make them fail.
        string? contextDatabaseId = null;
        if (!principal.IsSuperuser && !StatementScope.AllowsEmptyContextDatabase(ast.nodeType))
            contextDatabaseId = await ResolveVisibleContextDatabaseAsync(ticket, principal).ConfigureAwait(false);

        // Drawing from a sequence changes it, and the change is not undone by a rollback. A
        // statement that only reads what this transaction already drew needs no more than a read.
        //
        // **This runs before every other arm, including their early returns, and that placement is
        // the check.** A sequence call can ride inside a statement whose own arm returns early —
        // CREATE TABLE AS SELECT is the one that matters, because its source is bound and executed
        // whatever the outer statement is authorized for, and a FROM-less source opens no table for
        // the per-table chokepoint to see. Checking the statement's calls rather than its shape is
        // what makes one gate cover every carrier.
        if (SequenceCallPrivilege(ast) is { } callPrivilege)
            await RequireDatabasePrivilegeAsync(ticket, principal, callPrivilege, "sequence", contextDatabaseId).ConfigureAwait(false);

        // ALTER USER splits three ways. (Principal.UserName is normalized; normalize the AST target.)
        //
        //  - Changing your own password requires proving you know the current one, through the REPLACE
        //    clause. Without it a stolen bearer token converts into permanent account takeover: the
        //    thief rotates the password and logs back in, and the credential-epoch bump that invalidates
        //    the stolen token does not help, because they know the replacement. Superusers are held to
        //    this too — the account most worth taking over is the one that needs the check most.
        //  - A superuser changing SOMEONE ELSE's password does not present the old one. That is the
        //    account-recovery path, and demanding a secret the operator is resetting precisely because
        //    it is unknown would make recovery impossible.
        //  - Anyone else changing someone else's password is refused.
        //
        // Only the presence of the clause is decided here. Verifying the secret needs the catalog and
        // happens in UserAdminService.AlterUser.
        if (ast.nodeType is NodeType.AlterUser)
        {
            string target = ast.leftAst!.yytext!.ToLowerInvariant();
            bool self = string.Equals(target, principal.UserName, StringComparison.Ordinal);

            if (self)
            {
                if (ast.extendedTwo is not null)
                    return;

                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    "Changing your own password requires the current one: " +
                    "ALTER USER <name> IDENTIFIED BY <new> REPLACE <current>");
            }

            if (principal.IsSuperuser)
                return;

            throw new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege, "Changing another user's password requires a superuser");
        }

        // GRANT and REVOKE EXECUTE are also open to the owner of an inline function or procedure. The owner is
        // in the record of the routine, and its database is not open yet, so the grant service makes the
        // check when it resolves the name. Nothing else grants a routine.
        if (StatementScope.JoinsOpenTransaction(ast))
            return;

        // Other server-level user/grant administration: superuser only. The two flush statements join
        // this gate rather than a gentler one because each is an authorization lever over the whole
        // server: one decides when a privilege change is believed, and the other ends every session on
        // the node. Neither has any per-database meaning a grant could scope down.
        if (ast.nodeType is NodeType.CreateUser or NodeType.CreateUserIfNotExists
            or NodeType.DropUser or NodeType.DropUserIfExists or NodeType.Grant or NodeType.Revoke
            or NodeType.FlushPrivileges or NodeType.FlushSessions)
        {
            if (!principal.CanAdministerUsers)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "User administration requires a superuser");
            return;
        }

        // Database lifecycle DDL: superuser only (finer database-create privileges are future work).
        if (ast.nodeType is NodeType.CreateDatabase or NodeType.CreateDatabaseIfNotExists
            or NodeType.CreateDatabaseBranch or NodeType.CreateDatabaseBranchIfNotExists
            or NodeType.CreateDatabaseRelink or NodeType.DropDatabase or NodeType.DropDatabaseIfExists
            or NodeType.RenameDatabase or NodeType.DropDatabaseAlias or NodeType.CommentOnDatabase)
        {
            if (!principal.IsSuperuser)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Database administration requires a superuser");
            return;
        }

        // A schema edition acts on the whole database. The block holds the DDL lock of the database until it
        // commits, the deadline refuses the requests of the previous edition on every table, and the completion and
        // the rollback drop relations and columns with their rows. So each edition statement needs its privilege at
        // database scope, and a grant on one table does not satisfy it. The edition renames, drops and creates what
        // a user with ALTER, DROP and CREATE TABLE on the database can already change one statement at a time, so
        // those privileges are the bar. The DDL statements inside a BEGIN EDITION block keep their own checks.
        if (ast.nodeType is NodeType.BeginEdition)
        {
            await RequireDatabasePrivilegeAsync(ticket, principal, Privilege.Alter, "schema edition", contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // COMPLETE, ROLLBACK and ALTER EDITION name their database in the SQL and run on it whatever the context
        // database is. COMPLETE and ROLLBACK drop relations and columns, so they need DROP as well as ALTER.
        if (ast.nodeType is NodeType.CompleteEdition or NodeType.RollbackEdition or NodeType.AlterEditionSet)
        {
            await RequireNamedDatabasePrivilegesAsync(
                principal,
                ast.leftAst?.yytext ?? "",
                ast.nodeType switch
                {
                    NodeType.CompleteEdition => "COMPLETE EDITION",
                    NodeType.RollbackEdition => "ROLLBACK EDITION",
                    _ => "ALTER EDITION",
                },
                Privilege.Alter,
                ast.nodeType is NodeType.AlterEditionSet ? Privilege.None : Privilege.Drop).ConfigureAwait(false);
            return;
        }

        // Engine metrics are held to a higher bar than the introspection statements below. Raft
        // partition ids, WAL batch sizes, and transaction-abort rates describe cluster topology and
        // workload volume for the whole node, which no per-database grant scopes down — unlike SHOW
        // DATABASES, whose output is filtered to what the caller can already reach. MONITOR is the
        // grant for node-wide diagnostics, so it passes, as for each view down to SHOW VARIABLES.
        if (ast.nodeType is NodeType.ShowEngineStats)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Engine statistics require a superuser or the MONITOR privilege");
            return;
        }

        // The partition list is held to the engine statistics' bar, for the same reason: leaders,
        // replica sets, commit frontiers and write load describe the cluster topology and the whole
        // node's workload, and no per-database grant scopes them down.
        if (ast.nodeType is NodeType.ShowPartitions)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "The partition list requires a superuser or the MONITOR privilege");
            return;
        }

        // The member list has the partition list's bar: it names the peer endpoints, which the voters
        // and leaders of that list name too.
        if (ast.nodeType is NodeType.ShowClusterMembers)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "The cluster member list requires a superuser or the MONITOR privilege");
            return;
        }

        // The rows of the slow query log carry the SQL text of statements other users ran, so a
        // predicate value from a table this caller has no grant on can appear in the output. No
        // per-database grant scopes that down. A holder of MONITOR who is not a superuser gets the
        // text of another user with its literals masked, so it reads no value.
        if (ast.nodeType is NodeType.ShowSlowQueries)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "The slow query log requires a superuser or the MONITOR privilege");
            return;
        }

        // Statement statistics carry a sample of each shape's SQL text, with the literals of whoever
        // ran it first: the slow query log's reason, and the slow query log's bar and mask.
        if (ast.nodeType is NodeType.ShowStatementStats)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Statement statistics require a superuser or the MONITOR privilege");
            return;
        }

        // Index usage counts the node's whole workload against every index of the database, which no
        // per-table grant scopes down: the engine statistics' reason, and their bar. For the cluster form
        // this is the only check: the peers answer the node secret and know nothing about the caller.
        if (ast.nodeType is NodeType.ShowIndexUsage or NodeType.ShowClusterIndexUsage)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Index usage requires a superuser or the MONITOR privilege");
            return;
        }

        // Configuration is held to the same bar, and for the same reason. Even with the three secret
        // settings masked, the output describes the node's entire security posture and limits — whether
        // authentication and TLS are on, the password hashing cost, the data directory, every rate-limit
        // ceiling — which is reconnaissance material that no per-database grant scopes down.
        if (ast.nodeType is NodeType.ShowVariables)
        {
            if (!principal.CanMonitorNode)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Configuration variables require a superuser or the MONITOR privilege");
            return;
        }

        // CALL needs the EXECUTE privilege on the procedure, or on the extension that defines it. The record is
        // in the database, which is not open yet, so the procedure runner makes the check when it resolves the
        // name. Nothing else runs a CALL, and no argument is
        // evaluated before that check. The gates above already ran: a caller with no grant on the database
        // got the "does not exist" answer, and a sequence call in an argument needed its own privilege.
        if (ast.nodeType is NodeType.Call)
            return;

        // Installing, updating or removing an extension decides which operator-deployed code every
        // statement of the database may run, and the code runs with the server's rights. That is not a
        // per-database grant: it is the superuser bar Postgres sets for untrusted extensions.
        if (ast.nodeType is NodeType.CreateExtension or NodeType.AlterExtensionUpdate or NodeType.DropExtension)
        {
            if (!principal.IsSuperuser)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "CREATE, ALTER and DROP EXTENSION require a superuser");
            return;
        }

        // CREATE FUNCTION needs the CREATE privilege at database scope, or a superuser. The body is C#
        // source from the caller, and the server compiles it only when every member it names is on a
        // list of members that cannot reach outside the call, so this statement does not need the
        // superuser bar that an operator's extension has. Replacing a function that exists also needs
        // its owner; that check needs the record, and the function DDL service makes it under the
        // schema lock.
        if (ast.nodeType is NodeType.CreateFunction or NodeType.CreateOrReplaceFunction)
        {
            await RequireDatabasePrivilegeAsync(ticket, principal, Privilege.Create, "function", contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // CREATE PROCEDURE has the bar of CREATE FUNCTION. The body can also run SQL, and that SQL runs with
        // the rights of the procedure's owner, so it gives its author no right the author does not hold.
        if (ast.nodeType is NodeType.CreateProcedure or NodeType.CreateOrReplaceProcedure)
        {
            await RequireDatabasePrivilegeAsync(ticket, principal, Privilege.Create, "procedure", contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // Dropping a function or a procedure and giving it away need its owner or a superuser, and no grant
        // replaces that: the DDL service checks it against the record, under the schema lock. The
        // visibility gate at the top already ran, so a caller with no grant on the database got the
        // "does not exist" answer.
        if (ast.nodeType is NodeType.DropFunction or NodeType.AlterFunctionOwnerTo
            or NodeType.DropProcedure or NodeType.AlterProcedureOwnerTo)
            return;

        // The list of functions or procedures and the source of one: a caller who may read the database
        // (SELECT at database scope) or who may create functions and procedures in it.
        if (ast.nodeType is NodeType.ShowFunctions or NodeType.ShowCreateFunction
            or NodeType.ShowProcedures or NodeType.ShowCreateProcedure)
        {
            if (!principal.IsSuperuser && contextDatabaseId is not null &&
                !principal.HasPrivilege(Privilege.Select, contextDatabaseId, tableId: null) &&
                !principal.HasPrivilege(Privilege.Create, contextDatabaseId, tableId: null))
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    $"Missing Select or Create privilege on database '{ticket.DatabaseName}' to list its {(ast.nodeType is NodeType.ShowFunctions or NodeType.ShowCreateFunction ? "functions" : "procedures")}");

            return;
        }

        // The triggers and their bodies: a caller who may read the database (SELECT at database scope)
        // or who may alter its tables, which is what CREATE TRIGGER needs.
        if (ast.nodeType is NodeType.ShowTriggers or NodeType.ShowCreateTrigger)
        {
            if (!principal.IsSuperuser && contextDatabaseId is not null &&
                !principal.HasPrivilege(Privilege.Select, contextDatabaseId, tableId: null) &&
                !principal.HasPrivilege(Privilege.Alter, contextDatabaseId, tableId: null))
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    $"Missing Select or Alter privilege on database '{ticket.DatabaseName}' to list its triggers");

            return;
        }

        // The loaded extensions are held to the same bar: file paths, hashes and the trust level of
        // the code running inside the server are deployment detail that no per-database grant scopes
        // down.
        if (ast.nodeType is NodeType.ShowExtensions)
        {
            if (!principal.IsSuperuser)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Loaded extensions require a superuser");
            return;
        }

        // Changing configuration fleet-wide is gated harder still in effect: several of these knobs
        // bound memory, concurrency and background work, so a non-superuser who could SET one has a
        // denial-of-service lever on every node. Reading the overlay needs a superuser too. MONITOR
        // opens SHOW VARIABLES, but none of these statements.
        if (ast.nodeType is NodeType.SetClusterSetting or NodeType.ResetClusterSetting or NodeType.ShowClusterSettings)
        {
            if (!principal.IsSuperuser)
                throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Cluster settings require a superuser");
            return;
        }

        // SHOW GRANTS reads its own caller's privileges freely, and anyone else's only as a superuser.
        // Its output is the full privilege layout of the named account: whether it exists, whether it is
        // a superuser, and every database and table it can reach. That is the same reconnaissance
        // material the three statements above are gated for, and no per-database grant scopes it down.
        // SHOW DATABASES is not a precedent for leaving it open — that output is filtered to what the
        // caller can already see, and this one is not filtered at all.
        if (ast.nodeType is NodeType.ShowGrants)
        {
            string? grantTarget = ast.leftAst?.yytext?.ToLowerInvariant();

            // The bare form resolves to the caller downstream, so there is nothing to compare yet. FOR PUBLIC
            // names no account: it lists what every user of the context database can call, this caller
            // included, and the open of that database refuses a caller with no grant on it.
            if (grantTarget is null or ExecutableRoutine.Public
                || principal.IsSuperuser
                || string.Equals(grantTarget, principal.UserName, StringComparison.Ordinal))
                return;

            // Deliberately does not say whether the named account exists. Refusing before the catalog
            // is read is what closes the existence oracle that the executor's UserDoesNotExist would
            // otherwise hand to any authenticated caller.
            throw new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege, "Reading another user's grants requires a superuser");
        }

        // Listing the accounts, or every account's grants, is strictly more of the same reconnaissance
        // material, so both are held to the same bar with no per-caller exception — there is no "own"
        // subset of a whole-server listing to carve out, the way SHOW GRANTS has one.
        //
        // The refusal is raised here, before the catalog is read, so it cannot vary with what the
        // catalog holds. A gate that answered differently once an account existed would enumerate the
        // catalog just as surely as the listing it is refusing.
        if (ast.nodeType is NodeType.ShowUsers or NodeType.ShowAllGrants)
        {
            if (!principal.IsSuperuser)
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege, "Listing the user catalog requires a superuser");
            return;
        }

        // The running-statement, connection and open-transaction lists, and the cancel and kill that
        // act on them, are open to any authenticated caller and filtered instead: each user sees,
        // cancels and kills only their own, and a superuser all of them. A holder of MONITOR sees every
        // row, with the SQL text of another user's row masked, and cancels and kills only its own. A
        // refusal here would leave a user with no way to find and stop their own runaway query or
        // forgotten transaction. The filter is applied where the rows are built, through
        // ActivityViewerFor, so no unmasked SQL text of another user is ever read into the result.
        if (ast.nodeType is NodeType.ShowQueries or NodeType.ShowClusterQueries
            or NodeType.ShowConnections or NodeType.ShowClusterConnections or NodeType.CancelQuery
            or NodeType.ShowTransactions or NodeType.ShowClusterTransactions or NodeType.KillTransaction)
            return;

        // Server-level introspection: any authenticated caller may run these. SHOW TABLES FROM is
        // gated on its target database instead, by the database opener, and its rows are filtered
        // per table, as SHOW TABLES is.
        if (ast.nodeType is NodeType.ShowDatabases or NodeType.ShowBranches or NodeType.ShowAncestors
            or NodeType.ShowOrphanDatabases or NodeType.ShowDatabaseAliases or NodeType.ShowTablesFrom)
            return;

        // CREATE TABLE is checked at DATABASE scope here — the table does not exist yet, so it cannot
        // be a per-table grant target, and the check must happen before the table is created (not at
        // the post-create re-open). A db.* / global CreateTable grant (or superuser) passes.
        if (ast.nodeType is NodeType.CreateTable or NodeType.CreateTableIfNotExists or NodeType.CreateTableRelink
            or NodeType.CreateTableAsSelect or NodeType.CreateTableAsSelectIfNotExists
            // A view and a materialized view are relations too, and are equally unable to be a
            // per-table grant target before they exist.
            or NodeType.CreateView or NodeType.CreateOrReplaceView
            or NodeType.CreateMaterializedView or NodeType.CreateMaterializedViewIfNotExists)
        {
            await RequireDatabasePrivilegeAsync(
                ticket, principal, Privilege.CreateTable, objectKind: null, contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // Sequence statements are enforced here, at database scope, and cannot be left to the
        // per-table chokepoint: a sequence is not a relation anything opens, so TableOpener.Open
        // never sees one and an unchecked statement would be an unchecked statement.
        if (MapSequenceStatementPrivilege(ast.nodeType) is { } sequencePrivilege)
        {
            await RequireDatabasePrivilegeAsync(ticket, principal, sequencePrivilege, "sequence", contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // SHOW DATABASE reads the database's own metadata (its name and comment), and SHOW ORPHAN
        // TABLES lists the tables dropped from it. Neither opens a table, so the per-table chokepoint
        // never runs for them: left to it, as both once were, they ran with no check at all. Both
        // describe the whole database, so they need SELECT at database scope. A table-only grant
        // makes the database visible, which the gate at the top already allowed, but it does not
        // satisfy this check, which fails closed.
        if (ast.nodeType is NodeType.ShowDatabase or NodeType.ShowOrphanTables)
        {
            await RequireDatabasePrivilegeAsync(
                ticket, principal, Privilege.Select, objectKind: null, contextDatabaseId).ConfigureAwait(false);
            return;
        }

        // Every other in-database statement is enforced PER TABLE at the resolution chokepoint
        // (TableOpener.Open), which sees every referenced table — including join and subquery sources
        // that never reach this statement-level gate. The ambient AuthorizationContext set by the
        // entry point carries the principal and the statement's required privilege down to it.
    }

    /// <summary>
    /// The privilege a sequence <b>statement</b> needs, at database scope, or null when the
    /// statement is not one.
    /// </summary>
    /// <remarks>
    /// Existing privilege bits are reused rather than a new <c>Privilege</c> member being added.
    /// <c>Privilege.All</c> is frozen at compile time and expanded to a stored mask at grant time,
    /// so a new bit would not be picked up by any existing <c>ALL PRIVILEGES</c> grant — every
    /// account an operator believes has everything would be quietly denied until every grant was
    /// re-issued. Creating a sequence creates a relation, so it takes the same bit creating a table
    /// does.
    /// </remarks>
    private static Privilege? MapSequenceStatementPrivilege(NodeType nodeType) => nodeType switch
    {
        NodeType.CreateSequence or NodeType.CreateSequenceIfNotExists => Privilege.CreateTable,
        NodeType.DropSequence or NodeType.DropSequenceIfExists => Privilege.Drop,
        NodeType.AlterSequence or NodeType.AlterSequenceRenameTo or NodeType.CommentOnSequence => Privilege.Alter,
        NodeType.ShowSequences or NodeType.ShowCreateSequence => Privilege.Select,
        _ => null,
    };

    /// <summary>
    /// The privilege the sequence functions a statement calls need, or null when it calls none.
    /// <c>nextval</c> and <c>setval</c> move a counter, so they are writes; <c>currval</c> and
    /// <c>lastval</c> report what this transaction already drew, so they are reads.
    /// </summary>
    private static Privilege? SequenceCallPrivilege(NodeAst ast)
    {
        bool writes = NodeAstWalk.Any(ast, static node =>
            node.nodeType == NodeType.ExprFuncCall
            && node.leftAst?.yytext is { Length: > 0 } writeName
            && (string.Equals(writeName, "nextval", StringComparison.OrdinalIgnoreCase)
                || string.Equals(writeName, "setval", StringComparison.OrdinalIgnoreCase)));

        if (writes)
            return Privilege.Update;

        bool reads = NodeAstWalk.Any(ast, static node =>
            node.nodeType == NodeType.ExprFuncCall
            && node.leftAst?.yytext is { Length: > 0 } readName
            && (string.Equals(readName, "currval", StringComparison.OrdinalIgnoreCase)
                || string.Equals(readName, "lastval", StringComparison.OrdinalIgnoreCase)));

        return reads ? Privilege.Select : null;
    }

    /// <summary>
    /// Requires <paramref name="privilege"/> on the statement's database, for a statement whose target
    /// is not a table and so can never be a per-table grant target: an object that does not exist
    /// yet, a sequence, or the database itself.
    /// </summary>
    /// <param name="objectKind">Named in the refusal message, or null for a statement about the
    /// database as a whole.</param>
    /// <param name="knownDatabaseId">The id the visibility gate already resolved, or null to resolve it
    /// here.</param>
    /// <remarks>
    /// The name is resolved through the registry's live-read fallback, never its cache alone. A
    /// cache-only lookup misses a database another node created moments ago, and a miss here once
    /// skipped the check: the statement then opened the database through the opener, which does read
    /// through, and ran unchecked.
    /// </remarks>
    private async Task RequireDatabasePrivilegeAsync(
        ExecuteSQLTicket ticket, Principal principal, Privilege privilege, string? objectKind, string? knownDatabaseId)
    {
        if (principal.IsSuperuser)
            return;

        string? databaseId = knownDatabaseId
            ?? await ResolveVisibleContextDatabaseAsync(ticket, principal).ConfigureAwait(false);

        // No context database: the validator refuses the statement with its own error.
        if (databaseId is null)
            return;

        if (principal.HasPrivilege(privilege, databaseId, tableId: null))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientPrivilege,
            objectKind is null
                ? $"Missing {privilege} privilege on database '{ticket.DatabaseName}'"
                : $"Missing {privilege} privilege on database '{ticket.DatabaseName}' for a {objectKind} statement");
    }

    /// <summary>
    /// Requires <paramref name="first"/>, and <paramref name="second"/> unless it is <see cref="Privilege.None"/>, at
    /// the scope of <paramref name="databaseName"/>: the database that the statement names in its SQL, which can
    /// differ from the context database. A grant on one table of it does not satisfy the check.
    /// </summary>
    /// <remarks>
    /// The two privileges are checked one at a time. A privilege test asks whether one grant record holds the whole
    /// mask, so a combined mask would refuse a user who holds the two through separate <c>GRANT</c> statements.
    /// A database that the caller may not see, or a name that is not registered, is refused as non-existent, with
    /// the error of the visibility gate, so the statement cannot probe for a database.
    /// </remarks>
    private async Task RequireNamedDatabasePrivilegesAsync(
        Principal principal, string databaseName, string statement, Privilege first, Privilege second)
    {
        if (principal.IsSuperuser)
            return;

        DatabaseRegistry registry = await context.Registry.ConfigureAwait(false);
        DatabaseRegistryEntry? entry = await registry.TryResolveEntryAsync(databaseName).ConfigureAwait(false);

        if (entry is null || DatabaseVisibility.IsHiddenFrom(principal, entry.Id))
            throw DatabaseVisibility.DoesNotExist(databaseName);

        RequireOnDatabase(principal, entry.Id, databaseName, statement, first);

        if (second != Privilege.None)
            RequireOnDatabase(principal, entry.Id, databaseName, statement, second);
    }

    private static void RequireOnDatabase(Principal principal, string databaseId, string databaseName, string statement, Privilege privilege)
    {
        if (!principal.HasPrivilege(privilege, databaseId, tableId: null))
            throw new CamusDBException(
                CamusDBErrorCodes.InsufficientPrivilege,
                $"Missing {privilege} privilege on database '{databaseName}' for {statement}");
    }

    /// <summary>
    /// Resolves the statement's context database and refuses it as non-existent when
    /// <paramref name="principal"/> may not see it (see <see cref="DatabaseVisibility"/>). Returns the
    /// database id, or null when the ticket names no database.
    /// </summary>
    /// <remarks>
    /// A name that is not registered is refused here too, with the same error, rather than left to
    /// the opener. Both answers then come from one place and cannot differ.
    /// </remarks>
    private async Task<string?> ResolveVisibleContextDatabaseAsync(ExecuteSQLTicket ticket, Principal principal)
    {
        if (string.IsNullOrEmpty(ticket.DatabaseName))
            return null;

        DatabaseRegistry registry = await context.Registry.ConfigureAwait(false);
        DatabaseRegistryEntry? entry = await registry.TryResolveEntryAsync(ticket.DatabaseName).ConfigureAwait(false);

        if (entry is null || DatabaseVisibility.IsHiddenFrom(principal, entry.Id))
            throw DatabaseVisibility.DoesNotExist(ticket.DatabaseName);

        return entry.Id;
    }

    /// <summary>
    /// Publishes the request's principal and the statement's required privilege to the ambient
    /// <see cref="AuthorizationContext"/> so the per-table check in <c>TableOpener.Open</c> can consult
    /// them. Must be called <b>synchronously</b> from the entry method (a synchronous
    /// <see cref="AsyncLocal{T}"/> write flows to the caller's execution context and thus down to the
    /// table-open callees; a write inside an awaited method would not). Cleared to defaults when auth
    /// is off so no stale scope from a pooled context leaks in.
    /// </summary>
    internal void SetAuthorizationScope(ExecuteSQLTicket ticket, NodeAst ast)
    {
        if (options.AuthenticationEnabled)
        {
            Principal? principal = ticket.Principal;

            AuthorizationContext.Current = new AuthorizationScope(principal, MapRequiredPrivilege(ast.nodeType))
            {
                MetadataReadUnderMonitor = principal is { IsSuperuser: false, CanMonitorNode: true } && ReadsOnlyMetadata(ast),
            };
            return;
        }

        // Auth disabled: the scope must still be cleared when a pooled execution context carries a
        // stale value — but writing an AsyncLocal (even `default`) forces the runtime to clone the
        // ExecutionContext and re-copy it across every await in the statement. Reading is free, so
        // only pay for the write when there is actually something to clear.
        if (AuthorizationContext.Current != default)
            AuthorizationContext.Current = default;
    }

    /// <summary>
    /// The principal whose grants should filter a catalog listing (<c>SHOW TABLES</c>,
    /// <c>SHOW DATABASES</c>, <c>SHOW BRANCHES</c>, <c>SHOW ANCESTORS</c>), or null when no filtering
    /// applies.
    ///
    /// <para>Null when authentication is disabled, which keeps the unauthenticated deployment listing
    /// every object as before. With authentication on the ticket always carries a principal — a null
    /// one was already rejected by <see cref="EnforceAsync"/> before this is reached — so the
    /// null-propagation here is only a safety net, never a way to opt out of filtering.</para>
    /// </summary>
    internal Principal? VisibilityPrincipal(ExecuteSQLTicket ticket)
        => options.AuthenticationEnabled ? ticket.Principal : null;

    /// <summary>
    /// The <see cref="VisibilityPrincipal"/> for a listing of databases. It has no grant of <c>EXECUTE</c> on a
    /// routine that was dropped, because such a grant gives nothing, and the database open does not count it
    /// either. Only the databases that the caller sees through routines alone are opened to find out.
    /// </summary>
    internal async Task<Principal?> DatabaseVisibilityPrincipalAsync(ExecuteSQLTicket ticket)
    {
        Principal? principal = VisibilityPrincipal(ticket);

        if (principal is null)
            return null;

        IReadOnlySet<string> databaseIds = principal.DatabasesSeenOnlyThroughRoutines();

        if (databaseIds.Count == 0)
            return principal;

        IReadOnlyDictionary<string, Schema> schemas = await context.DatabaseOpener.SchemasByIdAsync(databaseIds).ConfigureAwait(false);

        return principal.WithoutGrants(grant => IsDroppedRoutineGrant(grant, schemas));
    }

    /// <summary>
    /// True when <paramref name="grant"/> is on a routine that no longer exists: the database is not in
    /// <paramref name="schemas"/>, or its routine of that name has another identity.
    /// </summary>
    internal static bool IsDroppedRoutineGrant(GrantRecord grant, IReadOnlyDictionary<string, Schema> schemas) =>
        GrantScope.IsRoutine(grant.Scope.Kind)
        && !(schemas.TryGetValue(grant.Scope.DatabaseId, out Schema? schema) && ExecutableRoutine.IsLive(grant.Scope, schema));

    /// <summary>
    /// The statements that a holder of <c>MONITOR</c> may run on a table it has no grant on. Each one
    /// reads the catalog and the statistics of the table and no row of it: <c>DESCRIBE</c> (and
    /// <c>SHOW COLUMNS</c>), <c>SHOW INDEXES</c>, <c>SHOW STATISTICS</c>, and a plain <c>EXPLAIN</c>
    /// (<c>LOGICAL</c> and <c>PHYSICAL</c> too) of a query with no nested query.
    /// </summary>
    /// <remarks>
    /// <c>EXPLAIN (ANALYZE)</c> runs the query, so it is not in the list. A locking read is not either: it
    /// needs UPDATE, which MONITOR does not give. A nested query of any form (a subquery, a derived table, a
    /// common table expression, or a set operation) leaves the <c>EXPLAIN</c> out, because the bind stage
    /// runs an uncorrelated subquery and prints its result in the plan; the check is on the presence of a
    /// nested <c>SELECT</c>, so a form that a later grammar adds is left out too.
    /// </remarks>
    internal static bool ReadsOnlyMetadata(NodeAst ast) => ast.nodeType switch
    {
        NodeType.ShowColumns or NodeType.ShowIndexes or NodeType.ShowStatistics => true,
        NodeType.Explain or NodeType.ExplainLogical or NodeType.ExplainPhysical =>
            ast.leftAst is { nodeType: NodeType.Select } query && !HasNestedQuery(query),
        _ => false,
    };

    /// <summary>True when a node below <paramref name="query"/> is a query, or a node that holds one.</summary>
    private static bool HasNestedQuery(NodeAst query)
    {
        ReadOnlySpan<NodeAst?> children = [
            query.leftAst, query.rightAst, query.extendedOne, query.extendedTwo, query.extendedThree,
            query.extendedFour, query.extendedFive, query.extendedSix, query.extendedSeven];

        foreach (NodeAst? child in children)
        {
            if (NodeAstWalk.Any(child, static node => node.nodeType is NodeType.Select or NodeType.SelectForUpdate
                    or NodeType.ExprScalarSubquery or NodeType.ExprInSubquery or NodeType.ExprNotInSubquery
                    or NodeType.ExprExistsSubquery or NodeType.ExprExistsCorrelated or NodeType.ExprQuantifiedComparison
                    or NodeType.DerivedTableReference or NodeType.SetOperationReference or NodeType.With
                    or NodeType.CteMaterialization))
                return true;
        }

        return false;
    }

    /// <summary>
    /// Who may see which rows of <c>SHOW QUERIES</c>, <c>SHOW CONNECTIONS</c> and <c>SHOW TRANSACTIONS</c>,
    /// whose SQL text it sees unmasked, and whose statements and transactions <c>CANCEL QUERY</c> and
    /// <c>KILL TRANSACTION</c> may stop, for the caller of <paramref name="ticket"/>. With authentication
    /// off every caller sees everything, as with every other gate here.
    /// </summary>
    internal Diagnostics.ActivityViewer ActivityViewerFor(ExecuteSQLTicket ticket)
        => Diagnostics.ActivityViewer.For(ticket.Principal, options.AuthenticationEnabled);

    /// <summary>
    /// Requires that the caller may change who owns <paramref name="view"/>: a superuser, or its
    /// current owner.
    /// </summary>
    /// <remarks>
    /// Ownership decides whose privileges the view's body runs with, so transferring it is a transfer
    /// of authority — an <c>Alter</c> grant on the view is not enough, or anyone who could rename a
    /// view could also point its definer's rights at an account they control.
    /// </remarks>
    internal async Task RequireViewOwnershipAsync(
        DatabaseDescriptor database, string viewName, Catalogs.Models.ViewSchema view, ExecuteSQLTicket ticket)
    {
        await Task.CompletedTask;

        if (!options.AuthenticationEnabled)
            return;

        Principal? caller = ticket.Principal;

        if (caller is null)
            throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Authentication is required");

        if (caller.IsSuperuser)
            return;

        if (view.Definition?.OwnerId is { Length: > 0 } ownerId
            && string.Equals(caller.UserId, ownerId, StringComparison.Ordinal))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientPrivilege,
            $"Only a superuser or the current owner may change the owner of view '{database.Name}.{viewName}'");
    }

    /// <summary>
    /// Requires that the caller may <paramref name="action"/> the inline function
    /// <paramref name="function"/>: a superuser, or its owner. Called under the schema lock by the
    /// function DDL service, with the record the statement is about to change, so the check and the
    /// change see the same owner.
    /// </summary>
    /// <remarks>
    /// The owner is matched by its immutable id. A function whose owner was dropped, or that was
    /// created while authentication was off, has no owner a caller can match, so only a superuser can
    /// change it. With authentication off there is no caller to check.
    /// </remarks>
    internal void RequireFunctionOwnership(
        DatabaseDescriptor database, Catalogs.Models.InlineFunctionDefinition function, ExecuteSQLTicket ticket, string action) =>
        RequireInlineOwnership(function.OwnerId, ticket, () => $"{action} function '{database.Name}.{function.Name}'");

    /// <summary>
    /// Requires that the caller may <paramref name="action"/> the inline procedure
    /// <paramref name="procedure"/>: a superuser, or its owner. The procedure DDL service calls it under the
    /// schema lock with the record the statement is about to change. The owner is matched as for a function;
    /// see <see cref="RequireFunctionOwnership"/>. A <c>CALL</c> needs <c>EXECUTE</c> instead; see
    /// <see cref="RoutineAuthorization.RequireProcedure"/>.
    /// </summary>
    internal void RequireProcedureOwnership(
        DatabaseDescriptor database, Catalogs.Models.InlineProcedureDefinition procedure, ExecuteSQLTicket ticket, string action) =>
        RequireInlineOwnership(procedure.OwnerId, ticket, () => $"{action} procedure '{database.Name}.{procedure.Name}'");

    /// <summary>
    /// Requires that the caller may make the user <paramref name="newOwnerId"/> the owner of a procedure: a
    /// superuser, or that user. Checked after <see cref="RequireProcedureOwnership"/>.
    /// </summary>
    /// <remarks>
    /// A procedure's SQL runs with its owner's rights. An author who could give a body to any user would get
    /// those rights for the body: give it to a superuser, and wait until a superuser calls it. PostgreSQL has
    /// the same rule (the caller must be able to act as the new owner). A function runs no SQL, so its owner
    /// can give it to anyone.
    /// </remarks>
    internal void RequireMayActAsNewOwner(string? newOwnerId, ExecuteSQLTicket ticket, string procedureName)
    {
        if (!options.AuthenticationEnabled || ticket.Principal is { IsSuperuser: true })
            return;

        if (newOwnerId is { Length: > 0 } && string.Equals(ticket.Principal?.UserId, newOwnerId, StringComparison.Ordinal))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientPrivilege,
            $"Only a superuser may give procedure '{procedureName}' to another user, because its SQL then runs with the rights of that user");
    }

    /// <param name="operation">What the caller wants to do, for the refusal. Called only when it is refused.</param>
    private void RequireInlineOwnership(string? recordOwnerId, ExecuteSQLTicket ticket, Func<string> operation)
    {
        if (!options.AuthenticationEnabled)
            return;

        Principal? caller = ticket.Principal;

        if (caller is null)
            throw new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, "Authentication is required");

        if (caller.IsSuperuser)
            return;

        if (recordOwnerId is { Length: > 0 } ownerId && string.Equals(caller.UserId, ownerId, StringComparison.Ordinal))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.InsufficientPrivilege,
            $"Only a superuser or the owner may {operation()}");
    }

    /// <summary>Maps an in-database statement to the privilege it requires, or null when it needs none.</summary>

    internal static Privilege? MapRequiredPrivilege(NodeType nodeType) => nodeType switch
    {
        NodeType.Select => Privilege.Select,
        // FOR UPDATE needs SELECT *and* UPDATE on the locked table, as in PostgreSQL: it reads the
        // rows and holds the lock an UPDATE of them takes. Only one privilege rides the ambient scope,
        // so this names SELECT (the per-table chokepoint checks it while the table resolves) and the
        // row-locking path checks UPDATE itself, separately, as TRUNCATE does with DROP.
        NodeType.SelectForUpdate or NodeType.ExplainAnalyzeForUpdate => Privilege.Select,
        // Every EXPLAIN form reads the tables it names, so it needs what a SELECT over them needs. Plan
        // output is not metadata only: preparing the plan runs scalar and IN subqueries against storage
        // and folds their results into literals that the rendered plan prints, and ANALYZE runs the whole
        // query. Select is the requirement of the SELECT itself; when the query carries FOR UPDATE, the
        // row-locking path checks UPDATE too, for plain EXPLAIN as well, as PostgreSQL does.
        NodeType.Explain or NodeType.ExplainLogical or NodeType.ExplainPhysical
            or NodeType.ExplainAnalyze => Privilege.Select,
        // INSERT … SELECT maps to the privilege for its TARGET. Its source tables are resolved under
        // a narrowed Select requirement while the source query is built, so this never demands Insert
        // on a table the statement only reads.
        NodeType.Insert or NodeType.InsertSelect => Privilege.Insert,
        NodeType.Update => Privilege.Update,
        NodeType.Delete => Privilege.Delete,
        NodeType.CreateTable or NodeType.CreateTableIfNotExists or NodeType.CreateTableRelink
            or NodeType.CreateTableAsSelect or NodeType.CreateTableAsSelectIfNotExists => Privilege.CreateTable,
        NodeType.DropTable or NodeType.DropTableIfExists => Privilege.Drop,
        // TRUNCATE needs DELETE *and* DROP. Only one privilege can ride the ambient scope the
        // per-table chokepoint reads, so this names DELETE and the truncate path checks DROP
        // itself — separately, because two privileges granted in two statements live in two
        // grant records and a combined mask would match neither.
        NodeType.TruncateTable => Privilege.Delete,
        NodeType.AlterTableAddIndex or NodeType.AlterTableAddIndexIfNotExists
            or NodeType.AlterTableAddUniqueIndex or NodeType.AlterTableAddUniqueIndexIfNotExists
            or NodeType.AlterTableDropIndex or NodeType.AlterTableDropIndexIfExists => Privilege.Index,
        NodeType.AlterTableAddColumn or NodeType.AlterTableDropColumn or NodeType.AlterTableAlterColumnType or NodeType.AlterTableRenameTo
            or NodeType.AlterTableRenameColumn or NodeType.AlterTableRenameIndex
            or NodeType.AlterTableAddConstraintCheck or NodeType.AlterTableAddConstraintForeignKey or NodeType.AlterTableDropConstraint
            or NodeType.AlterTableSetNotNull or NodeType.AlterTableDropNotNull
            or NodeType.AlterTableSetColumnStorage or NodeType.AlterTableRewriteStorage
            or NodeType.AlterTableAddPrimaryKey or NodeType.AlterTableDropPrimaryKey
            or NodeType.AlterTableSetSetting or NodeType.AlterTableResetSetting or NodeType.AnalyzeTable
            or NodeType.CommentOnTable or NodeType.CommentOnColumn or NodeType.CommentOnIndex
            // A trigger changes what every write to the table does, which is the ALTER TABLE bar.
            or NodeType.CreateTrigger or NodeType.DropTrigger => Privilege.Alter,
        // The job of COMPLETE and ROLLBACK opens the relations that it renames and drops, hidden names included.
        // The statement check already required ALTER and DROP at the scope of the database, so the per-table
        // check of each open passes for the same caller. BEGIN EDITION and ALTER EDITION open no relation.
        NodeType.CompleteEdition or NodeType.RollbackEdition => Privilege.Drop,
        NodeType.BeginEdition or NodeType.AlterEditionSet => Privilege.Alter,
        NodeType.ShowTables or NodeType.ShowTablesFrom or NodeType.ShowColumns or NodeType.ShowIndexes or NodeType.ShowCreateTable
            or NodeType.ShowDatabase or NodeType.ShowOrphanTables or NodeType.ShowEditions or NodeType.ShowEdition => Privilege.Select,
        // Statistics report bounds drawn from real column values, so reading them is a read of the
        // table's data — the same bar as selecting from it, and deliberately not a superuser gate.
        NodeType.ShowStatistics => Privilege.Select,
        // Range bounds are decoded from real column values too — a split point IS a value stored in
        // the table — so whoever may read the rows may see where they divide, and nobody else. Same
        // bar as SHOW STATISTICS, and deliberately not a superuser gate: this is the statement an
        // operator reaches for to explain a slow query over a table they already read.
        NodeType.ShowRanges => Privilege.Select,
        // Creating a view or materialized view creates a relation, so it needs the same privilege
        // creating a table does — and is checked at database scope for the same reason: the object
        // does not exist yet, so it cannot be a per-table grant target.
        NodeType.CreateView or NodeType.CreateOrReplaceView
            or NodeType.CreateMaterializedView or NodeType.CreateMaterializedViewIfNotExists => Privilege.CreateTable,
        NodeType.DropView or NodeType.DropViewIfExists
            or NodeType.DropMaterializedView or NodeType.DropMaterializedViewIfExists => Privilege.Drop,
        NodeType.AlterViewRenameTo or NodeType.AlterViewOwnerTo
            or NodeType.AlterMaterializedViewRenameTo
            or NodeType.CommentOnView or NodeType.CommentOnMaterializedView => Privilege.Alter,
        // REFRESH replaces the relation's contents, so it is a write, not a read.
        NodeType.RefreshMaterializedView => Privilege.Insert,
        NodeType.ShowViews or NodeType.ShowMaterializedViews
            or NodeType.ShowCreateView or NodeType.ShowCreateMaterializedView => Privilege.Select,
        _ => null,
    };
}
