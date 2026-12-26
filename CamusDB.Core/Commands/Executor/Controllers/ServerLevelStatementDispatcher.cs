
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Config;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.Auth;
using CamusDB.Core.CommandsExecutor.Controllers.DDL;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Results;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// What one server-level statement did, in the form both SQL entry points can map to their own
/// result type.
/// </summary>
/// <param name="Handled">
/// False when the statement is not server-level at all and the caller should carry on and open a
/// database for it.
/// </param>
/// <param name="Database">
/// The descriptor a statement produced, for the two that create one (<c>CREATE DATABASE</c> and
/// <c>CREATE DATABASE … RELINK</c>). Null for every other server-level statement, none of which
/// opens a database.
/// </param>
/// <param name="ReportsSuccess">
/// Whether the DDL surface reports this statement as an explicit success rather than a defaulted
/// result. Preserves a long-standing distinction: user and grant administration answer
/// <c>Success = true</c>, while drop/rename/comment/cluster-setting answer a defaulted result.
/// </param>
/// <param name="Warning">
/// A note about a statement that succeeded but may not do what the caller intended, or null. A
/// <c>REVOKE</c> that removed less than it named sets it, and so does a <c>CREATE USER</c> while
/// authentication is off. Each entry point copies it into its result, so the warning reaches a remote
/// client.
/// </param>
internal readonly record struct ServerLevelOutcome(
    bool Handled,
    DatabaseDescriptor? Database,
    bool ReportsSuccess,
    string? Warning = null)
{
    /// <summary>The statement is not server-level; the caller should open a database and continue.</summary>
    internal static readonly ServerLevelOutcome NotHandled = new(false, null, false);

    /// <summary>Handled, with no descriptor and a defaulted result on the DDL surface.</summary>
    internal static ServerLevelOutcome Done() => new(true, null, false);

    /// <summary>Handled, reported as an explicit success with no descriptor.</summary>
    internal static ServerLevelOutcome Succeeded(string? warning = null) => new(true, null, true, warning);

    /// <summary>Handled, producing a database descriptor.</summary>
    internal static ServerLevelOutcome Created(DatabaseDescriptor database) => new(true, database, true);
}

/// <summary>
/// The statements whose target is the server or a database itself, dispatched <b>before</b> any
/// database is opened: CREATE / DROP / RENAME / RELINK DATABASE, COMMENT ON DATABASE, user and grant
/// administration, cluster settings, <c>CANCEL QUERY</c> and <c>KILL TRANSACTION</c>.
///
/// <para><b>Opening first would be wrong, not merely wasteful.</b> Loading a descriptor for the
/// database a statement is about to destroy or rename resurrects the very object being removed, and
/// the server-level statements have no database context to open at all — a <c>CREATE DATABASE</c>
/// names a database that does not exist yet.</para>
///
/// <para><b>Shared by both SQL entry points on purpose.</b> A client routes any non-SELECT statement
/// to whichever endpoint it uses for those, so every statement here must be reachable through the
/// DDL entry point and the no-rows entry point alike. When these lists were maintained separately
/// they drifted: the no-rows path was missing <c>CREATE DATABASE</c> and <c>CREATE DATABASE …
/// RELINK</c>, so those statements fell through to the database open and failed with
/// "database does not exist" — indistinguishable, to that client, from an unsupported feature. One
/// list, consulted by both, is what keeps that from recurring.</para>
/// </summary>
internal sealed class ServerLevelStatementDispatcher
{
    private readonly ExecutorContext context;

    private readonly SqlExecutor sqlExecutor;

    private readonly DatabaseLifecycleService databaseLifecycle;

    private readonly SchemaDdlService schemaDdl;

    private readonly UserAdminService userAdmin;

    /// <summary>
    /// The runtime cluster-settings pipeline. Null on engines composed without one, where
    /// <c>SET/RESET CLUSTER SETTING</c> is rejected with a clear error rather than silently applying
    /// to nothing.
    /// </summary>
    private readonly ClusterSettingsService? clusterSettings;

    /// <summary>Cancels a running statement on this node or on the peer that owns it.</summary>
    private readonly Diagnostics.QueryActivityService queryActivity;

    /// <summary>Resolves whose statements the caller of a <c>CANCEL QUERY</c> may stop.</summary>
    private readonly StatementAuthorizer statementAuthorizer;

    /// <summary>Runs <c>COMPLETE EDITION</c>, <c>ROLLBACK EDITION</c> and <c>ALTER EDITION … SET</c>.</summary>
    private readonly DDL.EditionLifecycleService editionLifecycle;

    internal ServerLevelStatementDispatcher(
        ExecutorContext context,
        SqlExecutor sqlExecutor,
        DatabaseLifecycleService databaseLifecycle,
        SchemaDdlService schemaDdl,
        UserAdminService userAdmin,
        ClusterSettingsService? clusterSettings,
        Diagnostics.QueryActivityService queryActivity,
        StatementAuthorizer statementAuthorizer,
        DDL.EditionLifecycleService editionLifecycle
    )
    {
        ArgumentNullException.ThrowIfNull(editionLifecycle);
        this.editionLifecycle = editionLifecycle;

        ArgumentNullException.ThrowIfNull(databaseLifecycle);
        ArgumentNullException.ThrowIfNull(schemaDdl);
        ArgumentNullException.ThrowIfNull(userAdmin);

        this.context = context;
        this.sqlExecutor = sqlExecutor;
        this.databaseLifecycle = databaseLifecycle;
        this.schemaDdl = schemaDdl;
        this.userAdmin = userAdmin;
        this.clusterSettings = clusterSettings;
        this.queryActivity = queryActivity;
        this.statementAuthorizer = statementAuthorizer;
    }

    /// <summary>
    /// Whether <paramref name="nodeType"/> is dispatched before any database is opened, for a caller
    /// that must reason about the routing without executing anything.
    ///
    /// <para>It forwards to <see cref="StatementScope.IsDatabaseScopedMutation"/> rather than
    /// restating the list. The two must agree exactly — the transports skip the transaction on the
    /// strength of that list, and the switch below is what decides whether a descriptor comes back —
    /// and a second copy is how they come to disagree. Keeping one list is the whole point.</para>
    /// </summary>
    internal static bool IsServerLevel(NodeType nodeType) => StatementScope.IsDatabaseScopedMutation(nodeType);

    /// <summary>
    /// Executes <paramref name="ast"/> when it is server-level, and reports
    /// <see cref="ServerLevelOutcome.NotHandled"/> otherwise so the caller can open a database and
    /// carry on.
    /// </summary>
    internal async Task<ServerLevelOutcome> TryExecuteAsync(ExecuteSQLTicket ticket, NodeAst ast)
    {
        // A statement here commits at once in transactions of its own, so a ROLLBACK of the client's open
        // transaction could not undo it. Sent in such a transaction, it is refused, and the caller marks the
        // transaction rollback-only, as for any failed statement. A GRANT on a function joins the transaction, and a
        // cancel, a kill or a flush runs beside it. The transports send every other one in with the transaction
        // (StatementScope.TakesOpenTransaction), so this check is the one place of the rule.
        if (ticket.TxnState is { IsSessionOwned: true } && IsServerLevel(ast.nodeType))
            StatementScope.RefuseInOpenTransaction(ast);

        switch (ast.nodeType)
        {
            case NodeType.CreateDatabase:
            case NodeType.CreateDatabaseIfNotExists:
            case NodeType.CreateDatabaseBranch:
            case NodeType.CreateDatabaseBranchIfNotExists:
                {
                    bool isBranch = ast.nodeType is NodeType.CreateDatabaseBranch or NodeType.CreateDatabaseBranchIfNotExists;
                    bool ifNotExists = ast.nodeType is NodeType.CreateDatabaseIfNotExists or NodeType.CreateDatabaseBranchIfNotExists;
                    string dbName = ast.leftAst!.yytext!;
                    string? branchFrom = isBranch ? ast.rightAst!.yytext! : null;

                    DatabaseDescriptor created = await databaseLifecycle
                        .CreateDatabase(new CreateDatabaseTicket(dbName, ifNotExists, branchFrom))
                        .ConfigureAwait(false);

                    return ServerLevelOutcome.Created(created);
                }

            case NodeType.CreateDatabaseRelink:
                {
                    string dbName = ast.leftAst!.yytext!;
                    string orphanId = SQLExecutorBaseCreator.UnquoteStringLiteral(ast.rightAst!.yytext!);

                    DatabaseDescriptor relinked = await databaseLifecycle
                        .RelinkDatabase(new RelinkDatabaseTicket(dbName, orphanId))
                        .ConfigureAwait(false);

                    return ServerLevelOutcome.Created(relinked);
                }

            case NodeType.DropDatabase:
            case NodeType.DropDatabaseIfExists:
                {
                    string dbName = ast.leftAst!.yytext!;
                    bool ifExists = ast.nodeType == NodeType.DropDatabaseIfExists;
                    bool force = ast.yytext == "force";

                    await databaseLifecycle
                        .DropDatabase(new DropDatabaseTicket(dbName, ifExists, force))
                        .ConfigureAwait(false);

                    return ServerLevelOutcome.Done();
                }

            case NodeType.RenameDatabase:
                {
                    string oldName = ast.leftAst!.yytext!;
                    string newName = ast.rightAst!.yytext!;
                    (bool keepAlias, TimeSpan? aliasDeadline) = DatabaseRenameOptions.Read(ast.extendedOne);

                    await databaseLifecycle
                        .RenameDatabase(new RenameDatabaseTicket(oldName, newName, keepAlias, aliasDeadline))
                        .ConfigureAwait(false);

                    return ServerLevelOutcome.Done();
                }

            case NodeType.DropDatabaseAlias:
                await databaseLifecycle
                    .DropDatabaseAlias(ast.leftAst!.yytext!, ast.rightAst!.yytext!)
                    .ConfigureAwait(false);

                return ServerLevelOutcome.Done();

            // A database comment lives on the cross-database registry entry, so it is handled here —
            // before any database is opened — alongside the other database-scoped DDL.
            case NodeType.CommentOnDatabase:
                {
                    CommentTicket databaseCommentTicket = sqlExecutor.CreateCommentTicket(ticket, ast);
                    context.Validator.Validate(databaseCommentTicket);
                    await schemaDdl.CommentDatabase(databaseCommentTicket).ConfigureAwait(false);

                    return ServerLevelOutcome.Done();
                }

            // User and grant administration lives in the shared _system/auth keyspace and opens no
            // database of its own (a GRANT on a table or a routine opens its target database itself,
            // inside Grant).
            case NodeType.CreateUser:
            case NodeType.CreateUserIfNotExists:
                ExecuteDDLSQLResult createdUser = await userAdmin.CreateUser(sqlExecutor.CreateCreateUserTicket(ticket, ast)).ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded(createdUser.Warning);

            case NodeType.AlterUser:
                await userAdmin.AlterUser(sqlExecutor.CreateAlterUserTicket(ticket, ast)).ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            case NodeType.DropUser:
            case NodeType.DropUserIfExists:
                await userAdmin.DropUser(sqlExecutor.CreateDropUserTicket(ast)).ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            case NodeType.Grant:
            case NodeType.Revoke:
                {
                    GrantTicket grant = sqlExecutor.CreateGrantTicket(ast, ticket.DatabaseName, ticket.Principal) with
                    {
                        Transaction = ticket.TxnState is { IsSessionOwned: true } tx ? tx : null,
                    };

                    // A change for PUBLIC is a part of the transaction: a SET TRANSACTION after it is not the
                    // first statement. Both the DDL and the no-rows entry points come here, and return before
                    // their own marker. A grant to a user commits apart from the transaction.
                    if (grant.ToPublic && grant.Transaction is { } joined)
                        joined.MarkStatementExecuted();

                    ExecuteDDLSQLResult granted = await userAdmin.Grant(grant).ConfigureAwait(false);
                    return ServerLevelOutcome.Succeeded(granted.Warning);
                }

            // The two flushes act on the same auth keyspace and on this node's own caches. They are
            // dispatched here for the same reason the statements above are: they name no database, so
            // opening one for them would be pure ceremony, and the transports skip the transaction on
            // the strength of this routing.
            case NodeType.FlushPrivileges:
                await userAdmin.FlushPrivilegesAsync().ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            case NodeType.FlushSessions:
                await userAdmin.FlushSessionsAsync().ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            // The cancel acts on this node's running-statement list, or on a peer's; it names no
            // database. Ownership is checked where the statement is found, on the node that owns it,
            // so a user can stop only their own statements unless they are a superuser.
            case NodeType.CancelQuery:
                await queryActivity
                    .CancelAsync(ActivityIdOf(ticket, ast.leftAst!, "CANCEL QUERY"), statementAuthorizer.ActivityViewerFor(ticket))
                    .ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            // The kill acts on the host's open transactions, on this node or on the peer that owns the
            // id, under the same ownership rule as the cancel. It rolls the transaction back through
            // that transaction's own manager and opens no database here.
            case NodeType.KillTransaction:
                await queryActivity
                    .KillTransactionAsync(
                        ActivityIdOf(ticket, ast.leftAst!, "KILL TRANSACTION"),
                        statementAuthorizer.ActivityViewerFor(ticket),
                        new Diagnostics.TransactionKiller(
                            ticket.Principal?.UserName,
                            Diagnostics.StatementOrigin.Current?.ClientAddress,
                            queryActivity.Registry.NodeLabel))
                    .ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            // The change validates against the resulting configuration, replicates through the
            // settings log (or applies locally in standalone mode), and opens no database and no
            // transaction.
            case NodeType.SetClusterSetting:
            case NodeType.ResetClusterSetting:
                await ExecuteClusterSettingChangeAsync(ast).ConfigureAwait(false);
                return ServerLevelOutcome.Done();

            // The lifecycle of a schema edition names its database in the SQL. The service opens it, and runs
            // each step as an ordinary schema change of that database.
            case NodeType.CompleteEdition:
                await editionLifecycle.CompleteAsync(ticket, ast).ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            case NodeType.RollbackEdition:
                return ServerLevelOutcome.Succeeded(await editionLifecycle.RollbackAsync(ticket, ast).ConfigureAwait(false));

            case NodeType.AlterEditionSet:
                await editionLifecycle.SetDeadlineAsync(ticket, ast).ConfigureAwait(false);
                return ServerLevelOutcome.Succeeded();

            default:
                return ServerLevelOutcome.NotHandled;
        }
    }

    /// <summary>
    /// The id that <c>CANCEL QUERY</c> or <c>KILL TRANSACTION</c> names: a string literal, or a
    /// placeholder bound from the request's parameters.
    ///
    /// <para>A bound value must be a string. Any other type, a NULL included, is refused rather than
    /// turned into text, because a number turned into text could never be an id and would answer as
    /// an unknown one. A bound value is an id, never SQL: quotes in it are characters of the id, so
    /// it can only fail to match.</para>
    /// </summary>
    private static string ActivityIdOf(ExecuteSQLTicket ticket, NodeAst idAst, string statement)
    {
        if (idAst.nodeType == NodeType.String)
            return SqlStringLiteral.Decode(idAst.yytext!);

        ColumnValue bound = SQLExecutorBaseCreator.EvalExpr(idAst, EmptyRow, ticket.Parameters);
        if (bound.Type != ColumnType.String)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"{statement} takes its id as a string; the bound value is {bound.Type}");

        return bound.StrValue ?? "";
    }

    /// <summary>The empty row <see cref="ActivityIdOf"/> evaluates a placeholder against; it reads no column.</summary>
    private static readonly IReadOnlyDictionary<string, ColumnValue> EmptyRow = new Dictionary<string, ColumnValue>();

    /// <summary>
    /// Executes <c>SET CLUSTER SETTING</c> / <c>RESET CLUSTER SETTING</c> through the settings
    /// pipeline: key and value validation (against the resulting configuration) happen there,
    /// before anything replicates. Engines composed without the service reject the statement
    /// rather than silently applying to nothing.
    /// </summary>
    internal async Task ExecuteClusterSettingChangeAsync(NodeAst ast)
    {
        if (clusterSettings is null)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInternalOperation,
                "Cluster settings are not available on this engine");

        string key = ast.leftAst!.yytext!;

        if (ast.nodeType == NodeType.SetClusterSetting)
            await clusterSettings.SetAsync(key, ClusterSettingValueText(ast.rightAst!)).ConfigureAwait(false);
        else
            await clusterSettings.ResetAsync(key).ConfigureAwait(false);
    }

    /// <summary>
    /// Renders a parsed literal back to the text form a configuration file would carry — the one
    /// spelling the overlay parser accepts, so a value read from <c>SHOW VARIABLES</c> pastes back
    /// unchanged. Bare identifiers pass through for the enum-valued settings
    /// (<c>read_committed</c>, <c>adaptive</c>, …).
    /// </summary>
    private static string ClusterSettingValueText(NodeAst value) => value.nodeType switch
    {
        NodeType.String => SQLExecutorBaseCreator.UnquoteStringLiteral(value.yytext!),
        NodeType.Integer or NodeType.Float or NodeType.Bool or NodeType.Identifier => value.yytext!,
        _ => throw new CamusDBException(
            CamusDBErrorCodes.InvalidInput,
            $"Unsupported value literal for SET CLUSTER SETTING: {value.nodeType}"
        ),
    };
}
