/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

/// <summary>
/// Classifies a parsed statement by the context it needs, for the transport layers that must decide
/// whether to resolve a database and open a transaction before handing the statement to
/// <c>CommandExecutor</c>.
///
/// <para>This exists because that decision used to be an inline <c>nodeType is … or …</c> list
/// copy-pasted into each entry point (REST DDL, REST non-query, gRPC DDL, and the ticket validator).
/// Adding a statement meant remembering every copy, and forgetting one failed in a particularly bad
/// way: the transport opened a transaction for a statement that returns no descriptor, then passed
/// that null descriptor to <c>CommitAsync</c> — surfacing a <c>NullReferenceException</c> to the
/// caller <em>after</em> the mutation had already committed. One list, one place.</para>
/// </summary>
public static class StatementScope
{
    /// <summary>
    /// True for statements <c>CommandExecutor</c> dispatches <b>before</b> opening a database: they
    /// name their target inside the SQL, touch only the cross-database registry, and return no
    /// <c>DatabaseDescriptor</c>.
    ///
    /// <para>A transport must not begin a transaction for these, and must not pass the returned
    /// (default, descriptor-less) result to a commit. A request that sends one with an open transaction
    /// is the exception: see <see cref="TakesOpenTransaction"/>.</para>
    /// </summary>
    public static bool IsDatabaseScopedMutation(NodeType nodeType) => nodeType is
        NodeType.CreateDatabase or NodeType.CreateDatabaseIfNotExists or
        NodeType.CreateDatabaseBranch or NodeType.CreateDatabaseBranchIfNotExists or
        NodeType.CreateDatabaseRelink or
        NodeType.DropDatabase or NodeType.DropDatabaseIfExists or
        NodeType.RenameDatabase or
        // A database alias lives in the registry next to the name entries, so its removal is a registry change.
        NodeType.DropDatabaseAlias or
        NodeType.CommentOnDatabase or
        // The lifecycle of a schema edition names its database in the SQL, as RENAME DATABASE does. The
        // dispatcher opens that database itself and runs the step as a job on the schema leader.
        NodeType.CompleteEdition or NodeType.RollbackEdition or NodeType.AlterEditionSet or
        // Users and grants are server-level: they name their target in the SQL, touch only the shared
        // _system/auth keyspace, and return no DatabaseDescriptor — so no transport opens a database
        // or a transaction for them.
        NodeType.CreateUser or NodeType.CreateUserIfNotExists or
        NodeType.AlterUser or
        NodeType.DropUser or NodeType.DropUserIfExists or
        NodeType.Grant or NodeType.Revoke or
        // The two flushes act on that same server-level auth keyspace and on this node's own caches.
        // They name no database, so a transport must open neither one nor a transaction for them.
        NodeType.FlushPrivileges or NodeType.FlushSessions or
        // Cluster settings are server-level: they name their key in the SQL, touch only the shared
        // _system/settings keyspace (via the replicated settings log), and return no descriptor.
        NodeType.SetClusterSetting or NodeType.ResetClusterSetting or
        // A cancel acts on this process's running-statement list, or on a peer's. It names no
        // database, so a transport must open neither one nor a transaction for it.
        NodeType.CancelQuery or
        // A kill acts on the host's list of open transactions, or on a peer's, and rolls the named
        // transaction back through its own manager. It opens no database and no transaction itself.
        NodeType.KillTransaction;

    /// <summary>
    /// True for <c>GRANT</c> and <c>REVOKE</c> on an extension, a function or a procedure, the only statements of
    /// <see cref="IsDatabaseScopedMutation"/> that use an explicit transaction which the client has open. The
    /// form for <c>PUBLIC</c> changes the schema, so it is a part of that transaction, and each form can name a
    /// function that the transaction created. A transport passes the open transaction, and begins none of its own.
    /// </summary>
    public static bool JoinsOpenTransaction(NodeAst ast) =>
        ast.nodeType is NodeType.Grant or NodeType.Revoke && ast.yytext is "extension" or "function" or "procedure";

    /// <summary>
    /// True for the statements of <see cref="IsDatabaseScopedMutation"/> that run beside an open transaction of the
    /// client: <c>FLUSH PRIVILEGES</c>, <c>FLUSH SESSIONS</c>, <c>CANCEL QUERY</c> and <c>KILL TRANSACTION</c>. They
    /// act on caches, sessions and running work, and change no data that a <c>ROLLBACK</c> could restore. A client
    /// can need to cancel a statement or end a transaction while its own transaction is open.
    /// </summary>
    public static bool RunsBesideOpenTransaction(NodeType nodeType) => nodeType is
        NodeType.FlushPrivileges or NodeType.FlushSessions or NodeType.CancelQuery or NodeType.KillTransaction;

    /// <summary>
    /// True when a transport sends a statement of <see cref="IsDatabaseScopedMutation"/> into the client's open
    /// transaction: every one except <see cref="RunsBesideOpenTransaction"/>. The engine then runs it in that
    /// transaction (<see cref="JoinsOpenTransaction"/>) or refuses it (<see cref="RefuseInOpenTransaction"/>), so the
    /// transports carry no copy of that rule.
    /// </summary>
    public static bool TakesOpenTransaction(NodeType nodeType) =>
        IsDatabaseScopedMutation(nodeType) && !RunsBesideOpenTransaction(nodeType);

    /// <summary>
    /// Refuses a statement of <see cref="IsDatabaseScopedMutation"/> that runs in an explicit transaction of the
    /// client, with <see cref="CamusDBErrorCodes.StatementNotAllowedInTransaction"/>. A <c>GRANT</c> or <c>REVOKE</c>
    /// that joins the transaction (<see cref="JoinsOpenTransaction"/>) and a statement that runs beside it
    /// (<see cref="RunsBesideOpenTransaction"/>) pass.
    ///
    /// <para>Every other one commits at once in transactions of its own, so a later <c>ROLLBACK</c> of the client's
    /// transaction cannot undo it. Without this check, <c>BEGIN; DROP DATABASE x; ROLLBACK</c> dropped <c>x</c> and
    /// reported success. PostgreSQL refuses <c>CREATE DATABASE</c> and <c>DROP DATABASE</c> in a transaction block in
    /// the same way. A server-level statement added later is refused by default.</para>
    ///
    /// <para>The refusal is a failed statement: it aborts the transaction, and the transports roll the transaction
    /// back, as for any other failed statement. The client's <c>ROLLBACK</c> then succeeds.</para>
    /// </summary>
    public static void RefuseInOpenTransaction(NodeAst ast)
    {
        if (JoinsOpenTransaction(ast) || RunsBesideOpenTransaction(ast.nodeType))
            return;

        throw new CamusDBException(
            CamusDBErrorCodes.StatementNotAllowedInTransaction,
            $"{ServerLevelCommandName(ast.nodeType)} cannot run inside an explicit transaction: it commits at once, and " +
            "a later ROLLBACK cannot undo it. Commit or roll back first, then run it.");
    }

    /// <summary>
    /// The command name of a statement of <see cref="IsDatabaseScopedMutation"/>, as the client wrote it, for an
    /// error message. The forms of one command share one name: <c>CREATE DATABASE … BRANCH FROM</c> is
    /// <c>CREATE DATABASE</c>.
    /// </summary>
    internal static string ServerLevelCommandName(NodeType nodeType) => nodeType switch
    {
        NodeType.CreateDatabase or NodeType.CreateDatabaseIfNotExists or NodeType.CreateDatabaseBranch or
        NodeType.CreateDatabaseBranchIfNotExists or NodeType.CreateDatabaseRelink => "CREATE DATABASE",
        NodeType.DropDatabase or NodeType.DropDatabaseIfExists => "DROP DATABASE",
        NodeType.RenameDatabase => "RENAME DATABASE",
        NodeType.DropDatabaseAlias => "ALTER DATABASE ... DROP ALIAS",
        NodeType.CommentOnDatabase => "COMMENT ON DATABASE",
        NodeType.CompleteEdition => "ALTER DATABASE ... COMPLETE EDITION",
        NodeType.RollbackEdition => "ALTER DATABASE ... ROLLBACK EDITION",
        NodeType.AlterEditionSet => "ALTER DATABASE ... ALTER EDITION",
        NodeType.CreateUser or NodeType.CreateUserIfNotExists => "CREATE USER",
        NodeType.AlterUser => "ALTER USER",
        NodeType.DropUser or NodeType.DropUserIfExists => "DROP USER",
        NodeType.Grant => "GRANT",
        NodeType.Revoke => "REVOKE",
        NodeType.SetClusterSetting => "SET CLUSTER SETTING",
        NodeType.ResetClusterSetting => "RESET CLUSTER SETTING",
        NodeType.FlushPrivileges => "FLUSH PRIVILEGES",
        NodeType.FlushSessions => "FLUSH SESSIONS",
        NodeType.CancelQuery => "CANCEL QUERY",
        NodeType.KillTransaction => "KILL TRANSACTION",
        _ => nodeType.ToString(),
    };

    /// <summary>
    /// True for schema DDL: statements that change what objects a database contains, run inside their
    /// own DDL transaction, and return no rows.
    ///
    /// <para>Its purpose is to let the <b>non-query</b> entry point accept them. A client routes every
    /// non-SELECT statement to whichever endpoint it uses for those, so DDL arrives there as readily
    /// as at the DDL endpoint — and a statement that works through one and reports "unknown statement"
    /// through the other is, to that client, indistinguishable from one the server does not support.
    /// The non-query path recognizes them here and hands them to the same implementation rather than
    /// carrying a second copy of it.</para>
    ///
    /// <para>Deliberately excluded: <c>CREATE TABLE … AS SELECT</c> and the <c>COMMENT ON</c> family,
    /// which the non-query path already handles itself — the first because it writes rows and returns
    /// the table it created, the second because it is reachable without a DDL transaction. Also
    /// excluded is <c>REFRESH MATERIALIZED VIEW</c>, which is not DDL at all: it replaces a relation's
    /// contents and reports a row count.</para>
    /// </summary>
    public static bool IsSchemaDdl(NodeType nodeType) => nodeType is
        NodeType.CreateTable or NodeType.CreateTableIfNotExists or NodeType.CreateTableRelink or
        NodeType.DropTable or NodeType.DropTableIfExists or
        NodeType.TruncateTable or
        NodeType.AlterTableAddColumn or NodeType.AlterTableDropColumn or NodeType.AlterTableAlterColumnType or
        NodeType.AlterTableAddIndex or NodeType.AlterTableAddIndexIfNotExists or
        NodeType.AlterTableAddUniqueIndex or NodeType.AlterTableAddUniqueIndexIfNotExists or
        NodeType.AlterTableDropIndex or NodeType.AlterTableDropIndexIfExists or
        NodeType.AlterTableAddPrimaryKey or NodeType.AlterTableDropPrimaryKey or
        NodeType.AlterTableRenameTo or NodeType.AlterTableRenameColumn or NodeType.AlterTableRenameIndex or
        NodeType.AlterTableAddConstraintCheck or NodeType.AlterTableAddConstraintForeignKey or NodeType.AlterTableDropConstraint or
        NodeType.AlterTableSetNotNull or NodeType.AlterTableDropNotNull or
        NodeType.AlterTableSetColumnStorage or NodeType.AlterTableRewriteStorage or
        NodeType.AlterTableSetSetting or NodeType.AlterTableResetSetting or
        NodeType.CreateView or NodeType.CreateOrReplaceView or
        NodeType.DropView or NodeType.DropViewIfExists or
        NodeType.AlterViewRenameTo or NodeType.AlterViewOwnerTo or
        NodeType.CreateMaterializedView or NodeType.CreateMaterializedViewIfNotExists or
        NodeType.DropMaterializedView or NodeType.DropMaterializedViewIfExists or
        NodeType.AlterMaterializedViewRenameTo or
        NodeType.CreateSequence or NodeType.CreateSequenceIfNotExists or
        NodeType.DropSequence or NodeType.DropSequenceIfExists or
        NodeType.AlterSequence or NodeType.AlterSequenceRenameTo or
        NodeType.CreateTrigger or NodeType.DropTrigger or
        NodeType.CreateExtension or NodeType.AlterExtensionUpdate or NodeType.DropExtension or
        NodeType.CreateFunction or NodeType.CreateOrReplaceFunction or NodeType.DropFunction or NodeType.AlterFunctionOwnerTo or
        NodeType.CreateProcedure or NodeType.CreateOrReplaceProcedure or NodeType.DropProcedure or NodeType.AlterProcedureOwnerTo;

    /// <summary>
    /// True for the row-returning statements the query executor answers <b>before</b> opening a
    /// database: they read the cross-database registry, the server-level auth catalog, or this
    /// process's own state, and they return <c>null</c> where every other query returns a
    /// <c>DatabaseDescriptor</c>.
    ///
    /// <para>A transport must run these with no transaction at all. Sending one down the autocommit
    /// path fails twice over: with no database named, the begin is refused outright ("DatabaseName is
    /// required"), and with one named, the begin succeeds and the commit then dereferences the null
    /// descriptor. Both were live: <c>SHOW GRANTS</c> was absent from the copy of this list that each
    /// of the four query entry points carried inline, and failed on every path a client could reach
    /// it through. One list, one place — the same reason
    /// <see cref="IsDatabaseScopedMutation"/> exists for the no-rows entry points.</para>
    /// </summary>
    /// <summary>
    /// <see cref="IsServerLevelQuery(NodeType)"/> for a parsed statement, which a transport routes by. One form of
    /// a server-level node is not: <c>SHOW GRANTS FOR PUBLIC</c> lists the routines of the context database, so it
    /// reads that database, and in the transaction of the caller it sees what the transaction changed.
    /// </summary>
    public static bool IsServerLevelQuery(NodeAst ast) => IsServerLevelQuery(ast.nodeType) && !IsShowGrantsForPublic(ast);

    /// <summary>True for <c>SHOW GRANTS FOR PUBLIC</c>, in any case of the name.</summary>
    public static bool IsShowGrantsForPublic(NodeAst ast) =>
        ast.nodeType == NodeType.ShowGrants && string.Equals(ast.leftAst?.yytext, "public", StringComparison.OrdinalIgnoreCase);

    public static bool IsServerLevelQuery(NodeType nodeType) => nodeType is
        NodeType.ShowDatabases or
        NodeType.ShowBranches or
        NodeType.ShowAncestors or
        NodeType.ShowOrphanDatabases or
        // The aliases of renamed databases live in the registry, not in any database.
        NodeType.ShowDatabaseAliases or
        // Names its own target database and reads only that database's in-memory schema, so the
        // context database and a transaction on it play no part.
        NodeType.ShowTablesFrom or
        // Grants live in the shared auth keyspace, not in any database. So do the accounts themselves
        // and the all-account grant listing.
        NodeType.ShowGrants or
        NodeType.ShowAllGrants or
        NodeType.ShowUsers or
        // Per-process metrics; there is no database to read them from.
        NodeType.ShowEngineStats or
        // This node's in-memory view of the Raft partitions; not read from any database either.
        NodeType.ShowPartitions or
        // The committed Raft roster, from this node's memory; not read from any database either.
        NodeType.ShowClusterMembers or
        // Per-process configuration; likewise not read from any database.
        NodeType.ShowVariables or
        // The C# extensions this process loaded at startup; per node, not read from any database.
        NodeType.ShowExtensions or
        // This process's own slow query log; not read from any database either.
        NodeType.ShowSlowQueries or
        // This process's own per-shape statement totals; rows carry their database, but nothing is
        // read from one.
        NodeType.ShowStatementStats or
        // The cluster-wide settings overlay; not read from any database either.
        NodeType.ShowClusterSettings or
        // The statements, connections and open transactions this process, or the cluster, serves now.
        NodeType.ShowQueries or NodeType.ShowClusterQueries or
        NodeType.ShowConnections or NodeType.ShowClusterConnections or
        NodeType.ShowTransactions or NodeType.ShowClusterTransactions;

    /// <summary>
    /// True for the statements that <c>CommandExecutor.ExecuteSQLQuery</c> answers with rows:
    /// <c>SELECT</c>, the <c>SHOW</c> family, the <c>EXPLAIN</c> family and <c>ANALYZE</c>. Every other
    /// statement goes to <c>ExecuteNonSQLQuery</c>, which also accepts schema DDL
    /// (<see cref="IsSchemaDdl"/>).
    ///
    /// <para>For a host that takes free-form SQL and must choose the entry point itself, such as the
    /// browser playground. The clients of the REST and gRPC transports choose the endpoint, and those
    /// transports refuse a statement on a query endpoint by the same list
    /// (<see cref="RunsOnQueryPath"/>). The list must match the query executor's dispatch: a statement
    /// added there and not here is refused on every query endpoint.</para>
    /// </summary>
    public static bool ReturnsRows(NodeType nodeType) => nodeType is
        NodeType.Select or NodeType.SelectForUpdate or
        NodeType.Explain or NodeType.ExplainLogical or NodeType.ExplainPhysical or NodeType.ExplainAnalyze or
        NodeType.ExplainAnalyzeForUpdate or
        NodeType.AnalyzeTable or
        NodeType.ShowTables or NodeType.ShowColumns or NodeType.ShowIndexes or NodeType.ShowStatistics or
        NodeType.ShowRanges or NodeType.ShowCreateTable or NodeType.ShowDatabase or
        NodeType.ShowViews or NodeType.ShowMaterializedViews or
        NodeType.ShowCreateView or NodeType.ShowCreateMaterializedView or
        NodeType.ShowSequences or NodeType.ShowCreateSequence or
        NodeType.ShowFunctions or NodeType.ShowCreateFunction or
        NodeType.ShowProcedures or NodeType.ShowCreateProcedure or
        NodeType.ShowTriggers or NodeType.ShowCreateTrigger or
        NodeType.ShowOrphanTables or NodeType.ShowIndexUsage or NodeType.ShowClusterIndexUsage or
        NodeType.ShowEditions or NodeType.ShowEdition ||

        IsServerLevelQuery(nodeType);

    /// <summary>
    /// The statement-level form of <see cref="ReturnsRows(NodeType)"/>: also true for a write that
    /// returns rows, which the root node type alone cannot show (see <see cref="IsWriteReturningRows"/>).
    /// A host that chooses the entry point itself must use this form, or an INSERT, UPDATE or DELETE
    /// with a RETURNING list goes to the no-rows path and its rows reach no one.
    /// </summary>
    public static bool ReturnsRows(NodeAst ast) => ReturnsRows(ast.nodeType) || IsWriteReturningRows(ast);

    /// <summary>
    /// True for a statement that <c>CommandExecutor.ExecuteSQLQuery</c> runs: one that returns rows, or
    /// <c>SET TRANSACTION</c>, which returns none and which both entry points accept, so a client can send
    /// it to either. A transport refuses every other statement on its query endpoints before it opens a
    /// database, with an error that names the right endpoint.
    /// </summary>
    public static bool RunsOnQueryPath(NodeAst ast) =>
        ReturnsRows(ast) ||
        ast.nodeType is NodeType.SetTransaction or NodeType.SetTransactionLocking or NodeType.SetTransactionPriority;

    /// <summary>
    /// True for <c>BEGIN</c>, <c>COMMIT</c> and <c>ROLLBACK</c>. No SQL entry point runs them: each transport has
    /// calls of its own that begin and end a transaction.
    /// </summary>
    public static bool IsTransactionCommand(NodeType nodeType) =>
        nodeType is NodeType.Begin or NodeType.Commit or NodeType.Rollback;

    /// <summary>
    /// False for a statement that <c>CommandExecutor.ExecuteNonSQLQuery</c> does not run: a query or a
    /// transaction command. A transport refuses it on its non-query endpoints before it opens a database, with an
    /// error that names the right endpoint. A write with a RETURNING list passes, because its root node is the
    /// write.
    ///
    /// <para>The list holds the refused statements, so a new statement that is missing from it still reaches the
    /// dispatcher, which runs it or reports it as unknown.</para>
    /// </summary>
    public static bool RunsOnNonQueryPath(NodeType nodeType) => !ReturnsRows(nodeType) && !IsTransactionCommand(nodeType);

    /// <summary>
    /// False for a statement that <c>CommandExecutor.ExecuteDDLSQL</c> does not run. These are the ones that the
    /// non-query path does not run either (<see cref="RunsOnNonQueryPath"/>), and the statements of that path that
    /// change rows, call a procedure, evict a cache or set up a transaction. The rest of that path runs here too,
    /// also <c>CREATE TABLE … AS SELECT</c>, <c>REFRESH MATERIALIZED VIEW</c> and the server-level statements.
    /// </summary>
    public static bool RunsOnDdlPath(NodeType nodeType) =>
        RunsOnNonQueryPath(nodeType) &&
        nodeType is not (
            NodeType.Insert or NodeType.InsertSelect or NodeType.Update or NodeType.Delete or
            NodeType.Call or
            NodeType.EvictCache or NodeType.EvictCacheAll or
            NodeType.SetTransaction or NodeType.SetTransactionLocking or NodeType.SetTransactionPriority);

    /// <summary>
    /// True for an INSERT, UPDATE or DELETE with a RETURNING list. Both entry points accept it: the
    /// row-returning one answers with the rows, and the no-rows one answers with the count plus the
    /// rows. A transport that answers it on the row-returning path must begin a writable transaction
    /// rather than the read-only snapshot a query runs in, and must send no row before the commit.
    /// </summary>
    public static bool IsWriteReturningRows(NodeAst ast) => GetReturningList(ast) is not null;

    /// <summary>
    /// True for a root node type that can carry a RETURNING list. A transport that knows only the root
    /// type of a statement (a prepared statement, a batch frame) uses this to decide that a statement
    /// sent to a row-returning endpoint writes: a statement of these types reaches that endpoint only
    /// with a RETURNING list, because the endpoint refuses it without one (<see cref="RunsOnQueryPath"/>).
    /// </summary>
    public static bool CanReturnWrittenRows(NodeType nodeType) =>
        nodeType is NodeType.Insert or NodeType.InsertSelect or NodeType.Update or NodeType.Delete;

    /// <summary>
    /// True for a statement that a row-returning endpoint must run in a writable autocommit
    /// transaction instead of the read-only snapshot a query runs in: a write with a RETURNING list,
    /// a row-locking read (<c>SELECT … FOR UPDATE</c>), whose locks need a transaction identity to own
    /// them, and <c>EXPLAIN (ANALYZE)</c> of a row-locking read, which runs it and takes the same locks.
    /// As for a RETURNING list, no row may reach the client before that transaction commits.
    /// </summary>
    public static bool BeginsWritableTransaction(NodeAst ast) =>
        IsWriteReturningRows(ast) || TakesRowLocks(ast.nodeType);

    /// <summary>
    /// The root-type form of <see cref="BeginsWritableTransaction(NodeAst)"/>, for a transport that
    /// knows only the root type of a statement (a prepared statement, a batch frame). See
    /// <see cref="CanReturnWrittenRows"/> for why the root type is enough for a write.
    /// </summary>
    public static bool BeginsWritableTransaction(NodeType rootType) =>
        CanReturnWrittenRows(rootType) || TakesRowLocks(rootType);

    /// <summary>
    /// True for a read that takes row locks: <c>SELECT … FOR UPDATE</c> and <c>EXPLAIN (ANALYZE)</c> of
    /// it. Plain EXPLAIN of a locking read is not one: it plans the query and takes no lock.
    /// </summary>
    private static bool TakesRowLocks(NodeType rootType) =>
        rootType is NodeType.SelectForUpdate or NodeType.ExplainAnalyzeForUpdate;

    /// <summary>
    /// The RETURNING list of a write statement, or null when the statement is not a write or has no
    /// list. The slot differs by statement, so every reader goes through this method and never reads a
    /// slot itself: all four INSERT forms and DELETE put the list in <see cref="NodeAst.extendedTwo"/>,
    /// and UPDATE puts it in <see cref="NodeAst.extendedThree"/>, because its
    /// <see cref="NodeAst.extendedTwo"/> holds the LIMIT.
    /// </summary>
    public static NodeAst? GetReturningList(NodeAst ast) => ast.nodeType switch
    {
        NodeType.Insert or NodeType.InsertSelect or NodeType.Delete => ast.extendedTwo,
        NodeType.Update => ast.extendedThree,
        _ => null
    };

    /// <summary>
    /// True for statements that are valid without a context database — every database-scoped
    /// mutation above, plus the server-level queries, which resolve their own target (or none at
    /// all) rather than reading the current database's schema.
    /// </summary>
    public static bool AllowsEmptyContextDatabase(NodeType nodeType) =>
        IsDatabaseScopedMutation(nodeType) || IsServerLevelQuery(nodeType);
}
