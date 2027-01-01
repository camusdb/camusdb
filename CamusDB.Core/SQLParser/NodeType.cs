
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Core.SQLParser;

public enum NodeType
{
    Integer,
    Float,
    String,
    Bool,
    Null,

    /// <summary>
    /// An <c>X'4D5A'</c> hex-string literal, carrying its source token in <c>yytext</c>. Distinct
    /// from <see cref="String"/> because the type is recoverable from the literal itself: a bytes
    /// value written as a string would depend on String→Bytes coercion at the destination, which
    /// only works where a target column type is known.
    /// </summary>
    BytesLiteral,

    /// <summary>
    /// An <c>ARRAY[…]</c> literal. <c>leftAst</c> is the element list — an
    /// <see cref="ExprList"/> tree for two or more elements, the element node itself for exactly one,
    /// and <c>null</c> for the empty <c>ARRAY[]</c>, whose element type can only come from the target
    /// column.
    /// </summary>
    ArrayLiteral,
    ObjectIdLiteral,
    Identifier,
    IdentifierList,
    IdentifierWithOpts,
    Placeholder,
    ExprList,
    ExprEquals,
    ExprNotEquals,
    ExprLessThan,
    ExprGreaterThan,
    ExprGreaterEqualsThan,
    ExprLessEqualsThan,
    ExprBetween,
    ExprOr,
    ExprAnd,
    ExprNot,
    ExprAdd,
    ExprSub,
    ExprMult,
    ExprDiv,
    ExprAllFields,
    ExprFuncCall,
    ExprCast,
    ExprArgumentList,

    /// <summary>
    /// A <c>CASE … WHEN … THEN … [ELSE …] END</c> conditional expression. <c>leftAst</c> is the
    /// simple-CASE operand (compared for equality against each WHEN value) or <see langword="null"/>
    /// for a searched CASE; <c>rightAst</c> is the WHEN/THEN chain (a left-recursive
    /// <see cref="ExprCaseWhenList"/> of <see cref="ExprCaseWhen"/> clauses); <c>extendedOne</c> is
    /// the ELSE result, or <see langword="null"/> when omitted (no match then yields typed NULL).
    /// </summary>
    ExprCase,

    /// <summary>
    /// One <c>WHEN c THEN r</c> clause of an <see cref="ExprCase"/>: <c>leftAst</c> is the condition
    /// (searched CASE) or the comparison value (simple CASE); <c>rightAst</c> is the result expression.
    /// </summary>
    ExprCaseWhen,

    /// <summary>
    /// Left-recursive chain of <see cref="ExprCaseWhen"/> clauses that preserves WHEN order:
    /// <c>leftAst</c> is the chain of earlier clauses (another <see cref="ExprCaseWhenList"/> or the
    /// first <see cref="ExprCaseWhen"/>), <c>rightAst</c> is the clause appended at this position.
    /// The evaluator flattens it top-to-bottom so the first matching WHEN wins.
    /// </summary>
    ExprCaseWhenList,

    ExprAlias,
    ExprLike,
    ExprILike,
    ExprRegexMatch,
    ExprRegexMatchCi,
    ExprRegexNotMatch,
    ExprRegexNotMatchCi,
    ExprDefault,
    ExprIsNull,
    ExprIsNotNull,

    /// <summary>
    /// <c>x IS TRUE</c>. Unlike <c>x = TRUE</c> this never yields unknown: a NULL operand makes it
    /// FALSE. The two forms still select the same rows in a WHERE clause, because unknown and false
    /// are both non-matching there.
    /// </summary>
    ExprIsTrue,

    /// <summary>
    /// <c>x IS NOT TRUE</c> — the exact negation of <see cref="ExprIsTrue"/>, so it matches FALSE
    /// <em>and NULL</em>. It is therefore NOT equivalent to <c>x = FALSE</c> unless the operand is
    /// known to be non-nullable.
    /// </summary>
    ExprIsNotTrue,

    /// <summary><c>x IS FALSE</c>. NULL operand yields FALSE rather than unknown.</summary>
    ExprIsFalse,

    /// <summary>
    /// <c>x IS NOT FALSE</c> — matches TRUE <em>and NULL</em>, so it is not equivalent to
    /// <c>x = TRUE</c> unless the operand is known to be non-nullable.
    /// </summary>
    ExprIsNotFalse,
    ExprScalarSubquery,
    ExprInSubquery,
    ExprInMembership,
    ExprNotInSubquery,
    ExprNotInMembership,
    ExprExistsCorrelated,
    ExprExistsSubquery,
    Select,
    GroupBy,
    Having,
    TableReference,
    /// <summary>
    /// A query in <c>FROM</c>: <c>(SELECT …) [AS] alias [(c1, …)]</c>. <c>leftAst</c> = the query,
    /// <c>rightAst</c> = the alias identifier, <c>extendedOne</c> = the cache hint of an expanded view,
    /// <c>extendedTwo</c> = an expanded view's identity (an <see cref="Identifier"/>: <c>yytext</c> = the
    /// owner's id or null, <c>leftAst</c> = the owner's name or null, <c>rightAst</c> = the view, with
    /// <c>yytext</c> = its id and <c>leftAst</c> = its name), <c>extendedThree</c> = the column-alias list
    /// (an <see cref="IdentifierList"/> or one <see cref="Identifier"/>) or null, <c>extendedFour</c> =
    /// the <see cref="CteMaterialization"/> marker of a CTE that the statement computes once, or null.
    /// A rewrite that builds a new node must carry every slot.
    /// </summary>
    DerivedTableReference,
    CommaJoin,
    CommaJoinTableList,
    Join,
    Update,
    UpdateList,
    UpdateItem,
    Delete,
    /// <summary>
    /// <c>INSERT INTO t [(c1, …)] [OVERRIDING { SYSTEM | USER } VALUE] VALUES …</c>. <c>leftAst</c> is
    /// the target table, <c>rightAst</c> the optional target column list, <c>extendedOne</c> the
    /// <see cref="InsertBatchList"/>, <c>extendedTwo</c> the optional RETURNING list and
    /// <c>extendedThree</c> the optional <see cref="OnConflict"/> clause, which an <c>UPSERT INTO</c>
    /// statement always carries. <c>yytext</c> is <c>"system"</c> or <c>"user"</c> for an OVERRIDING
    /// clause and null without one; read it through <c>InsertOverridingClause.Of</c>.
    /// </summary>
    Insert,
    InsertBatchList,
    /// <summary>
    /// <c>INSERT INTO t [(c1, …)] SELECT …</c>. Shares the shape of <see cref="Insert"/> —
    /// <c>leftAst</c> is the target table, <c>rightAst</c> the optional target column list — but
    /// <c>extendedOne</c> holds the source <see cref="Select"/> statement instead of an
    /// <see cref="InsertBatchList"/>. The source's output columns are mapped onto the target
    /// columns <b>positionally</b>, so the two lists must have the same arity. An OVERRIDING clause is
    /// carried in <c>yytext</c>, and an ON CONFLICT clause in <c>extendedThree</c>, as for
    /// <see cref="Insert"/>.
    /// </summary>
    InsertSelect,
    Begin,
    Commit,
    Rollback,
    SetTransaction,
    /// <summary>
    /// <c>SET TRANSACTION LOCKING { PESSIMISTIC | OPTIMISTIC }</c>. Selects the Kahuna
    /// coordinator locking strategy for the current transaction. <c>yytext</c> carries the
    /// resolved enum name ("Pessimistic" or "Optimistic"). Must be issued before any data
    /// statement in the transaction, exactly like <see cref="SetTransaction"/>.
    /// </summary>
    SetTransactionLocking,
    /// <summary>
    /// <c>SET TRANSACTION PRIORITY { BACKGROUND | LOW | NORMAL | HIGH | CRITICAL }</c>. Selects the
    /// admission priority the node's gate uses to decide which queued transaction starts next.
    /// <c>yytext</c> carries the resolved enum name ("Background" … "Critical"). Must be issued
    /// before any data statement, exactly like <see cref="SetTransactionLocking"/> — the priority is
    /// consumed when the coordinator session opens and cannot be changed afterwards.
    /// </summary>
    SetTransactionPriority,
    SortAsc,
    SortDesc,
    CreateTable,
    CreateTableIfNotExists,
    /// <summary>Recover a dropped table's data under a new name by re-linking to its orphan id (<c>CREATE TABLE x RELINK TO '&lt;id&gt;'</c>).</summary>
    CreateTableRelink,
    /// <summary>
    /// <c>CREATE TABLE t AS SELECT … [WITH [NO] DATA]</c>. <c>leftAst</c> is the target table name,
    /// <c>rightAst</c> the source <see cref="Select"/> statement, and <c>yytext</c> is
    /// <c>"no data"</c> when the table is to be created empty (null or <c>"data"</c> otherwise).
    /// The column names and types are derived from the source query's output, so unlike
    /// <see cref="CreateTable"/> there is no column list to parse.
    /// </summary>
    CreateTableAsSelect,
    /// <summary><see cref="CreateTableAsSelect"/> with <c>IF NOT EXISTS</c>: an existing table makes
    /// the statement a no-op and the source query is never executed.</summary>
    CreateTableAsSelectIfNotExists,
    CreateTableItem,
    CreateTableItemList,
    CreateTableFieldConstraintList,
    CreateTableConstraintList,
    CreateTableConstraintPrimaryKey,
    CreateTableConstraintMultiIndex,
    CreateTableConstraintUniqueIndex,
    ConstraintNull,
    ConstraintNotNull,
    ConstraintPrimaryKey,
    ConstraintUnique,
    ConstraintDefault,
    /// <summary>
    /// Column-level <c>CHECK (condition)</c> constraint written inline on a column definition.
    /// <c>leftAst</c> = the condition expression. Desugared into a table-level
    /// <see cref="CreateTableConstraintCheck"/> at schema-build time.
    /// </summary>
    ConstraintCheck,
    /// <summary>
    /// Table-level <c>CHECK (condition)</c> constraint, optionally named via
    /// <c>CONSTRAINT name CHECK (condition)</c>. <c>leftAst</c> = condition; <c>yytext</c> = name
    /// (null when auto-naming is required).
    /// </summary>
    CreateTableConstraintCheck,
    /// <summary>
    /// <c>ALTER TABLE t ADD CONSTRAINT name CHECK (condition)</c>.
    /// <c>leftAst</c> = table name node; <c>rightAst</c> = condition; <c>yytext</c> = constraint name.
    /// </summary>
    AlterTableAddConstraintCheck,
    /// <summary>
    /// <c>ALTER TABLE t DROP CONSTRAINT name</c>.
    /// <c>leftAst</c> = table name node; <c>yytext</c> = constraint name.
    /// </summary>
    AlterTableDropConstraint,
    /// <summary>
    /// <c>ALTER TABLE t ALTER [COLUMN] c SET NOT NULL</c>.
    /// <c>leftAst</c> = table name node; <c>rightAst</c> = column name node.
    /// </summary>
    AlterTableSetNotNull,
    /// <summary>
    /// <c>ALTER TABLE t ALTER [COLUMN] c DROP NOT NULL</c>.
    /// <c>leftAst</c> = table name node; <c>rightAst</c> = column name node.
    /// </summary>
    AlterTableDropNotNull,
    /// <summary>
    /// <c>ALTER TABLE t SET (key = bool, ...)</c> — table storage-parameter settings.
    /// <c>leftAst</c> = table name node; <c>rightAst</c> = a chain of <see cref="UpdateList"/> /
    /// <see cref="UpdateItem"/> nodes, each item's <c>leftAst</c> the setting key and <c>rightAst</c>
    /// a <see cref="Bool"/> leaf. Currently the only recognized key is
    /// <c>sql_stats_automatic_collection_enabled</c> (per-table auto-analyze opt-out).
    /// </summary>
    AlterTableSetSetting,
    /// <summary>
    /// <c>ALTER TABLE t RESET (key, ...)</c> — removes storage parameters, restoring each to its
    /// engine default. The counterpart to <see cref="AlterTableSetSetting"/>, which can only ever add
    /// or overwrite: without a removal path a parameter set once could never be unset, only set to a
    /// value that happens to match the default. <c>RESET (ttl)</c> is the documented way to turn
    /// row-level TTL off entirely, and clears every <c>ttl_*</c> key at once.
    /// </summary>
    AlterTableResetSetting,
    /// <summary>
    /// Column-level <c>CONSTRAINT name NOT NULL</c> written inline on a column definition.
    /// <c>yytext</c> = the user-supplied constraint name.
    /// </summary>
    ConstraintNotNullNamed,
    /// <summary>
    /// Column-level <c>COMMENT '&lt;text&gt;'</c> written inline on a column definition in
    /// <c>CREATE TABLE</c> or <c>ALTER TABLE … ADD COLUMN</c>. <c>leftAst</c> = a
    /// <see cref="String"/> leaf whose <c>yytext</c> still carries the surrounding single quotes;
    /// the ticket creator strips them and un-doubles embedded quotes. There is no inline form for
    /// removing a comment — removal is <c>COMMENT ON … IS NULL</c>.
    /// </summary>
    ConstraintComment,
    DropTable,
    DropTableIfExists,
    AlterTableAddColumn,
    AlterTableDropColumn,
    AlterTableAddIndex,
    AlterTableAddIndexIfNotExists,
    AlterTableAddUniqueIndex,
    AlterTableAddUniqueIndexIfNotExists,
    AlterTableDropIndex,
    AlterTableAddPrimaryKey,
    AlterTableDropPrimaryKey,
    AlterTableRenameTo,
    AlterTableRenameColumn,
    AlterTableRenameIndex,
    IndexIdentifierList,
    IndexIdentifierAsc,
    IndexIdentifierDesc,
    TypeObjectId,
    TypeString,

    /// <summary>
    /// <c>string(N)</c> (also <c>varchar(N)</c> and <c>char(N)</c>), carrying <c>N</c> in <c>yytext</c>.
    /// The <c>ColumnType</c> is String, as for <see cref="TypeString"/>. In a column declaration the
    /// size is the column's maximum length in code points, and a longer write is refused. As a CAST
    /// target the size cuts the value to its first N code points.
    /// </summary>
    TypeStringSized,
    TypeInteger64,
    TypeFloat64,
    TypeBool,
    TypeFloat32,
    TypeBytes,
    TypeDate,
    TypeDateTime,
    TypeUuid,
    TypeArray,
    ShowColumns,
    ShowTables,
    ShowCreateTable,

    /// <summary>
    /// Marker leaf hung off <see cref="ShowCreateTable"/> when the statement carried
    /// <c>WITHOUT INDEXES</c>. It is never dispatched on as a statement; its presence alone is the
    /// flag, which keeps the one <c>SHOW CREATE TABLE</c> case and its authorization unchanged.
    /// </summary>
    WithoutIndexes,
    ShowDatabase,
    ShowDatabases,
    ShowBranches,
    ShowAncestors,
    /// <summary>List tables dropped-but-recoverable in the current database (<c>SHOW ORPHAN TABLES</c>).</summary>
    ShowOrphanTables,
    /// <summary>List root databases dropped-but-recoverable (<c>SHOW ORPHAN DATABASES</c>); resolved from the registry with no open database.</summary>
    ShowOrphanDatabases,
    CreateDatabase,
    CreateDatabaseIfNotExists,
    CreateDatabaseBranch,
    CreateDatabaseBranchIfNotExists,
    /// <summary>Recover a dropped root database's data under a new name by re-linking to its orphan id (<c>CREATE DATABASE x RELINK TO '&lt;id&gt;'</c>).</summary>
    CreateDatabaseRelink,
    DropDatabase,
    DropDatabaseIfExists,

    /// <summary>
    /// <c>RENAME DATABASE a TO b</c> or <c>ALTER DATABASE a RENAME TO b</c>, with an optional
    /// <c>WITH (ALIAS = true [, DEADLINE = '…'])</c>. <c>leftAst</c> = the old name; <c>rightAst</c> = the new name;
    /// <c>extendedOne</c> = the option list, or null.
    /// </summary>
    RenameDatabase,
    ShowIndexes,
    Explain,
    ExplainLogical,
    ExplainPhysical,
    ExplainAnalyze,
    AnalyzeTable,
    /// <summary>
    /// Cache hint extracted from a <c>{cache=name}</c> table-reference hint.
    /// Layout: <c>yytext</c> = cache name; <c>leftAst</c> = option list (ExprList of
    /// String/Integer option nodes) or single option node; null when no options.
    /// Option nodes: NodeType.String with yytext="strict"; NodeType.Integer with yytext=ttl_ms.
    /// </summary>
    CacheHint,
    /// <summary>
    /// <c>EVICT CACHE 'name'</c> — drop all entries in the named cache family for the current
    /// database. <c>yytext</c> holds the quoted cache name; the executor strips the surrounding
    /// quotes before calling <see cref="IQueryResultCache.InvalidateCacheName"/>.
    /// </summary>
    EvictCache,
    /// <summary>
    /// <c>EVICT CACHE ALL</c> — drop every result-cache entry for the current database.
    /// Calls <see cref="IQueryResultCache.InvalidateDatabase"/> with the database id.
    /// </summary>
    EvictCacheAll,
    /// <summary>
    /// <c>COMMENT ON TABLE t IS '&lt;text&gt;' | NULL</c>. <c>leftAst</c> = table name node;
    /// <c>rightAst</c> = a <see cref="String"/> leaf carrying the still-quoted literal, or
    /// <b>null</b> for <c>IS NULL</c>. That null-vs-empty-literal distinction is the whole
    /// encoding: <c>IS NULL</c> removes the comment, <c>IS ''</c> stores an empty string.
    /// </summary>
    CommentOnTable,
    /// <summary>
    /// <c>COMMENT ON COLUMN t.c IS '&lt;text&gt;' | NULL</c>. <c>leftAst</c> = a single
    /// <see cref="Identifier"/> whose <c>yytext</c> is the dotted <c>table.column</c> text (the
    /// grammar folds qualified names into one node); the ticket creator splits it and rejects the
    /// unqualified form. <c>rightAst</c> follows the same null-vs-literal encoding as
    /// <see cref="CommentOnTable"/>.
    /// </summary>
    CommentOnColumn,
    /// <summary>
    /// <c>COMMENT ON INDEX t.i IS '&lt;text&gt;' | NULL</c>. Indexes are per-table in CamusDB — there
    /// is no global index namespace to resolve a bare name against — so the table-qualified form is
    /// required. Node layout matches <see cref="CommentOnColumn"/>.
    /// </summary>
    CommentOnIndex,
    /// <summary>
    /// <c>COMMENT ON DATABASE d IS '&lt;text&gt;' | NULL</c>. <c>leftAst</c> = database name node;
    /// <c>rightAst</c> follows the null-vs-literal encoding of <see cref="CommentOnTable"/>. Handled
    /// before any database is opened — the comment lives on the cross-database registry entry, not in
    /// the per-database schema log.
    /// </summary>
    CommentOnDatabase,

    /// <summary>
    /// <c>CREATE USER u [IDENTIFIED [WITH plugin] BY secret]</c>. <c>leftAst</c> = user name node;
    /// <c>rightAst</c> = the password value (<see cref="String"/> or <see cref="Placeholder"/>), or
    /// null when no password clause was given (user cannot authenticate); <c>extendedOne</c> = the
    /// plugin identifier node, or null when <c>IDENTIFIED BY</c> defaulted it. Server-level: dispatched
    /// before any database is opened.
    /// </summary>
    CreateUser,

    /// <summary><c>CREATE USER IF NOT EXISTS …</c>. Node layout matches <see cref="CreateUser"/>; a
    /// pre-existing user is a no-op instead of an error.</summary>
    CreateUserIfNotExists,

    /// <summary>
    /// <c>ALTER USER u IDENTIFIED [WITH plugin] BY secret</c> — rotate the password. Node layout
    /// matches <see cref="CreateUser"/> except <c>rightAst</c> is always present (a password clause is
    /// required).
    /// </summary>
    AlterUser,

    /// <summary><c>DROP USER u</c>. <c>leftAst</c> = user name node. Removes the user and all its
    /// grants in one catalog transaction.</summary>
    DropUser,

    /// <summary><c>DROP USER IF EXISTS u</c>. Node layout matches <see cref="DropUser"/>; an unknown
    /// user is a no-op instead of an error.</summary>
    DropUserIfExists,

    /// <summary>
    /// <c>GRANT priv_list ON object TO user</c>. <c>leftAst</c> = a privilege-list chain
    /// (<see cref="GrantPrivilegeList"/> / <see cref="GrantPrivilege"/>); <c>rightAst</c> = user name
    /// node; <c>extendedOne</c> = the object identifier node (database name, or dotted <c>db.table</c>),
    /// null for global; <c>yytext</c> = the scope kind marker (<c>"global"</c> / <c>"database"</c> /
    /// <c>"table"</c>). Server-level.
    /// </summary>
    Grant,

    /// <summary><c>REVOKE priv_list ON object FROM user</c>. Node layout matches <see cref="Grant"/>.</summary>
    Revoke,

    /// <summary>Leaf carrying one privilege token in <c>yytext</c> (e.g. <c>"select"</c>,
    /// <c>"create table"</c>, <c>"all"</c>). Built by the privilege grammar rule.</summary>
    GrantPrivilege,

    /// <summary>Left-recursive cons node joining a privilege list: <c>leftAst</c> = the list so far,
    /// <c>rightAst</c> = the next <see cref="GrantPrivilege"/>.</summary>
    GrantPrivilegeList,

    /// <summary>
    /// <c>SHOW GRANTS [FOR user]</c>. <c>leftAst</c> = the target user name node, or null for the
    /// current authenticated principal. Server-level query — dispatched before any database is opened.
    /// </summary>
    ShowGrants,

    /// <summary>
    /// <c>SHOW ENGINE STATS [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, or null for
    /// no filter. Reports the local process's embedded Kommander/Kahuna metrics, so it is dispatched
    /// before any database is opened and never forwards to the leader.
    /// </summary>
    ShowEngineStats,

    /// <summary>
    /// <c>SHOW SLOW QUERIES [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, matched
    /// against the recorded SQL text, or null for no filter.
    ///
    /// <para>Reports the statements this node ran that reached the configured slow-query threshold,
    /// newest first, with the execution facts that explain each duration. Node-local and dispatched
    /// before any database is opened, for the same reason as <see cref="ShowEngineStats"/>: the log
    /// is this process's own memory of what it served, and answering from the leader would hide the
    /// node an operator is investigating.</para>
    ///
    /// <para>Superuser-gated, and held to a higher bar than the rest of the SHOW family: the rows
    /// carry other users' literal SQL text, which can contain predicate values from tables the
    /// caller holds no grant on.</para>
    /// </summary>
    ShowSlowQueries,

    /// <summary>
    /// <c>SHOW STATEMENT STATS [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, matched
    /// against each shape's sample SQL text, or null for no filter.
    ///
    /// <para>Reports this node's running totals per statement shape — the literal-free fingerprint of
    /// a <c>SELECT</c>, <c>INSERT</c>, <c>UPDATE</c> or <c>DELETE</c>. Node-local and dispatched before
    /// any database is opened, for the same reason as <see cref="ShowSlowQueries"/>, and
    /// superuser-gated for the same reason: the sample text carries other users' literals.</para>
    /// </summary>
    ShowStatementStats,

    /// <summary>
    /// <c>SHOW INDEX USAGE [FROM table]</c>. <c>leftAst</c> = the table name, or null for every table
    /// of the context database.
    ///
    /// <para>Reports this node's read and write counts for each index, including the indexes nothing
    /// has read, so an unused index is visible. Database-scoped (it lists the context database's
    /// indexes from its catalog) but node-local in its counts, and superuser-gated like
    /// <see cref="ShowEngineStats"/>: the counts describe the whole node's workload.</para>
    /// </summary>
    ShowIndexUsage,

    /// <summary>
    /// <c>SHOW VARIABLES [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, matched against
    /// the variable name, or null for no filter.
    ///
    /// <para>Reports the configuration this node resolved at startup, read from the options instance
    /// the engine was constructed with rather than from the configuration file — so what it shows is
    /// what the engine obeys, including values an environment variable or command-line flag overrode
    /// after the file was read. Node-local for the same reason as
    /// <see cref="ShowEngineStats"/>: nodes may legitimately be configured differently, and answering
    /// from the leader would be actively misleading while debugging one of them. Dispatched before any
    /// database is opened.</para>
    /// </summary>
    ShowVariables,

    /// <summary>
    /// <c>SET CLUSTER SETTING &lt;name&gt; = &lt;value&gt;</c>. <c>leftAst</c> = the setting-name
    /// identifier; <c>rightAst</c> = the value literal. Server-level mutation: it validates against
    /// the resulting configuration, replicates through the settings log (or applies locally in
    /// standalone mode), and opens no database and no transaction. Superuser-gated.
    /// </summary>
    SetClusterSetting,

    /// <summary>
    /// <c>RESET CLUSTER SETTING &lt;name&gt;</c>. <c>leftAst</c> = the setting-name identifier.
    /// Drops the cluster overlay entry so each node's local chain (file, environment, command line,
    /// built-in default) resolves the key again — deliberately not "write the built-in default",
    /// which would leave the cluster overriding every file with a value nobody chose.
    /// </summary>
    ResetClusterSetting,

    /// <summary>
    /// <c>SHOW CLUSTER SETTINGS [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, or
    /// null. Lists the overlay entries the cluster currently carries — name and value text — as
    /// distinct from <see cref="ShowVariables"/>, which reports this node's full effective
    /// configuration with the cluster layer already merged in. Dispatched before any database is
    /// opened. Superuser-gated like the other configuration surfaces.
    /// </summary>
    ShowClusterSettings,

    /// <summary>
    /// <c>CREATE VIEW name [(cols)] AS query [WITH [LOCAL|CASCADED] CHECK OPTION]</c>.
    /// <c>leftAst</c> = view name, <c>rightAst</c> = the body SELECT, <c>extendedOne</c> = the
    /// optional column-alias list, <c>yytext</c> = <c>"local"</c>/<c>"cascaded"</c> or null.
    /// </summary>
    CreateView,

    /// <summary>
    /// <c>CREATE OR REPLACE VIEW …</c>. Same node shape as <see cref="CreateView"/>. Kept a distinct
    /// node type because replacing is not the same operation as creating: it must additionally check
    /// that the new body keeps the existing column names, types and order (columns may only be
    /// appended), so a dependent view or a cached plan cannot silently change meaning.
    /// </summary>
    CreateOrReplaceView,

    /// <summary>
    /// <c>DROP VIEW name[, …] [CASCADE|RESTRICT]</c>. <c>leftAst</c> = one identifier or an
    /// <see cref="IdentifierList"/>, <c>yytext</c> = <c>"cascade"</c>/<c>"restrict"</c> or null
    /// (which means RESTRICT).
    /// </summary>
    DropView,

    /// <summary><c>DROP VIEW IF EXISTS …</c>. Same shape as <see cref="DropView"/>.</summary>
    DropViewIfExists,

    /// <summary><c>ALTER VIEW name RENAME TO newname</c>. Metadata-only.</summary>
    AlterViewRenameTo,

    /// <summary>
    /// <c>ALTER VIEW name OWNER TO user</c>. Changes which principal's privileges are used when the
    /// view's body reads its base relations, so it changes what every query through the view may
    /// read — not merely a bookkeeping field.
    /// </summary>
    AlterViewOwnerTo,

    /// <summary>
    /// <c>CREATE MATERIALIZED VIEW name [(cols)] AS query [WITH [NO] DATA]</c>.
    /// <c>leftAst</c> = name, <c>rightAst</c> = body SELECT, <c>extendedOne</c> = optional
    /// column-alias list, <c>yytext</c> = <c>"data"</c>/<c>"nodata"</c> (absent means WITH DATA).
    /// </summary>
    CreateMaterializedView,

    /// <summary><c>CREATE MATERIALIZED VIEW IF NOT EXISTS …</c>. Same shape.</summary>
    CreateMaterializedViewIfNotExists,

    /// <summary>
    /// <c>REFRESH MATERIALIZED VIEW [CONCURRENTLY] name [WITH [NO] DATA]</c>. <c>leftAst</c> = name;
    /// <c>yytext</c> is a comma-separated set of the modifiers actually written
    /// (<c>"concurrently"</c>, <c>"data"</c>, <c>"nodata"</c>). Not DDL — it writes rows — so it
    /// routes through the non-query path and reports a row count.
    /// </summary>
    RefreshMaterializedView,

    /// <summary><c>DROP MATERIALIZED VIEW name[, …] [CASCADE|RESTRICT]</c>.</summary>
    DropMaterializedView,

    /// <summary><c>DROP MATERIALIZED VIEW IF EXISTS …</c>.</summary>
    DropMaterializedViewIfExists,

    /// <summary><c>ALTER MATERIALIZED VIEW name RENAME TO newname</c>. Metadata-only.</summary>
    AlterMaterializedViewRenameTo,

    /// <summary><c>SHOW VIEWS [LIKE 'pattern']</c>. <c>leftAst</c> = LIKE pattern or null.</summary>
    ShowViews,

    /// <summary><c>SHOW MATERIALIZED VIEWS [LIKE 'pattern']</c>. <c>leftAst</c> = LIKE pattern or null.</summary>
    ShowMaterializedViews,

    /// <summary><c>SHOW CREATE VIEW name</c>. Prints the normalized stored definition.</summary>
    ShowCreateView,

    /// <summary><c>SHOW CREATE MATERIALIZED VIEW name</c>.</summary>
    ShowCreateMaterializedView,

    /// <summary>
    /// <c>SHOW STATISTICS FOR [TABLE] name</c>. <c>leftAst</c> = the table name node.
    ///
    /// <para>Reports the optimizer's advisory statistics for one table — row count, per-column
    /// min/max, histogram bucket counts, distinct-value counts and analyze staleness — as the
    /// answering node sees them. Table-scoped, so unlike <see cref="ShowEngineStats"/> it needs an
    /// open database and resolves its target through the normal table-open path.</para>
    ///
    /// <para>Node-local by nature: statistics are cached per node and a node's live counters include
    /// mutations it has not flushed yet, so two nodes may legitimately report different values for
    /// the same table.</para>
    /// </summary>
    ShowStatistics,

    /// <summary>
    /// <c>bytes(N)</c>, carrying <c>N</c> in <c>yytext</c>. The <c>ColumnType</c> is Bytes, as for
    /// <see cref="TypeBytes"/>. In a column declaration the size is the column's maximum length, and
    /// a longer write is refused. As a CAST target the size cuts the value to its first N bytes.
    ///
    /// <para>Declared here instead of beside <see cref="TypeStringSized"/> on purpose. Member
    /// ordinals cross the wire: <c>NodeAstWireCodec</c> serializes a shipped filter AST as
    /// <c>(int)nodeType</c>, and the query-fragment format version cannot detect a renumbering.
    /// Inserting a member mid-enum would silently change how a peer running the previous build
    /// reads every later node type. New members are appended.</para>
    /// </summary>
    TypeBytesSized,

    /// <summary>
    /// <c>TRUNCATE [TABLE] name</c>. <c>leftAst</c> = the table name node.
    ///
    /// <para>Empties a base table by replacing the physical key-space its rows live in, so the
    /// statement's synchronous cost does not grow with the row count. The relation keeps its
    /// identity, its name and all of its schema metadata; only the contents generation moves.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    TruncateTable,

    /// <summary>
    /// <c>SHOW RANGES FROM {TABLE|INDEX} target</c> and
    /// <c>SHOW RANGE FROM {TABLE|INDEX} target FOR ROW (values)</c>.
    /// <c>leftAst</c> = the relation name node; <c>rightAst</c> = the index name node, null for the
    /// row space; <c>extendedOne</c> = the FOR ROW value list, null for the all-spans form.
    ///
    /// <para>Reports how one relation's key space is divided into spans, which Raft partition owns
    /// each, and where this node believes their leaders are. The columns are placement, not data:
    /// the point is to let an operator see whether a table has split and whether its ranges are
    /// remote, which no other statement exposes — <c>SHOW ENGINE STATS</c> reports per-process
    /// meters and <c>EXPLAIN</c> reports the cost that placement produced, not the placement.</para>
    ///
    /// <para>Everything it reports is <b>node-local and advisory</b>. The range map is this node's
    /// applied view, so a lagging follower legitimately reports an older generation and a pre-split
    /// shape; the routing mode is node-local unreplicated state, so the same key space can read
    /// key-range here and hash on a node that never opened the relation; and the leader is a hint,
    /// where unknown is reported as null rather than as "no leader". None of it is a correctness
    /// gate, because execution always re-resolves through the Kahuna locator.</para>
    ///
    /// <para>The two FOR ROW forms differ in kind, not just in target. On an index the probe key is
    /// computed from the values alone, so it answers for a key that does not exist. On a table it
    /// cannot be: a row's KV key is built from the stored row id, not from the primary key, so the
    /// statement must read the primary index to find the row id first.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ShowRanges,

    /// <summary>
    /// <c>SHOW USERS [LIKE 'pattern']</c> — every account in the server-level authentication catalog.
    /// <c>leftAst</c> = the LIKE pattern node matched against the account name, or null for no filter.
    ///
    /// <para>The catalog belongs to no database, so the statement is dispatched before any database is
    /// opened. It is superuser-only: the output names every account on the server, and no per-database
    /// grant narrows it.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ShowUsers,

    /// <summary>
    /// <c>SHOW GRANTS FOR *</c> — every stored grant of every account. It carries no child node,
    /// because the <c>*</c> is the whole argument.
    ///
    /// <para>A separate type rather than a flag on <see cref="ShowGrants"/>, because the two are
    /// authorized differently: an account may read its own grants through that one, and this one is
    /// never anything but a superuser read.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ShowAllGrants,

    /// <summary>
    /// <c>FLUSH PRIVILEGES</c> — make an authorization change take effect now, instead of waiting for
    /// a cached authorization snapshot to expire.
    ///
    /// <para>It advances the durable authentication coherence generation, reloads this node's user and
    /// grant caches from storage, and drops this node's resolved-principal cache. It revokes nothing:
    /// a client whose grants did not change keeps working across it without logging in again.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    FlushPrivileges,

    /// <summary>
    /// <c>FLUSH SESSIONS</c> — delete every stored login session, so every client must log in again.
    ///
    /// <para>This is the blunt instrument, for staleness that <see cref="FlushPrivileges"/> cannot
    /// reach because something outside this server holds it. It is deliberately not a side effect of
    /// that statement: an operator who wants one grant to apply does not want a whole fleet logged
    /// out.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    FlushSessions,

    /// <summary>
    /// Inline <c>STORAGE PLAIN | MAIN | EXTERNAL | EXTENDED</c> on a column definition. The strategy
    /// name is carried verbatim in <c>yytext</c>; <c>STORAGE</c> is matched as an identifier so it
    /// stays usable as a table or column name.
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ConstraintStorage,

    /// <summary>
    /// <c>ALTER TABLE t ALTER [COLUMN] c SET STORAGE strategy</c>. <c>leftAst</c> is the table,
    /// <c>rightAst</c> the column, and <c>yytext</c> the strategy name.
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>.</para>
    /// </summary>
    AlterTableSetColumnStorage,

    /// <summary>
    /// <c>ALTER TABLE t REWRITE STORAGE [INLINE]</c>: convert stored rows to the table's current
    /// storage rules, or, with <c>INLINE</c>, back to fully inline and uncompressed form. <c>leftAst</c>
    /// is the table; <c>yytext</c> is <c>"inline"</c> for the reverse form and null otherwise.
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>.</para>
    /// </summary>
    AlterTableRewriteStorage,

    /// <summary>
    /// An array subscript, <c>value[index]</c>. <c>leftAst</c> is the array expression and
    /// <c>rightAst</c> the index expression. The index counts from 1, as in PostgreSQL. An index
    /// outside the array, a NULL index, or a NULL array gives NULL, not an error; a non-array
    /// operand or a non-integer index is an error.
    ///
    /// <para>Visitors treat it as an ordinary binary node: both children are expressions that can
    /// reference columns, so a walker that skips it would miss a column the index or the array
    /// reads.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>.</para>
    /// </summary>
    ExprSubscript,

    /// <summary>
    /// Unary minus over an expression, <c>-x</c>. <c>leftAst</c> is the operand; <c>rightAst</c> is
    /// always null. A minus sign written directly before a numeric literal never builds this node: the
    /// lexer reads <c>-5</c> as one literal token, and the grammar folds <c>- 5</c> into the same
    /// literal, so a negative constant stays a constant that the planner can use as an index bound.
    /// A NULL operand gives NULL; a non-numeric operand is a type error.
    ///
    /// <para>Visitors treat it like <see cref="ExprNot"/>: a unary node whose only child is an
    /// expression that can reference columns or aggregates.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>.</para>
    /// </summary>
    ExprNegate,

    /// <summary>
    /// A quantified comparison whose operator is not a membership test: <c>x &lt; ANY (…)</c>,
    /// <c>x &gt;= ALL (…)</c>, <c>x = ALL (…)</c>, <c>x &lt;&gt; ANY (…)</c> and the rest.
    /// <c>leftAst</c> is the left operand. <c>rightAst</c> is the right operand: an expression that
    /// gives an array, or an <see cref="ExprScalarSubquery"/> that a rewrite step replaces with an
    /// <see cref="ExprValueSet"/> before evaluation. <c>extendedOne</c> is a childless node whose own
    /// type is the comparison operator, and <c>yytext</c> is the quantifier word, <c>ANY</c>,
    /// <c>SOME</c> or <c>ALL</c>.
    ///
    /// <para>The three membership forms (<c>= ANY</c>, <c>= SOME</c>, <c>&lt;&gt; ALL</c>) never build
    /// this node. The parser turns each one into the <c>IN</c>, <c>NOT IN</c> or
    /// <c>array_contains</c> node it is equal to, so their NULL rules cannot drift; see
    /// <c>QuantifiedComparison</c>.</para>
    ///
    /// <para>Visitors treat it as a binary node: both operands are expressions that can reference
    /// columns. <c>extendedOne</c> carries no column reference, so a visitor may skip it.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ExprQuantifiedComparison,

    /// <summary>
    /// The values a subquery returned, held for an ordered quantified comparison. A rewrite step
    /// builds this node and puts it in the <c>rightAst</c> of an
    /// <see cref="ExprQuantifiedComparison"/>, in place of the <see cref="ExprScalarSubquery"/> the
    /// parser put there. <c>leftAst</c> is the <see cref="ExprList"/> chain of the values, or null
    /// when the subquery returned no row.
    ///
    /// <para>This is a set of candidate values, not an array. An array has one element type, and a
    /// subquery can return values of more than one type — a column that is Integer64 in one row and
    /// Float64 in another, for example. The comparison of one pair applies its own rule to a mixed
    /// numeric pair, so the set must not force the values into one type first.</para>
    ///
    /// <para>Every element is a literal. A rewrite step builds the node from values it already read,
    /// so no element reads a row column or a bind placeholder. The value of the set is therefore the
    /// same for every row, and <c>QuantifiedComparisonEvaluator</c> evaluates the elements once and
    /// keeps them.</para>
    ///
    /// <para>The node is never the operand of another expression, so no evaluator gives it a value of
    /// its own. Visitors treat it as a list holder: walk <c>leftAst</c>, exactly as for
    /// <see cref="ArrayLiteral"/>.</para>
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    ExprValueSet,

    /// <summary>
    /// <c>CREATE SEQUENCE &lt;name&gt; [options]</c>. <c>leftAst</c> is the name; <c>rightAst</c> is
    /// the flat option word chain, or null when no options were written.
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>: member
    /// ordinals cross the wire, so no member may be inserted mid-enum.</para>
    /// </summary>
    CreateSequence,

    /// <summary><c>CREATE SEQUENCE IF NOT EXISTS</c>; the same children as <see cref="CreateSequence"/>.</summary>
    CreateSequenceIfNotExists,

    /// <summary><c>DROP SEQUENCE &lt;name&gt;</c>. <c>leftAst</c> is the name.</summary>
    DropSequence,

    /// <summary><c>DROP SEQUENCE IF EXISTS &lt;name&gt;</c>. <c>leftAst</c> is the name.</summary>
    DropSequenceIfExists,

    /// <summary>
    /// <c>ALTER SEQUENCE &lt;name&gt; &lt;options&gt;</c>. <c>leftAst</c> is the name;
    /// <c>rightAst</c> is the option word chain, which this form always has.
    /// </summary>
    AlterSequence,

    /// <summary><c>ALTER SEQUENCE &lt;name&gt; RENAME TO &lt;name&gt;</c>. Metadata-only.</summary>
    AlterSequenceRenameTo,

    /// <summary>
    /// One link of a sequence option chain: <c>leftAst</c> is everything read so far and
    /// <c>rightAst</c> is the word or number just read. Left-deep, like every other list the
    /// grammar builds.
    /// </summary>
    SequenceOptionList,

    /// <summary>
    /// One word of a sequence option list, its text in <c>yytext</c> and no children. A number in
    /// that position builds an <see cref="Integer"/> node instead, so the validator can tell a value
    /// from a keyword without re-lexing.
    /// </summary>
    SequenceOptionWord,

    /// <summary><c>SHOW SEQUENCES [LIKE '&lt;pattern&gt;']</c>. <c>leftAst</c> is the pattern, or null.</summary>
    ShowSequences,

    /// <summary><c>SHOW CREATE SEQUENCE &lt;name&gt;</c>. <c>leftAst</c> is the name.</summary>
    ShowCreateSequence,

    /// <summary><c>COMMENT ON SEQUENCE &lt;name&gt; IS &lt;value&gt;</c>. A null <c>rightAst</c> removes the comment.</summary>
    CommentOnSequence,

    /// <summary>
    /// The column constraint written as <c>GENERATED ALWAYS AS IDENTITY</c>: the column draws from
    /// a sequence created and owned for it, and a user-supplied value is refused.
    /// </summary>
    ConstraintIdentityAlways,

    /// <summary>
    /// The column constraint written as <c>GENERATED BY DEFAULT AS IDENTITY</c>, and what
    /// <c>SERIAL</c> desugars to: the column draws from a sequence created and owned for it, but a
    /// user-supplied value is accepted and used.
    /// </summary>
    ConstraintIdentityByDefault,

    /// <summary>
    /// A column-level <c>[CONSTRAINT name] REFERENCES table [(column)]</c>. <c>leftAst</c> is the
    /// referenced table, <c>rightAst</c> the referenced column list or null for the primary key, and
    /// <c>yytext</c> the constraint name or null. Its clauses follow as separate
    /// <see cref="ForeignKeyOption"/> constraints on the same column.
    /// </summary>
    ConstraintForeignKey,

    /// <summary>
    /// A table-level <c>[CONSTRAINT name] FOREIGN KEY (columns) REFERENCES table [(columns)]</c>.
    /// <c>leftAst</c> is the referencing column list, <c>rightAst</c> the referenced table,
    /// <c>extendedOne</c> the referenced column list or null for the primary key, <c>extendedTwo</c>
    /// the clauses or null, and <c>yytext</c> the constraint name or null.
    /// </summary>
    CreateTableConstraintForeignKey,

    /// <summary>
    /// <c>ALTER TABLE t ADD [CONSTRAINT name] FOREIGN KEY …</c>. <c>leftAst</c> is the table and
    /// <c>rightAst</c> a <see cref="CreateTableConstraintForeignKey"/> node that carries the name.
    /// </summary>
    AlterTableAddConstraintForeignKey,

    /// <summary>
    /// One foreign-key clause. <c>yytext</c> is <c>kind:value</c>: <c>on_delete</c> or <c>on_update</c>
    /// with <c>no_action</c>, <c>restrict</c>, <c>cascade</c>, <c>set_null</c> or <c>set_default</c>;
    /// <c>match</c> with <c>simple</c>, <c>full</c> or <c>partial</c>; <c>deferrable</c> with
    /// <c>true</c> or <c>false</c>; <c>initially</c> with <c>deferred</c> or <c>immediate</c>.
    /// </summary>
    ForeignKeyOption,

    /// <summary>A list of <see cref="ForeignKeyOption"/> nodes in <c>leftAst</c> and <c>rightAst</c>, in source order.</summary>
    ForeignKeyOptionList,

    /// <summary>
    /// The <c>NUMERIC</c> (alias <c>DECIMAL</c>) column or cast type: fixed precision 38 and scale 9, as
    /// Spanner. It has no parameterized form; the grammar refuses <c>NUMERIC(P,S)</c>. Appended here, not
    /// beside the other type nodes, because <see cref="NodeAstWireCodec"/> sends the numeric value of a
    /// node type between nodes, and a value in the middle would shift every later member.
    /// </summary>
    TypeNumeric,

    /// <summary>
    /// <c>SHOW QUERIES [LIKE 'pattern']</c>. <c>leftAst</c> = the LIKE pattern node, matched against
    /// the statement text, or null for no filter.
    ///
    /// <para>Lists the statements that run on this node now. Node-local and dispatched before any
    /// database is opened. Each user sees only their own statements unless they are a superuser,
    /// because a row carries the literal SQL text. The members from here to
    /// <see cref="CancelQuery"/> are appended at the end for the reason <see cref="TypeNumeric"/>
    /// gives.</para>
    /// </summary>
    ShowQueries,

    /// <summary>
    /// <c>SHOW CLUSTER QUERIES [LIKE 'pattern']</c>: <see cref="ShowQueries"/> gathered from every
    /// cluster member. A member that does not answer gives one row with its error.
    /// </summary>
    ShowClusterQueries,

    /// <summary>
    /// <c>SHOW CONNECTIONS</c>. Lists the client connections this node holds open now, with the
    /// number of statements each one runs.
    /// </summary>
    ShowConnections,

    /// <summary>
    /// <c>SHOW CLUSTER CONNECTIONS</c>: <see cref="ShowConnections"/> gathered from every cluster
    /// member.
    /// </summary>
    ShowClusterConnections,

    /// <summary>
    /// <c>CANCEL QUERY 'id'</c>. <c>leftAst</c> = the string node that holds the query id. Cancels a
    /// running read on whichever member owns the id. Server-level: it opens no database and no
    /// transaction, and returns no rows.
    /// </summary>
    CancelQuery,

    /// <summary>
    /// <c>a || b</c>: concatenation, as in PostgreSQL. String with string gives a string, bytes with
    /// bytes gives bytes, and a string with any other scalar converts that scalar through the shared
    /// text form and gives a string. A NULL operand gives NULL, which is the difference from
    /// <c>concat()</c>, which skips NULL. An array operand is an error. The members from here to
    /// <see cref="ExprShiftRight"/> are appended at the end for the reason <see cref="TypeNumeric"/>
    /// gives.
    /// </summary>
    ExprConcat,

    /// <summary><c>a &amp; b</c>: bitwise AND of two Integer64 values or two byte strings of equal length.</summary>
    ExprBitAnd,

    /// <summary><c>a | b</c>: bitwise OR of two Integer64 values or two byte strings of equal length.</summary>
    ExprBitOr,

    /// <summary>
    /// <c>a # b</c>: bitwise XOR of two Integer64 values or two byte strings of equal length. The
    /// spelling is PostgreSQL's; <c>^</c> is not an operator.
    /// </summary>
    ExprBitXor,

    /// <summary>
    /// Prefix <c>~a</c>: bitwise NOT of an Integer64 value or a byte string. <c>leftAst</c> = the
    /// operand. The lexer gives prefix and binary <c>~</c> the same token; only binary <c>~</c> is
    /// <see cref="ExprRegexMatch"/>.
    /// </summary>
    ExprBitNot,

    /// <summary>
    /// <c>a &lt;&lt; n</c>: Integer64 shift left. Only the low six bits of the count are used, so the
    /// count is taken modulo 64, which is what PostgreSQL gives on x86-64 and ARM64.
    /// </summary>
    ExprShiftLeft,

    /// <summary>
    /// <c>a &gt;&gt; n</c>: arithmetic (sign-extending) Integer64 shift right, with the count rule of
    /// <see cref="ExprShiftLeft"/>.
    /// </summary>
    ExprShiftRight,

    /// <summary>
    /// <c>SHOW TABLES FROM|IN db [LIKE 'pattern']</c>: the tables of a named database, whatever the
    /// context database is. <c>leftAst</c> = the pattern, or null; <c>rightAst</c> = the database
    /// identifier.
    ///
    /// <para>A separate member, not a slot on <see cref="ShowTables"/>, because every transport and
    /// classifier routes a statement by its root type only. This form is a server-level query
    /// (<see cref="StatementScope.IsServerLevelQuery"/>): it needs no context database and no
    /// transaction, and a flag inside the tree would be invisible to those checks. Appended at the
    /// end because <see cref="NodeAstWireCodec"/> sends the member's number between nodes.</para>
    /// </summary>
    ShowTablesFrom,

    /// <summary>
    /// A function call used as a relation in <c>FROM</c>: <c>generate_series(1, 10) AS i</c>.
    /// <c>leftAst</c> = the function name identifier, <c>rightAst</c> = the argument list (null when
    /// empty), <c>extendedOne</c> = the alias identifier or null, <c>extendedTwo</c> = the column-alias
    /// list of <c>AS t(n)</c> or null. Appended at the end because <see cref="NodeAstWireCodec"/>
    /// sends the member's number between nodes.
    /// </summary>
    TableFunctionReference,

    /// <summary>
    /// <c>SHOW EXTENSIONS</c>: one row per C# extension assembly this node loaded at startup. A
    /// server-level query: node-local (each node deploys its own files), superuser-only, and answered
    /// before any database is opened. Appended at the end because <see cref="NodeAstWireCodec"/>
    /// sends the member's number between nodes.
    /// </summary>
    ShowExtensions,

    /// <summary>
    /// <c>CREATE TRIGGER name ON table {BEFORE|AFTER} events EXTERNAL NAME 'Type'</c>.
    /// <c>leftAst</c> = the trigger name identifier, <c>rightAst</c> = the table identifier,
    /// <c>extendedOne.yytext</c> = the comma-joined events ("insert,update"), <c>extendedTwo</c> =
    /// the EXTERNAL NAME string literal, <c>yytext</c> = "before" or "after". Schema DDL that
    /// replicates through the schema log.
    /// </summary>
    CreateTrigger,

    /// <summary>
    /// <c>DROP TRIGGER name ON table</c>. <c>leftAst</c> = the trigger name identifier,
    /// <c>rightAst</c> = the table identifier.
    /// </summary>
    DropTrigger,

    /// <summary>
    /// <c>CALL procedure(args)</c>: runs a C# extension procedure inside the statement's transaction.
    /// <c>leftAst</c> = the procedure name identifier, <c>rightAst</c> = the argument expression or
    /// <see cref="ExprArgumentList"/>, null for no arguments. A database-scoped, non-query statement.
    /// </summary>
    Call,

    /// <summary>
    /// <c>CREATE EXTENSION [IF NOT EXISTS] name [VERSION 'v']</c>: installs a C# extension in the current
    /// database. <c>leftAst</c> = the extension name identifier, <c>rightAst</c> = the version string
    /// literal (still quoted), or null for the highest version the node loads, <c>yytext</c> = "if not
    /// exists" for that form. Schema DDL that replicates through the schema log.
    /// </summary>
    CreateExtension,

    /// <summary>
    /// <c>ALTER EXTENSION name UPDATE [TO 'v']</c>: moves an installed extension to another loaded
    /// version. <c>leftAst</c> = the extension name, <c>rightAst</c> = the target version literal, or
    /// null for the highest version the node loads.
    /// </summary>
    AlterExtensionUpdate,

    /// <summary>
    /// <c>DROP EXTENSION [IF EXISTS] name</c>. <c>leftAst</c> = the extension name identifier,
    /// <c>yytext</c> = "if exists" for that form.
    /// </summary>
    DropExtension,

    /// <summary>
    /// <c>q1 UNION [ALL] q2</c>, <c>q1 INTERSECT [ALL] q2</c> or <c>q1 EXCEPT [ALL] q2</c>.
    /// <c>leftAst</c> and <c>rightAst</c> are the two operands, and each one is always a
    /// <see cref="Select"/>: an operand that is itself a set operation is wrapped as below.
    /// <c>yytext</c> is the operator, upper case, with <c>" ALL"</c> appended for the ALL form (see
    /// <c>SetOperationAst</c>).
    ///
    /// <para><b>Never a statement root.</b> The parser always puts this node in the FROM slot of a
    /// plain <see cref="Select"/> of <c>*</c>, and that Select carries the ORDER BY, LIMIT and OFFSET
    /// of the combined result. Every consumer that checks for a Select, reads the Select slots, or
    /// walks a FROM clause therefore keeps working: to it, a set operation is one more relation in
    /// FROM, the same way a derived table is.</para>
    ///
    /// <para>Appended at the end of the enum on purpose: the AST wire codec sends a node type by its
    /// ordinal, so a member inserted earlier would renumber every member after it.</para>
    /// </summary>
    SetOperationReference,

    /// <summary>
    /// The <c>ON CONFLICT</c> clause of an <see cref="Insert"/> or <see cref="InsertSelect"/>, in its
    /// <c>extendedThree</c> slot. <c>yytext</c> is the action: <c>"nothing"</c> (DO NOTHING),
    /// <c>"update"</c> (DO UPDATE) or <c>"upsert"</c> (an <c>UPSERT INTO</c> statement, which has no
    /// written clause). <c>leftAst</c> is the conflict target: the column list (an
    /// <see cref="IdentifierList"/> or one <see cref="Identifier"/>), an
    /// <see cref="OnConflictConstraint"/> node, or null for none. <c>rightAst</c> is the DO UPDATE SET
    /// list (<see cref="UpdateList"/> or one <see cref="UpdateItem"/>) and <c>extendedOne</c> its WHERE
    /// condition; both are null for the other actions.
    ///
    /// <para>Appended at the end of the enum, because the AST wire codec sends a node type by its
    /// ordinal.</para>
    /// </summary>
    OnConflict,

    /// <summary>
    /// The <c>ON CONSTRAINT name</c> target of an <see cref="OnConflict"/> clause. <c>yytext</c> is the
    /// constraint name; <c>leftAst</c> is its identifier node.
    /// </summary>
    OnConflictConstraint,

    /// <summary>
    /// A row-locking read, <c>SELECT … FOR UPDATE [OF t] [NOWAIT | SKIP LOCKED]</c>. Only ever a
    /// statement root: <c>leftAst</c> is the plain <see cref="Select"/> and <c>rightAst</c> the
    /// <see cref="LockingClause"/>. Besides the statement root, the parser accepts it only as the query
    /// of an EXPLAIN form, so a subquery, a view body, CTAS and INSERT … SELECT never carry it (see
    /// <c>RowLockingAst</c>).
    ///
    /// <para>It reads like a SELECT and locks like an UPDATE: each returned row holds the same exclusive
    /// row-key lock that an UPDATE of the row takes, until the transaction ends. A transport must
    /// therefore begin a writable transaction for it, not the read-only snapshot of a query.</para>
    ///
    /// <para>Appended at the end of the enum, because the AST wire codec sends a node type by its
    /// ordinal.</para>
    /// </summary>
    SelectForUpdate,

    /// <summary>
    /// The locking clause of a <see cref="SelectForUpdate"/>. <c>yytext</c> is the wait policy:
    /// <c>"wait"</c> (no option), <c>"nowait"</c> or <c>"skip locked"</c>. <c>leftAst</c> is the
    /// identifier that <c>OF</c> names, or null.
    /// </summary>
    LockingClause,

    /// <summary>
    /// <c>EXPLAIN (ANALYZE) SELECT … FOR UPDATE</c>. <c>leftAst</c> is the <see cref="SelectForUpdate"/>.
    /// It is its own root type, not an <see cref="ExplainAnalyze"/>, because ANALYZE runs the query and
    /// takes real row locks: a transport that knows only the root type of a statement (a batch frame,
    /// the REST endpoints) must begin a writable transaction for it. Plain EXPLAIN of a locking read
    /// stays an <see cref="Explain"/>: it takes no lock.
    /// </summary>
    ExplainAnalyzeForUpdate,

    /// <summary>
    /// A window function call, <c>fn(args) OVER (…)</c>. <c>leftAst</c> is the
    /// <see cref="ExprFuncCall"/> node, so the function name is looked up the same way as for a plain
    /// call; <c>rightAst</c> is the <see cref="WindowSpec"/>, never null (an empty one for
    /// <c>OVER ()</c>).
    ///
    /// <para>The node lives only between the parser and the query creator: <c>WindowQueryRewriter</c>
    /// replaces every one in a SELECT list and ORDER BY with a reference to the cell the window
    /// operator fills, so no operator below the creator evaluates it. Reaching a per-row evaluator
    /// means the call sits somewhere a window is not allowed, and that evaluator refuses it.</para>
    ///
    /// <para>Appended at the end of the enum, because the AST wire codec sends a node type by its
    /// ordinal.</para>
    /// </summary>
    ExprWindowCall,

    /// <summary>
    /// The specification inside <c>OVER (…)</c>. <c>leftAst</c> is the PARTITION BY list (one
    /// expression or an <see cref="ExprList"/> chain), <c>rightAst</c> the ORDER BY list (the same
    /// shape as a SELECT's ORDER BY: <see cref="IdentifierList"/> of items, each an expression or a
    /// <see cref="SortAsc"/> / <see cref="SortDesc"/>), and <c>extendedOne</c> the
    /// <see cref="WindowFrame"/>. Each slot is null when its clause is absent.
    /// </summary>
    WindowSpec,

    /// <summary>
    /// The frame clause of a window. <c>yytext</c> is the unit, <c>"rows"</c> or <c>"range"</c>;
    /// <c>leftAst</c> is the start <see cref="WindowFrameBound"/> and <c>rightAst</c> the end bound,
    /// or null for the one-bound form, whose end is the current row.
    /// </summary>
    WindowFrame,

    /// <summary>
    /// One bound of a <see cref="WindowFrame"/>. <c>yytext</c> is one of <c>"unbounded preceding"</c>,
    /// <c>"preceding"</c>, <c>"current row"</c>, <c>"following"</c> and <c>"unbounded following"</c>;
    /// <c>leftAst</c> is the offset (an integer literal or a placeholder) of the two offset forms.
    /// </summary>
    WindowFrameBound,

    /// <summary>
    /// <c>DROP INDEX IF EXISTS</c> in any of its three forms (<c>… ON t</c>, <c>t.i</c>,
    /// <c>ALTER TABLE t DROP INDEX IF EXISTS i</c>). Same shape as <see cref="AlterTableDropIndex"/>:
    /// <c>leftAst</c> = table, <c>rightAst</c> = index. A missing index or table is a no-op.
    ///
    /// <para>Appended at the end for the reason given on <see cref="TypeBytesSized"/>.</para>
    /// </summary>
    AlterTableDropIndexIfExists,

    /// <summary>
    /// The <c>jsonb</c> column type (<c>json</c> is an alias). Both words are plain identifiers in
    /// the lexer, so they stay usable as names; the parser turns them into this node where a type
    /// belongs. Appended at the end for the reason given on <see cref="TypeBytesSized"/>.
    /// </summary>
    TypeJsonb,

    /// <summary>
    /// The <c>SMALLINT</c> type: 16 bits, stored as int64 with a declared range (see
    /// <see cref="CamusDB.Core.CommandsExecutor.Models.IntegerWidth"/>). Appended at the end for the
    /// reason given on <see cref="TypeBytesSized"/>.
    /// </summary>
    TypeInteger16,

    /// <summary>
    /// The <c>INT</c> and <c>INTEGER</c> type: 32 bits, stored as int64 with a declared range (see
    /// <see cref="CamusDB.Core.CommandsExecutor.Models.IntegerWidth"/>). Appended at the end for the
    /// reason given on <see cref="TypeBytesSized"/>.
    /// </summary>
    TypeInteger32,

    /// <summary>
    /// <c>CREATE FUNCTION name(params) RETURNS type [null rule] LANGUAGE csharp AS $$ body $$</c>: adds
    /// an inline SQL function to the current database. <c>leftAst</c> = the function name identifier,
    /// <c>rightAst</c> = the parameters (a <see cref="FunctionParameter"/>, a
    /// <see cref="FunctionParameterList"/>, or null for none), <c>extendedOne</c> = the result type
    /// node, <c>extendedTwo</c> = a <see cref="FunctionBody"/> node, <c>extendedThree</c> = an
    /// identifier node with the language name, <c>yytext</c> = "called" for
    /// <c>CALLED ON NULL INPUT</c> and null for the default, <c>RETURNS NULL ON NULL INPUT</c>. Schema
    /// DDL that replicates through the schema log. Appended at the end for the reason given on
    /// <see cref="TypeBytesSized"/>, as are the node types after it.
    /// </summary>
    CreateFunction,

    /// <summary><c>CREATE OR REPLACE FUNCTION ...</c>. The same slots as <see cref="CreateFunction"/>.</summary>
    CreateOrReplaceFunction,

    /// <summary>
    /// <c>DROP FUNCTION [IF EXISTS] name</c>. <c>leftAst</c> = the function name identifier,
    /// <c>yytext</c> = "if exists" for that form.
    /// </summary>
    DropFunction,

    /// <summary>
    /// <c>ALTER FUNCTION name OWNER TO user</c>. <c>leftAst</c> = the function name identifier,
    /// <c>rightAst</c> = the new owner's name.
    /// </summary>
    AlterFunctionOwnerTo,

    /// <summary><c>SHOW FUNCTIONS</c>: the inline functions of the current database, with their state on this node.</summary>
    ShowFunctions,

    /// <summary><c>SHOW CREATE FUNCTION name</c>. <c>leftAst</c> = the function name identifier.</summary>
    ShowCreateFunction,

    /// <summary>One parameter of <c>CREATE FUNCTION</c>. <c>leftAst</c> = the name identifier, <c>rightAst</c> = the type node.</summary>
    FunctionParameter,

    /// <summary>Two or more parameters of <c>CREATE FUNCTION</c>, left-deep: <c>leftAst</c> = the parameters before, <c>rightAst</c> = the last one.</summary>
    FunctionParameterList,

    /// <summary>
    /// The body of <c>CREATE FUNCTION</c>. <c>yytext</c> = the text between the dollar quotes, exactly
    /// as written. It is not a string literal: nothing in it is escaped or unescaped.
    /// </summary>
    FunctionBody,

    /// <summary>
    /// <c>SHOW TRIGGERS [ON table]</c>: the row triggers of the current database, both forms.
    /// <c>leftAst</c> = the table identifier, or null for every table.
    /// </summary>
    ShowTriggers,

    /// <summary>
    /// <c>SHOW CREATE TRIGGER name ON table</c>. <c>leftAst</c> = the trigger name identifier,
    /// <c>rightAst</c> = the table identifier.
    /// </summary>
    ShowCreateTrigger,

    /// <summary>
    /// <c>WITH a AS (…), b AS (…) statement</c>, before <see cref="SQLParser.CommonTableExpressions"/>
    /// expands it. <c>leftAst</c> = the definitions (a <see cref="CommonTableExpressionList"/> or one
    /// <see cref="CommonTableExpression"/>), <c>rightAst</c> = the statement. No tree that leaves the
    /// parser holds this node: the parser replaces each one by its statement, with every CTE
    /// reference written out as a derived table.
    /// </summary>
    With,

    /// <summary>
    /// One definition of a <see cref="With"/> list: <c>name [(c1, …)] AS [[NOT] MATERIALIZED] (query)</c>.
    /// <c>leftAst</c> = the name identifier, <c>rightAst</c> = the query, <c>extendedOne</c> = the
    /// column-alias list or null, <c>yytext</c> = <c>"materialized"</c>, <c>"not materialized"</c> or null.
    /// </summary>
    CommonTableExpression,

    /// <summary>Two or more definitions of a <see cref="With"/> list, left-deep: <c>leftAst</c> = the definitions before, <c>rightAst</c> = the last one.</summary>
    CommonTableExpressionList,

    /// <summary>
    /// The marker of a CTE that the statement computes once and every reader reads from the kept rows.
    /// A leaf in <see cref="DerivedTableReference"/>'s <c>extendedFour</c>; every reference to one CTE
    /// holds the same instance, so the executor finds the kept rows by the reference of this node.
    /// <c>yytext</c> = the CTE name, for EXPLAIN and errors.
    /// </summary>
    CteMaterialization,

    /// <summary>
    /// The definitions of <c>WITH RECURSIVE</c>, as the grammar gives them to
    /// <see cref="SQLParser.CommonTableExpressions.With"/>. <c>leftAst</c> = the definitions. A parse-only
    /// wrapper: <see cref="With"/> takes the definitions out and keeps the word in its <c>yytext</c>.
    /// </summary>
    WithRecursiveList,

    /// <summary>
    /// The reference of a recursive CTE to itself, in the FROM of its recursive term. It reads the
    /// rows that the previous step of the recursion made (the work table). <c>leftAst</c> = the CTE
    /// name identifier, <c>rightAst</c> = the alias identifier or null (then the CTE name is the alias).
    /// </summary>
    WorkTableReference,

    /// <summary>
    /// The marker of a recursive CTE, in <c>extendedOne</c> of its top <see cref="SetOperationReference"/>
    /// (always UNION or UNION ALL): the left operand is the non-recursive term, the right operand is
    /// the recursive term, which holds one <see cref="WorkTableReference"/>. <c>yytext</c> = the CTE
    /// name, <c>leftAst</c> = the CTE's column-alias list or null. A rewrite that builds the set
    /// operation again must carry this slot.
    /// </summary>
    RecursiveCte,

    /// <summary><c>COMMENT ON VIEW &lt;name&gt; IS &lt;value&gt;</c>. A null <c>rightAst</c> removes the comment.</summary>
    CommentOnView,

    /// <summary>
    /// <c>COMMENT ON MATERIALIZED VIEW &lt;name&gt; IS &lt;value&gt;</c>. A null <c>rightAst</c> removes the
    /// comment. A materialized view is a relation, so the comment is the relation's own, the one
    /// <c>COMMENT ON TABLE</c> also sets.
    /// </summary>
    CommentOnMaterializedView,

    /// <summary>
    /// <c>SHOW PARTITIONS</c>: one row for each Raft partition in the committed map, the system
    /// partition first. A server-level query: it reads only this node's in-memory Raft state, so the
    /// leader, term and commit index are this node's view. It is superuser-only and is answered before
    /// any database is opened. <c>PARTITIONS</c> is a plain identifier, not a keyword. Appended at the
    /// end because <see cref="NodeAstWireCodec"/> sends the member's number between nodes.
    /// </summary>
    ShowPartitions,

    /// <summary>
    /// An expression key part of an index (<c>CREATE INDEX i ON t ((lower(email)) DESC)</c>), only in
    /// the key list of an ordered index. <c>leftAst</c> is the expression; <c>yytext</c> is
    /// <c>"ASC"</c>, <c>"DESC"</c> or null. Appended at the end because <see cref="NodeAstWireCodec"/>
    /// sends the member's number between nodes.
    /// </summary>
    IndexExpression,

    /// <summary>
    /// <c>SHOW TRANSACTIONS</c>. Lists the open explicit transactions this node tracks, idle ones
    /// included, so an operator can find the one that holds locks other work waits for. Node-local and
    /// dispatched before any database is opened. Each user sees only their own transactions unless they
    /// are a superuser. The members from here to <see cref="KillTransaction"/> are appended at the end
    /// because <see cref="NodeAstWireCodec"/> sends the member's number between nodes.
    /// </summary>
    ShowTransactions,

    /// <summary>
    /// <c>SHOW CLUSTER TRANSACTIONS</c>: <see cref="ShowTransactions"/> gathered from every cluster
    /// member. A member that does not answer gives one row with its error.
    /// </summary>
    ShowClusterTransactions,

    /// <summary>
    /// <c>KILL TRANSACTION 'id'</c>. <c>leftAst</c> = the string node that holds the transaction id.
    /// Rolls back an open explicit transaction on whichever member owns the id. Server-level: it opens
    /// no database and no transaction, and returns no rows.
    /// </summary>
    KillTransaction,

    /// <summary>
    /// <c>CREATE PROCEDURE name(params) LANGUAGE csharp AS $$ body $$</c>: adds an inline procedure to the
    /// current database. <c>leftAst</c> = the procedure name identifier, <c>rightAst</c> = the parameters as
    /// in <see cref="CreateFunction"/>, <c>extendedTwo</c> = a <see cref="FunctionBody"/> node,
    /// <c>extendedThree</c> = an identifier node with the language name. Schema DDL that replicates through
    /// the schema log. The members from here to <see cref="ShowCreateProcedure"/> are appended at the end
    /// because <see cref="NodeAstWireCodec"/> sends the member's number between nodes.
    /// </summary>
    CreateProcedure,

    /// <summary><c>CREATE OR REPLACE PROCEDURE ...</c>. The same slots as <see cref="CreateProcedure"/>.</summary>
    CreateOrReplaceProcedure,

    /// <summary>
    /// <c>DROP PROCEDURE [IF EXISTS] name</c>. <c>leftAst</c> = the procedure name identifier,
    /// <c>yytext</c> = "if exists" for the IF EXISTS form.
    /// </summary>
    DropProcedure,

    /// <summary>
    /// <c>ALTER PROCEDURE name OWNER TO user</c>. <c>leftAst</c> = the procedure name identifier,
    /// <c>rightAst</c> = the new owner's name. The SQL of the body then runs with that user's rights.
    /// </summary>
    AlterProcedureOwnerTo,

    /// <summary>
    /// <c>SHOW PROCEDURES</c>: what <c>CALL</c> can run in the current database, the inline procedures and
    /// the procedures of the installed extensions.
    /// </summary>
    ShowProcedures,

    /// <summary><c>SHOW CREATE PROCEDURE name</c>. <c>leftAst</c> = the procedure name identifier.</summary>
    ShowCreateProcedure,

    /// <summary>
    /// <c>SHOW CLUSTER INDEX USAGE [FROM table]</c>: <see cref="ShowIndexUsage"/> gathered from every
    /// cluster member, one row per index and member. <c>leftAst</c> = the table name, or null for every
    /// table of the context database. A member that does not answer gives one row with its error.
    /// Appended at the end for the reason <see cref="ShowTransactions"/> gives.
    /// </summary>
    ShowClusterIndexUsage,

    /// <summary>
    /// <c>BEGIN EDITION 'name' [WITH (DEADLINE = '…')]</c>: the first statement of an explicit
    /// transaction, which makes the transaction a migration block. The DDL statements after it create
    /// the edition, and the commit of the transaction publishes it. <c>leftAst</c> = the edition name
    /// (a String node); <c>rightAst</c> = the option list (<see cref="UpdateList"/> or one
    /// <see cref="UpdateItem"/>), or null. <c>EDITION</c> is a plain identifier, checked in the action.
    /// </summary>
    BeginEdition,

    /// <summary>
    /// <c>ALTER DATABASE d COMPLETE EDITION 'name'</c>: the contract of a migration, which removes what
    /// only the previous edition used. <c>leftAst</c> = the database identifier; <c>rightAst</c> = the
    /// edition name (a String node).
    /// </summary>
    CompleteEdition,

    /// <summary>
    /// <c>ALTER DATABASE d ROLLBACK EDITION 'name'</c>: undoes the expand of a migration.
    /// <c>leftAst</c> = the database identifier; <c>rightAst</c> = the edition name (a String node).
    /// </summary>
    RollbackEdition,

    /// <summary>
    /// <c>ALTER DATABASE d ALTER EDITION 'name' SET (DEADLINE = '…')</c>. <c>leftAst</c> = the database
    /// identifier; <c>rightAst</c> = the edition name (a String node); <c>extendedOne</c> = the option list.
    /// </summary>
    AlterEditionSet,

    /// <summary><c>SHOW EDITIONS</c>: the editions of the context database.</summary>
    ShowEditions,

    /// <summary>
    /// <c>ALTER TABLE t ALTER COLUMN c TYPE type USING (up) DOWN USING (down)</c>, accepted in an edition
    /// block only. <c>leftAst</c> = the table; <c>rightAst</c> = the column; <c>extendedOne</c> = the type node;
    /// <c>extendedTwo</c> = the expression that computes the new column from a row of the previous edition;
    /// <c>extendedThree</c> = the expression that computes the old column from a row of the new edition.
    /// <c>TYPE</c> and <c>DOWN</c> are plain identifiers, checked in the action.
    /// </summary>
    AlterTableAlterColumnType,

    /// <summary>
    /// <c>USING (expr)</c> in the column definition of <c>ALTER TABLE … ADD COLUMN</c>: the value that a write
    /// of the previous edition gives the new column, computed from the row. <c>leftAst</c> = the expression.
    /// Accepted in an edition block only.
    /// </summary>
    ConstraintUsing,

    /// <summary>
    /// <c>SHOW EDITION 'name'</c>: the changes of the live migration that creates the edition, in the context
    /// database. <c>leftAst</c> = the edition name (a String node).
    /// </summary>
    ShowEdition,

    /// <summary>
    /// <c>ALTER DATABASE d DROP ALIAS a</c>: removes the alias <c>a</c> that a rename of <c>d</c> kept.
    /// <c>leftAst</c> = the database identifier; <c>rightAst</c> = the alias identifier. <c>ALIAS</c> is a plain
    /// identifier, checked in the action.
    /// </summary>
    DropDatabaseAlias,

    /// <summary>
    /// <c>SHOW DATABASE ALIASES</c>: the aliases that renames kept, for the databases the caller can see; resolved
    /// from the registry with no open database. <c>ALIASES</c> is a plain identifier, checked in the action.
    /// </summary>
    ShowDatabaseAliases,

    /// <summary>
    /// <c>SHOW CLUSTER MEMBERS</c>: one row for each member of the committed Raft roster, with its node
    /// id, endpoint, role and the roster version it joined at. A server-level query: it reads the roster
    /// that this node holds in memory, opens no database and asks no peer. <c>MEMBERS</c> is a plain
    /// identifier, not a keyword. Appended at the end because <see cref="NodeAstWireCodec"/> sends the
    /// member's number between nodes.
    /// </summary>
    ShowClusterMembers,

    /// <summary>
    /// <c>t.*</c>, an item of a select list that stands for every column of the source <c>t</c>.
    /// <c>yytext</c> = the qualifier as written. A parse-only node: the statement entry points write it out
    /// as the columns of <c>t</c> before the statement binds (see
    /// <c>Commands.Executor.Controllers.Queries.QualifiedStarExpander</c>), and <c>SelectQueryCreator</c>
    /// refuses one that is left. Appended at the end because <see cref="NodeAstWireCodec"/> sends the
    /// member's number between nodes.
    /// </summary>
    ExprQualifiedAllFields,

    /// <summary>
    /// <c>a IS DISTINCT FROM b</c>, the comparison that treats NULL as a value: two NULLs are not
    /// distinct, a NULL and a value are distinct, and two values are distinct when <c>a &lt;&gt; b</c>.
    /// It never yields unknown. <c>leftAst</c> and <c>rightAst</c> are the operands.
    /// <c>a IS NOT DISTINCT FROM b</c> parses as <see cref="ExprNot"/> over this node, which is exact
    /// because the node is never NULL. PostgreSQL builds the same tree. Appended at the end because
    /// <see cref="NodeAstWireCodec"/> sends the member's number between nodes.
    /// </summary>
    ExprIsDistinctFrom,

    /// <summary>
    /// <c>follower_read_timestamp()</c> as the value of an <c>AS OF SYSTEM TIME</c> clause. A leaf with no
    /// text. It has its own type because it is no ordinary function call: a walk that finds an
    /// <see cref="ExprFuncCall"/> resolves the name among the SQL functions and the functions of the
    /// database, and checks the caller's right to run it. Each execution reads the clock again (see
    /// <c>Commands.Executor.Controllers.DML.AsOfSystemTimeResolver</c>). Appended at the end because
    /// <see cref="NodeAstWireCodec"/> sends the member's number between nodes.
    /// </summary>
    FollowerReadTimestamp,
}
