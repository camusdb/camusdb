
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Controllers.DML;
using CamusDB.Core.CommandsExecutor.Controllers.Functions;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.SQLParser;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

internal static class DerivedTableSchemaBuilder
{
    // -------------------------------------------------------------------------
    // Fixed schemas for SHOW commands — column order matches SchemaQuerier output.
    // -------------------------------------------------------------------------

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowDatabasesSchema =
    [
        new("Database", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowTablesSchema =
    [
        new("tables", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowViewsSchema =
    [
        new("views", ColumnType.String),
        new("comment", ColumnType.String),
    ];

    /// <summary>
    /// Materialized views report more than their name because the two things a reader needs to know
    /// about one — whether it holds data at all, and how stale that data is — are invisible from a
    /// plain listing and are not answerable by querying it.
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowMaterializedViewsSchema =
    [
        new("materialized_views", ColumnType.String),
        new("populated", ColumnType.Bool),
        new("refreshed_at", ColumnType.String),
        new("comment", ColumnType.String),
    ];

    /// <summary>
    /// Columns of <c>SHOW SEQUENCES</c>.
    /// </summary>
    /// <remarks>
    /// <para><b>There is deliberately no <c>last_value</c> column.</b> What the sequencer reports
    /// is the reserved high-water mark, not the last value issued: after four <c>nextval</c> calls
    /// on a fresh sequence with the default cache it reads 1000. Printing that as "last value"
    /// publishes a number that is wrong by up to a whole block, and readers build on it. The column
    /// is named <c>reserved_upto</c> and documented as an upper bound on what was issued.</para>
    ///
    /// <para>Reading it is a routed call per sequence, so the listing reads them in bounded
    /// parallel batches and reports NULL for one it cannot reach — a sequence nothing has drawn
    /// from yet has no counter at all, and a partition between leaders answers nothing.</para>
    /// </remarks>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowSequencesSchema =
    [
        new("sequence", ColumnType.String),
        new("reserved_upto", ColumnType.Integer64),
        new("start_value", ColumnType.Integer64),
        new("increment", ColumnType.Integer64),
        new("min_value", ColumnType.Integer64),
        new("max_value", ColumnType.Integer64),
        new("cache", ColumnType.Integer64),
        new("owned_by", ColumnType.String),
        new("comment", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateSequenceSchema =
    [
        new("sequence", ColumnType.String),
        new("create sequence", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateViewSchema =
    [
        new("view", ColumnType.String),
        new("create view", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateMaterializedViewSchema =
    [
        new("materialized_view", ColumnType.String),
        new("create materialized view", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowColumnsSchema =
    [
        new("Field",   ColumnType.String),
        new("Type",    ColumnType.String),
        new("Null",    ColumnType.String),
        new("Key",     ColumnType.String),
        new("Default", ColumnType.String),
        new("Extra",   ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowIndexesSchema =
    [
        new("Table",      ColumnType.String),
        new("Non_unique", ColumnType.String),
        new("Key_name",   ColumnType.String),
        new("Columns",    ColumnType.String),
        new("Include",    ColumnType.String),
        new("Index_type", ColumnType.String),
        // Appended rather than inserted: the column order is a wire contract for positional result
        // rows, so a new field goes at the end where it cannot shift an existing ordinal.
        new("Directions", ColumnType.String),
        new("Comment",    ColumnType.String),
        // The key list as CREATE INDEX takes it: quoted columns, expressions in parentheses, DESC
        // written. The one field an expression index can be rebuilt from, because an expression in
        // Columns may hold commas.
        new("Key",        ColumnType.String),
    ];

    /// <summary>
    /// One row per statistics target, discriminated by <c>kind</c>, so the table-level counters, the
    /// per-column estimates, the composite-key estimates and the per-index entry counts arrive as one
    /// result instead of four statements. Columns that do not apply to a row's <c>kind</c> are NULL —
    /// as are those a value has simply never been collected for, which is why <c>last_analyzed</c>
    /// is worth reading before trusting any of it.
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowStatisticsSchema =
    [
        new("table",             ColumnType.String),
        new("kind",              ColumnType.String),
        new("target",            ColumnType.String),
        new("estimated_rows",    ColumnType.Integer64),
        new("distinct_count",    ColumnType.Integer64),
        new("min_value",         ColumnType.String),
        new("max_value",         ColumnType.String),
        new("histogram_buckets", ColumnType.Integer64),
        new("last_analyzed",     ColumnType.String),
        new("stale_mutations",   ColumnType.Integer64),
    ];

    /// <summary>
    /// One row per span of a relation's key space, in the ascending ordinal key order Kahuna's
    /// router binary-searches — so what a reader sees is the order routing uses.
    ///
    /// <para><b>Most cells are nullable, and each null means something specific.</b> A null bound is
    /// unbounded on that side, not an empty key. A null <c>leader</c> is <em>unknown</em>, not
    /// "leaderless" — leadership here is a local belief, never a correctness gate. An <b>empty</b>
    /// <c>replicas</c> string is legacy full replication, where every roster node hosts the
    /// partition, not "no replicas". A null <c>probe_key</c> means the statement was the plural
    /// all-spans form, which locates no single key.</para>
    ///
    /// <para><c>span</c> is a 1-based ordinal <em>within one result</em> and is explicitly not a
    /// stable range identity: a split renumbers every span after it. <c>partition_id</c> is what
    /// identifies the owner across two runs.</para>
    ///
    /// <para><c>start_key</c>/<c>end_key</c> are decoded for readability and may fall back to the
    /// raw text when a bound does not fully decode, which is normal — a split point can land
    /// mid-key. <c>raw_start_key</c>/<c>raw_end_key</c> are the encoded KV bounds verbatim and are
    /// first-class columns for exactly that reason, not a debug detail.</para>
    ///
    /// <para><c>routing</c> describes what <em>this node</em> does. It is node-local unreplicated
    /// state, so the same key space can read <c>key_range</c> here and <c>hash</c> on a node that
    /// never opened the relation. That is not a fault to reconcile.</para>
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowRangesSchema =
    [
        new("relation",        ColumnType.String),
        new("key_space",       ColumnType.String),
        new("routing",         ColumnType.String),
        new("span",            ColumnType.Integer64),
        new("start_key",       ColumnType.String),
        new("end_key",         ColumnType.String),
        new("raw_start_key",   ColumnType.String),
        new("raw_end_key",     ColumnType.String),
        new("partition_id",    ColumnType.Integer64),
        new("generation",      ColumnType.Integer64),
        new("leader",          ColumnType.String),
        new("leader_is_local", ColumnType.Bool),
        new("hosted_locally",  ColumnType.Bool),
        new("replicas",        ColumnType.String),
        new("probe_key",       ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateTableSchema =
    [
        new("Table",        ColumnType.String),
        new("Create Table", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowDatabaseSchema =
    [
        new("database", ColumnType.String),
        new("comment", ColumnType.String),
    ];

    /// <summary>
    /// Serves <c>SHOW GRANTS</c>, <c>SHOW GRANTS FOR &lt;user&gt;</c> and <c>SHOW GRANTS FOR *</c>
    /// alike. One schema for all three is what lets the all-account form arrive without any client
    /// change: a client that decodes the per-account answer decodes this one unaltered.
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowGrantsSchema =
    [
        new("user",       ColumnType.String),
        new("object",     ColumnType.String),
        new("privileges", ColumnType.String),
    ];

    /// <summary>
    /// <c>SHOW USERS</c>: one row per account in the server-level authentication catalog.
    ///
    /// <para><b>No column carries any part of a credential</b> — not the hash, not the salt, not the
    /// iteration count, not the algorithm. <c>has_password</c> is a boolean because that is the whole
    /// question a caller has a reason to ask: whether a restored account can log in at all. A dump tool
    /// learns that here rather than by probing each account, which is why it is on this row and not
    /// behind a second statement.</para>
    ///
    /// <para>The two epochs are omitted as well. They are internal revocation levers, and publishing
    /// them would invite tooling to depend on values whose only contract is "they move when something
    /// changes".</para>
    ///
    /// <para><c>grants</c> counts the account's stored grant records, so "did I export everything?" is
    /// answerable at a glance against <c>SHOW GRANTS FOR *</c>.</para>
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowUsersSchema =
    [
        new("user",         ColumnType.String),
        new("id",           ColumnType.String),
        new("superuser",    ColumnType.Bool),
        new("has_password", ColumnType.Bool),
        new("grants",       ColumnType.Integer64),
        new("created_at",   ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowBranchesSchema =
    [
        new("database",       ColumnType.String),
        new("id",             ColumnType.String),
        new("depth",          ColumnType.Integer64),
        new("parent",         ColumnType.String),
        new("fork_timestamp", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowAncestorsSchema =
    [
        new("database",       ColumnType.String),
        new("id",             ColumnType.String),
        new("depth",          ColumnType.Integer64),
        new("fork_timestamp", ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowOrphanDatabasesSchema =
    [
        new("id",          ColumnType.String),
        new("former_name", ColumnType.String),
        new("dropped_at",  ColumnType.String),
        new("expires_at",  ColumnType.String),
    ];

    /// <summary>
    /// <c>SHOW DATABASE ALIASES</c>: one row per alias that a rename kept. <c>database</c> is the current name of
    /// the database, which can differ from the name the rename gave it. <c>deadline</c> is <c>never</c> for an
    /// alias that lives until a statement removes it.
    /// </summary>
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowDatabaseAliasesSchema =
    [
        new("alias",      ColumnType.String),
        new("database",   ColumnType.String),
        new("created_at", ColumnType.String),
        new("deadline",   ColumnType.String),
    ];

    // SHOW ENGINE STATS: one row per aggregated instrument + tag-set from the embedded Kommander and
    // Kahuna meters. total/min/max/last are NULL where the metric kind does not define them — a
    // counter has no min, a gauge has no sum.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowEngineStatsSchema =
    [
        new("node",   ColumnType.String),
        new("source", ColumnType.String),
        new("metric", ColumnType.String),
        new("tags",   ColumnType.String),
        new("kind",   ColumnType.String),
        new("count",  ColumnType.Integer64),
        new("total",  ColumnType.Float64),
        new("min",    ColumnType.Float64),
        new("max",    ColumnType.Float64),
        new("last",   ColumnType.Float64),
    ];

    // SHOW PARTITIONS: one row per Raft partition, the system partition first. The row is the
    // answering node's view. NULL means "this node does not know": a term or commit index of a
    // partition the node does not host, a leader nobody reported, or follower health on a node that
    // does not lead. An empty `voters` string means legacy full replication, not "no replicas".
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowPartitionsSchema =
    [
        new("node",               ColumnType.String),
        new("partition_id",       ColumnType.Integer64),
        new("kind",               ColumnType.String),
        new("state",              ColumnType.String),
        new("routing",            ColumnType.String),
        new("hash_start",         ColumnType.Integer64),
        new("hash_end",           ColumnType.Integer64),
        new("generation",         ColumnType.Integer64),
        new("leader",             ColumnType.String),
        new("leader_source",      ColumnType.String),
        new("leader_is_local",    ColumnType.Bool),
        new("hosted_locally",     ColumnType.Bool),
        new("term",               ColumnType.Integer64),
        new("commit_index",       ColumnType.Integer64),
        new("replication_factor", ColumnType.Integer64),
        new("voters",             ColumnType.String),
        new("learners",           ColumnType.String),
        new("removing",           ColumnType.String),
        new("awaiting_placement", ColumnType.Bool),
        new("log_ops_per_sec",    ColumnType.Float64),
        new("wal_queue_depth",    ColumnType.Integer64),
        new("commit_wait_ms",     ColumnType.Float64),
        new("max_follower_lag",   ColumnType.Integer64),
        new("stalled_followers",  ColumnType.Integer64),
    ];

    // SHOW CLUSTER MEMBERS: one row per member of the committed roster, in roster order. `node_id` is
    // NULL while the roster does not know the id of a member: the node that creates the roster of a new
    // cluster knows the other founding members by endpoint only.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowClusterMembersSchema =
    [
        new("node_id",        ColumnType.Integer64),
        new("endpoint",       ColumnType.String),
        new("role",           ColumnType.String),
        new("joined_version", ColumnType.Integer64),
    ];

    // SHOW SLOW QUERIES: one row per recorded statement, newest first. `duration_ms` is Float64
    // rather than an integer because a threshold of 0 records sub-millisecond statements, and
    // rounding those to 0 would make the column useless at exactly the setting used to debug with
    // it. `error_code` is NULL unless the statement failed; `user` is NULL when the node is not
    // authenticating, which is distinct from an unknown user.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowSlowQueriesSchema =
    [
        new("seq",           ColumnType.Integer64),
        new("started_at",    ColumnType.String),
        new("duration_ms",   ColumnType.Float64),
        new("database",      ColumnType.String),
        new("user",          ColumnType.String),
        new("kind",          ColumnType.String),
        new("rows_returned", ColumnType.Integer64),
        new("rows_read",     ColumnType.Integer64),
        new("full_scan",     ColumnType.Bool),
        new("spilled",       ColumnType.Bool),
        new("outcome",       ColumnType.String),
        new("error_code",    ColumnType.String),
        new("truncated",     ColumnType.Bool),
        new("sql",           ColumnType.String),
    ];

    // SHOW STATEMENT STATS: one row per statement shape, highest coefficient of variation first. The
    // additive columns are running totals since the shape was first seen, so a reader subtracts two
    // readings for a window; `sum_sq_ms` lets the variance of that window be derived as well.
    // `last_plan` is NULL for a shape that never built a plan (an INSERT … VALUES).
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowStatementStatsSchema =
    [
        new("node",          ColumnType.String),
        new("database",      ColumnType.String),
        new("shape_id",      ColumnType.String),
        new("kind",          ColumnType.String),
        new("sample_sql",    ColumnType.String),
        new("calls",         ColumnType.Integer64),
        new("errors",        ColumnType.Integer64),
        new("total_ms",      ColumnType.Float64),
        new("sum_sq_ms",     ColumnType.Float64),
        new("min_ms",        ColumnType.Float64),
        new("max_ms",        ColumnType.Float64),
        new("mean_ms",       ColumnType.Float64),
        new("stddev_ms",     ColumnType.Float64),
        new("cv",            ColumnType.Float64),
        new("rows_read",     ColumnType.Integer64),
        new("rows_returned", ColumnType.Integer64),
        new("full_scans",    ColumnType.Integer64),
        new("spills",        ColumnType.Integer64),
        new("retries",       ColumnType.Integer64),
        new("plan_changes",  ColumnType.Integer64),
        new("last_plan",     ColumnType.String),
        new("first_seen_at", ColumnType.String),
        new("last_seen_at",  ColumnType.String),
    ];

    // SHOW INDEX USAGE: one row per readable index, zero rows included. `last_read_at` is NULL when
    // the index has not been read on this node since `tracked_since`.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowIndexUsageSchema =
    [
        new("node",             ColumnType.String),
        new("database",         ColumnType.String),
        new("table",            ColumnType.String),
        new("index",            ColumnType.String),
        new("unique",           ColumnType.Bool),
        new("reads",            ColumnType.Integer64),
        new("constraint_reads", ColumnType.Integer64),
        new("entries_read",     ColumnType.Integer64),
        new("last_read_at",     ColumnType.String),
        new("writes",           ColumnType.Integer64),
        new("tracked_since",    ColumnType.String),
    ];

    // SHOW CLUSTER INDEX USAGE: the columns of SHOW INDEX USAGE for each index and node. `counting` is
    // whether index_usage_enabled is on at that node, because zero reads from a node that does not count
    // say nothing. `error` follows the rule of SHOW QUERIES.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowClusterIndexUsageSchema =
    [
        .. ShowIndexUsageSchema,
        new("counting",         ColumnType.Bool),
        new("error",            ColumnType.String),
    ];

    // SHOW [CLUSTER] QUERIES: one row per running statement, oldest first. `transaction_id` and
    // `isolation` are NULL for a statement that runs with no transaction (a server-level statement).
    // `rows_returned` counts the rows the client has read so far. `error` is NULL on every statement
    // row; it is set only on the one row that stands in for a peer that did not answer, whose other
    // columns except `node` are then NULL.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowQueriesSchema =
    [
        new("query_id",         ColumnType.String),
        new("node",             ColumnType.String),
        new("connection_id",    ColumnType.String),
        new("client_address",   ColumnType.String),
        new("transport",        ColumnType.String),
        new("user_name",        ColumnType.String),
        new("database_name",    ColumnType.String),
        new("transaction_id",   ColumnType.String),
        new("isolation",        ColumnType.String),
        new("kind",             ColumnType.String),
        new("phase",            ColumnType.String),
        new("started_at",       ColumnType.String),
        new("elapsed_ms",       ColumnType.Float64),
        new("rows_returned",    ColumnType.Integer64),
        new("cancellable",      ColumnType.Bool),
        new("cancel_requested", ColumnType.Bool),
        new("sql",              ColumnType.String),
        new("error",            ColumnType.String),
    ];

    // SHOW [CLUSTER] CONNECTIONS: one row per open client connection, oldest first. `user_name` is the
    // user of the last statement on the connection, NULL before the first one. `error` follows the
    // rule of SHOW QUERIES.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowConnectionsSchema =
    [
        new("connection_id",  ColumnType.String),
        new("node",           ColumnType.String),
        new("client_address", ColumnType.String),
        new("protocol",       ColumnType.String),
        new("kind",           ColumnType.String),
        new("user_name",      ColumnType.String),
        new("opened_at",      ColumnType.String),
        new("age_ms",         ColumnType.Float64),
        new("idle_ms",        ColumnType.Float64),
        new("requests",       ColumnType.Integer64),
        new("active_queries", ColumnType.Integer64),
        new("open_streams",   ColumnType.Integer64),
        new("error",          ColumnType.String),
    ];

    // SHOW [CLUSTER] TRANSACTIONS: one row per open explicit transaction, oldest first. `transaction_id`
    // is the id KILL TRANSACTION takes. `state` is idle, running, finalizing or killing; `idle_ms` is 0
    // unless the state is idle. `query_id` is the SHOW QUERIES id of the oldest running statement, NULL
    // when none runs. `last_sql` is NULL before the first statement. `error` follows the rule of
    // SHOW QUERIES.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowTransactionsSchema =
    [
        new("transaction_id", ColumnType.String),
        new("node",           ColumnType.String),
        new("database_name",  ColumnType.String),
        new("user_name",      ColumnType.String),
        new("client_address", ColumnType.String),
        new("transport",      ColumnType.String),
        new("isolation",      ColumnType.String),
        new("locking",        ColumnType.String),
        new("mode",           ColumnType.String),
        new("started_at",     ColumnType.String),
        new("age_ms",         ColumnType.Float64),
        new("idle_ms",        ColumnType.Float64),
        new("state",          ColumnType.String),
        new("query_id",       ColumnType.String),
        new("last_sql",       ColumnType.String),
        new("modified_keys",  ColumnType.Integer64),
        new("holds_ddl_lock", ColumnType.Bool),
        new("error",          ColumnType.String),
    ];

    // SHOW VARIABLES: one row per configuration setting this node resolved at startup. `value` and
    // `default` are rendered as strings rather than typed columns because the settings are a mix of
    // bool/int/double/string/enum and a single result set has one type per column; `type` carries the
    // real one. Both are NULL for a setting that is genuinely unset, which is distinct from empty.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowVariablesSchema =
    [
        new("variable",   ColumnType.String),
        new("value",      ColumnType.String),
        new("type",       ColumnType.String),
        new("default",    ColumnType.String),
        new("source",     ColumnType.String),
        new("mutability", ColumnType.String),
        new("scope",      ColumnType.String),
    ];

    // SHOW EXTENSIONS: one row per loaded extension build, plus one row per extension the current
    // database installed that this node does not load. status is "installed" (the build the current
    // database uses), "available" (loaded, not installed in this database at this version) or "missing"
    // (installed, but this node has no matching build; path and trust are then NULL). The member lists
    // are comma-joined text so one build stays one row whatever it registered. signatures holds the SQL
    // signature of each function, aggregate and table function, joined by "; " because a signature has
    // commas of its own (NULL for a missing build, whose types this node cannot read).
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowExtensionsSchema =
    [
        new("name",       ColumnType.String),
        new("version",    ColumnType.String),
        new("status",     ColumnType.String),
        new("path",       ColumnType.String),
        new("sha256",     ColumnType.String),
        new("trust",      ColumnType.String),
        new("requires",   ColumnType.String),
        new("functions",  ColumnType.String),
        new("triggers",   ColumnType.String),
        new("procedures", ColumnType.String),
        new("aggregates", ColumnType.String),
        new("table_functions", ColumnType.String),
        new("signatures", ColumnType.String),
        new("dependencies_sha256", ColumnType.String),
    ];

    // SHOW FUNCTIONS: one row per inline function of the current database, plus one row per unit of
    // compiled code that this node asked to unload and that is still in memory. state is what this
    // node did with the function: "not compiled" (no statement here called it yet), "compiled",
    // "failed: <reason>" (this node cannot run it), or "unloading" for the code of a function that
    // was dropped or replaced and that a running statement still holds. Every column but name and
    // state is NULL for an unloading row.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowFunctionsSchema =
    [
        new("name",          ColumnType.String),
        new("arguments",     ColumnType.String),
        new("returns",       ColumnType.String),
        new("null_input",    ColumnType.String),
        new("language",      ColumnType.String),
        new("owner",         ColumnType.String),
        new("generation",    ColumnType.Integer64),
        new("source_sha256", ColumnType.String),
        new("rule_revision", ColumnType.Integer64),
        new("state",         ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateFunctionSchema =
    [
        new("function", ColumnType.String),
        new("create function", ColumnType.String),
    ];

    // SHOW PROCEDURES: one row per procedure that CALL can run in the current database, both forms, ordered
    // by name. form is "csharp" for an inline body and "extension" for a procedure of an installed
    // extension. extension is NULL for the inline form; every other column but name and form is NULL for
    // the extension form. state is what this node did with an inline body: "not compiled" (no CALL here
    // yet), "compiled", or "failed: <reason>". After the procedures, one row per body that was dropped or
    // replaced and whose code is still in memory: name and state ("unloading") only.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowProceduresSchema =
    [
        new("name",          ColumnType.String),
        new("arguments",     ColumnType.String),
        new("form",          ColumnType.String),
        new("extension",     ColumnType.String),
        new("owner",         ColumnType.String),
        new("generation",    ColumnType.Integer64),
        new("source_sha256", ColumnType.String),
        new("rule_revision", ColumnType.Integer64),
        new("created_at",    ColumnType.String),
        new("state",         ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateProcedureSchema =
    [
        new("procedure", ColumnType.String),
        new("create procedure", ColumnType.String),
    ];

    // SHOW TRIGGERS [ON table]: one row per row trigger of the current database, both forms, ordered
    // by table and then creation order (the order the triggers of one timing fire in). form is
    // "csharp" for an inline body and "extension" for a type of an installed extension; type_name and
    // extension are NULL for the inline form, owner and source_sha256 for the extension form.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowTriggersSchema =
    [
        new("name",          ColumnType.String),
        new("table",         ColumnType.String),
        new("timing",        ColumnType.String),
        new("events",        ColumnType.String),
        new("form",          ColumnType.String),
        new("type_name",     ColumnType.String),
        new("extension",     ColumnType.String),
        new("owner",         ColumnType.String),
        new("source_sha256", ColumnType.String),
        new("created_at",    ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowCreateTriggerSchema =
    [
        new("trigger", ColumnType.String),
        new("table", ColumnType.String),
        new("create trigger", ColumnType.String),
    ];

    // SHOW CLUSTER SETTINGS: one row per overlay entry the cluster currently carries — the keys a

    // SET CLUSTER SETTING changed and no RESET has dropped. Values are the scalar text the overlay
    // stores (the same spelling config.yml would use); each key's effective per-node value, with
    // provenance, is SHOW VARIABLES' job.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowClusterSettingsSchema =
    [
        new("setting", ColumnType.String),
        new("value",   ColumnType.String),
    ];

    // SHOW ORPHAN TABLES: one row per recoverable retained key-space. `kind` distinguishes the two
    // things that can be retained, which look identical without it — a relation that was dropped, and
    // one contents generation a still-live relation stopped reading after a TRUNCATE. For the second,
    // `former_name` is the name of a table that still exists, so an operator reading the list without
    // `kind` would take it for a dropped table.
    // SHOW EDITIONS: one row per schema edition, the implicit baseline included. Times are UTC ISO-8601 from
    // the HLC; a deadline, a parent and an error are NULL when the edition has none.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowEditionsSchema =
    [
        new("number",           ColumnType.Integer64),
        new("name",             ColumnType.String),
        new("state",            ColumnType.String),
        new("parent",           ColumnType.String),
        new("created_at",       ColumnType.String),
        new("state_changed_at", ColumnType.String),
        new("deadline",         ColumnType.String),
        new("previous_refused_at", ColumnType.String),
        new("is_default",       ColumnType.Bool),
        new("last_error",       ColumnType.String),
        new("requests",         ColumnType.Integer64),
        new("last_request_at",  ColumnType.String),
        new("unnamed_requests", ColumnType.Integer64),
        new("last_unnamed_request_at", ColumnType.String),
        new("unanswered_nodes", ColumnType.Integer64),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowEditionSchema =
    [
        new("kind",          ColumnType.String),
        new("object",        ColumnType.String),
        new("name",          ColumnType.String),
        new("previous_name", ColumnType.String),
        new("detail",        ColumnType.String),
        new("on_rollback",   ColumnType.String),
    ];

    internal static readonly IReadOnlyList<DerivedColumnSchema> ShowOrphanTablesSchema =
    [
        new("id",          ColumnType.String),
        new("kind",        ColumnType.String),
        new("former_name", ColumnType.String),
        new("dropped_at",  ColumnType.String),
        new("expires_at",  ColumnType.String),
    ];

    // EXPLAIN / EXPLAIN (LOGICAL|PHYSICAL): one row per plan node. Column order and names/types must
    // match the dictionary keys emitted by ExplainExecutor.ExplainQueryAsync so the positional response
    // resolves each cell by name. Trailing rows (plan-info, cache) omit the metric columns; the
    // positional writer maps a missing key to null, so a shorter row is fine.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ExplainSchema =
    [
        new("stage",          ColumnType.String),
        new("node",           ColumnType.String),
        new("detail",         ColumnType.String),
        new("estimated_rows", ColumnType.Integer64),
        new("estimated_cost", ColumnType.Float64),
        new("depth",          ColumnType.Integer64),
    ];

    // EXPLAIN (ANALYZE): the plain EXPLAIN schema plus the measured runtime columns emitted by
    // ExplainExecutor.ExplainAnalyzeQuery. New columns go at the end, so a column keeps its position.
    internal static readonly IReadOnlyList<DerivedColumnSchema> ExplainAnalyzeSchema =
    [
        new("stage",           ColumnType.String),
        new("node",            ColumnType.String),
        new("detail",          ColumnType.String),
        new("estimated_rows",  ColumnType.Integer64),
        new("estimated_cost",  ColumnType.Float64),
        new("actual_rows",     ColumnType.Integer64),
        new("rows_read",       ColumnType.Integer64),
        new("actual_time_ms",  ColumnType.Float64),
        new("kv_lookups",      ColumnType.Integer64),
        new("kv_scan_entries", ColumnType.Integer64),
        new("estimate_trace",  ColumnType.String),
        new("depth",           ColumnType.Integer64),
    ];

    // ANALYZE TABLE: a single summary row. Column names/types must match the dictionary keys
    // emitted by TableAnalyzer.AnalyzeAsync so the positional response resolves each cell by name.
    internal static readonly IReadOnlyList<DerivedColumnSchema> AnalyzeTableSchema =
    [
        new("table",   ColumnType.String),
        new("status",  ColumnType.String),
        new("rows",    ColumnType.Integer64),
        new("columns", ColumnType.Integer64),
    ];

    // -------------------------------------------------------------------------
    // Build — derives schema from a bound SELECT query.
    // ExprAllFields (*) is expanded to all readable columns from every source.
    // -------------------------------------------------------------------------

    /// <summary>
    /// The output columns of <paramref name="query"/>, bound as <paramref name="innerBound"/>.
    ///
    /// <para><paramref name="parameters"/> are the parameter values of a statement that runs the query now
    /// and stores its rows, such as <c>CREATE TABLE … AS SELECT</c> or <c>INSERT … SELECT</c>. A parameter
    /// then has the type of its value, so <c>@p * 1.0</c> is a FLOAT64 column. A parameter with a NULL value,
    /// or with no value in the map, keeps the String fallback. A caller whose result can outlive the values
    /// (a cached bind, a derived table inside a plan, prepared-statement metadata) passes none.</para>
    /// </summary>
    public static IReadOnlyList<DerivedColumnSchema> Build(
        SelectQuery query,
        BoundSelectQuery innerBound,
        IReadOnlyDictionary<string, ColumnValue>? parameters = null)
    {
        List<DerivedColumnSchema> columns = new(query.Projections.Count);
        QueryRowNameResolver innerResolver = new(innerBound.Sources, innerBound.DerivedSources);

        // Each column declares the key its cell has in the result row. The projector derives the same
        // keys from the same select list (QueryProjectionResolver.GetRowKeys), and for a list that holds
        // a * it also needs the columns the * expands to — the expansion below is that set.
        List<NodeAst> expressions = new(query.Projections.Count);
        List<DerivedColumnSchema>? starColumns = null;

        for (int i = 0; i < query.Projections.Count; i++)
        {
            NodeAst expression = query.Projections[i].Expression;
            expressions.Add(expression);

            if (starColumns is null && QueryExpressionClassifier.UnwrapAlias(expression).nodeType == NodeType.ExprAllFields)
            {
                starColumns = [];
                ExpandAllFields(innerBound, innerResolver, starColumns);
            }
        }

        string[] rowKeys = QueryProjectionResolver.GetRowKeys(expressions, starColumns?.Select(column => column.RowKey));

        for (int i = 0; i < query.Projections.Count; i++)
        {
            ProjectionItem projection = query.Projections[i];
            NodeAst target = QueryExpressionClassifier.UnwrapAlias(projection.Expression);

            if (target.nodeType == NodeType.ExprAllFields)
            {
                columns.AddRange(starColumns!);
                continue;
            }

            string name = QueryProjectionResolver.GetOutputNameFromProjectionExpression(projection.Expression, i);
            ColumnType type = InferType(projection.Expression, innerBound, innerResolver, parameters);
            columns.Add(new DerivedColumnSchema(name, type)
            {
                RowKey = rowKeys[i],
                ElementType = type == ColumnType.Array
                    ? InferArrayElementType(projection.Expression, innerBound, innerResolver, parameters)
                    : null,
            });
        }

        return columns;
    }

    /// <summary>
    /// The statically known element type of an array-typed projection, or null when only the
    /// evaluated cells can tell. Known for a column reference (a base-table array column declares its
    /// element type, and a derived-table column carries whatever its own projection knew) and for an
    /// <c>ARRAY[…]</c> literal whose elements all have a known type (see
    /// <see cref="InferArrayLiteralElementType"/>), and for a call to a function that declares it
    /// (<see cref="ScalarFunctionDescriptor.ArrayElementType"/>). Every other array expression is left
    /// null; the cells carry their element type, which is what a transport falls back to.
    /// </summary>
    private static ColumnType? InferArrayElementType(
        NodeAst expression,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        NodeAst target = QueryExpressionClassifier.UnwrapAlias(expression);

        if (target.nodeType == NodeType.ArrayLiteral)
            return InferArrayLiteralElementType(target, innerBound);

        if (innerBound.RowNames.TryGetConditionalResultType(target, out ExpressionType conditional))
            return conditional is { Type: ColumnType.Array, ElementType: not ColumnType.Null } ? conditional.ElementType : null;

        if (RecordedSubqueryType(target) is { } recorded)
            return recorded is { Type: ColumnType.Array, ElementType: not ColumnType.Null } ? recorded.ElementType : null;

        // A function that declares its element type (an extension function or aggregate returning
        // IReadOnlyList<long>) types its column without a value.
        if (target.nodeType == NodeType.ExprFuncCall && target.leftAst?.yytext is { } functionName)
            return AggregateFunctionCatalog.IsStateAggregate(functionName)
                ? AggregateFunctionCatalog.ResolveStateAggregate(functionName).ReturnElementType
                : ScalarFunctionEvaluator.InferArrayElementType(functionName);

        if (target.nodeType != NodeType.Identifier || target.yytext is null)
            return null;

        string lookupKey = innerResolver.ResolveRowLookupKey(target.yytext);

        foreach (BoundTableSource source in innerBound.Sources)
        {
            foreach (TableColumnSchema column in source.Layout.Columns ?? [])
            {
                if (!SchemaElementStateRules.IsReadable(column))
                    continue;

                if (lookupKey == column.Name || MatchesQualifiedKey(lookupKey, source.Alias, column.Name))
                    return column.Type == ColumnType.Array ? column.ArrayElementType : null;
            }
        }

        bool isQualified = TrySplitQualified(target.yytext, out _, out string bareName);

        foreach (BoundDerivedTableSource source in innerBound.DerivedSources)
        {
            if (source.FindColumnByLookupKey(lookupKey) is { } keyed)
                return keyed.ElementType;

            foreach (DerivedColumnSchema column in source.Columns)
            {
                if (isQualified && string.Equals(column.Name, bareName, StringComparison.OrdinalIgnoreCase))
                    return column.ElementType;
            }
        }

        return null;
    }

    /// <summary>
    /// Expands a <c>SELECT *</c> into one output column per readable source column, matching the
    /// exact keys the row cursor produces so positional encoding can look each value up by row key.
    /// <para>
    /// <b>Names.</b> Each column has its bare name, as in PostgreSQL, also over a join:
    /// <c>SELECT * FROM a JOIN b ON …</c> gives <c>id, v, id, w</c>. Two sources can therefore give
    /// two columns one name. A client reads the columns by position, and each column keeps a distinct
    /// <see cref="DerivedColumnSchema.RowKey"/>, so no cell is lost.</para>
    /// <para>
    /// <b>Row keys.</b> A single-source query streams rows keyed by bare column name, so the key is the
    /// name. A multi-source query (any join, or extra table alongside a derived/subquery source) is
    /// emitted by the join executor, which keys every cell as <c>{alias}.{column}</c> via
    /// <see cref="QueryRowNameResolver.FormatQualifiedKey"/>; the row key must be that key or a lookup
    /// would silently miss and encode null. Such a column also records its
    /// <see cref="DerivedColumnSchema.SourceAlias"/>, and a derived table over it maps a reference to the
    /// row key through <see cref="BoundDerivedTableSource.RowKeyOf"/>.</para>
    /// <para>
    /// The discriminator is <see cref="QueryRowNameResolver.UsesQualifiedRowKeys"/> — the convention the
    /// rows are actually keyed by — and deliberately not <see cref="BoundSelectQuery.IsMultiSource"/>,
    /// which routes execution to the join path but is also true for the single-derived-source shape a
    /// view expands into. That shape keys its rows bare, so qualifying its row keys named cells no row
    /// had and sent every cell of <c>SELECT * FROM a_view</c> as null over the wire while the in-process
    /// cursor was correct.
    /// </para>
    /// <para>
    /// <b>Order.</b> The columns follow the sources in the order the FROM clause writes them, as in
    /// PostgreSQL (see <see cref="SourcesInWrittenOrder"/>). The bound source lists cannot give that order:
    /// a <c>RIGHT JOIN</c> is bound with its operands swapped, and tables and derived tables are bound
    /// into two separate lists.</para>
    /// </summary>
    /// <summary>
    /// The columns that a <c>*</c> in the select list of <paramref name="bound"/> puts out, in order, each
    /// with the row key of its cell. The binder reads this to resolve an ORDER BY position at or after a
    /// <c>*</c> (see <see cref="OrderByItem.OutputPosition"/>).
    /// </summary>
    internal static List<DerivedColumnSchema> ExpandStar(BoundSelectQuery bound)
    {
        List<DerivedColumnSchema> columns = [];
        ExpandAllFields(bound, new QueryRowNameResolver(bound.Sources, bound.DerivedSources), columns);
        return columns;
    }

    /// <summary>
    /// Whether a <c>*</c> over the table shows <paramref name="column"/>: a column that a schema change
    /// is still adding or already dropping is not readable, so a <c>*</c> does not show it. A
    /// <c>t.*</c> uses the same rule (<see cref="QualifiedStarExpander"/>), so both list the same columns.
    /// </summary>
    internal static bool ShowsInStar(TableColumnSchema column) => SchemaElementStateRules.IsReadable(column);

    /// <summary>
    /// Whether a <c>*</c> over the derived table shows <paramref name="column"/>: the internal columns
    /// of a windowed SELECT are read by name only, so a <c>*</c> never shows them. A <c>t.*</c> uses the
    /// same rule (<see cref="QualifiedStarExpander"/>).
    /// </summary>
    internal static bool ShowsInStar(DerivedColumnSchema column) => !column.Hidden;

    private static void ExpandAllFields(
        BoundSelectQuery innerBound, QueryRowNameResolver resolver, List<DerivedColumnSchema> columns)
    {
        bool qualify = resolver.UsesQualifiedRowKeys();

        foreach (object source in SourcesInWrittenOrder(innerBound))
        {
            if (source is BoundTableSource table)
            {
                foreach (TableColumnSchema col in table.Layout.Columns ?? [])
                {
                    if (!ShowsInStar(col))
                        continue;

                    columns.Add(new DerivedColumnSchema(col.Name, col.Type)
                    {
                        RowKey = qualify ? QueryRowNameResolver.FormatQualifiedKey(table.Alias, col.Name) : col.Name,
                        SourceAlias = qualify ? table.Alias : null,
                        ElementType = col.ArrayElementType,
                    });
                }

                continue;
            }

            BoundDerivedTableSource derived = (BoundDerivedTableSource)source;

            // A derived table may itself declare two columns with one name; its rows tell them apart
            // by row key, so the expansion carries the key through rather than the shared name.
            foreach (DerivedColumnSchema col in derived.Columns)
            {
                if (!ShowsInStar(col))
                    continue;

                columns.Add(new DerivedColumnSchema(col.Name, col.Type)
                {
                    RowKey = qualify ? QueryRowNameResolver.FormatQualifiedKey(derived.Alias, col.RowKey) : col.RowKey,
                    SourceAlias = qualify ? derived.Alias : null,
                    ElementType = col.ElementType,
                });
            }
        }
    }

    /// <summary>
    /// Gives the first visible columns of a derived table the names of its column-alias list
    /// (<c>AS d(a, b)</c>, or a CTE's <c>name (a, b)</c>), and adds to <paramref name="innerRowKeys"/> the
    /// renames that move each renamed cell to its new key. A later column keeps its name, as in
    /// PostgreSQL. A new name that another column already has, or that the list gives two times, gets its
    /// own row key, so a reference to it is ambiguous rather than reading either column; PostgreSQL also
    /// accepts such a list.
    /// </summary>
    /// <exception cref="CamusDBException"><see cref="CamusDBErrorCodes.InvalidInput"/> when the list names
    /// more columns than the query has.</exception>
    internal static IReadOnlyList<DerivedColumnSchema> WithColumnAliases(
        IReadOnlyList<DerivedColumnSchema> columns,
        IReadOnlyList<string> aliases,
        string relation,
        ref (string InnerKey, string RowKey)[]? innerRowKeys)
    {
        int visible = 0;
        foreach (DerivedColumnSchema column in columns)
        {
            if (!column.Hidden)
                visible++;
        }

        if (aliases.Count > visible)
            throw new CamusDBException(
                CamusDBErrorCodes.InvalidInput,
                $"Relation '{relation}' has {visible} columns available but {aliases.Count} columns specified");

        // The inner key of a column whose cell an earlier rename already moves.
        Dictionary<string, string> innerKeyOf = new(StringComparer.OrdinalIgnoreCase);
        if (innerRowKeys is not null)
        {
            foreach ((string innerKey, string rowKey) in innerRowKeys)
                innerKeyOf[rowKey] = innerKey;
        }

        // Which columns are renamed, by position among all columns.
        bool[] renamedAt = new bool[columns.Count];
        for (int i = 0, seen = 0; i < columns.Count && seen < aliases.Count; i++)
        {
            if (columns[i].Hidden)
                continue;

            renamedAt[i] = true;
            seen++;
        }

        HashSet<string> taken = new(columns.Count, StringComparer.OrdinalIgnoreCase);
        for (int i = 0; i < columns.Count; i++)
        {
            if (!renamedAt[i])
                taken.Add(columns[i].RowKey);
        }

        List<DerivedColumnSchema> result = new(columns.Count);
        List<(string InnerKey, string RowKey)> renames = new(columns.Count);
        int next = 0;

        for (int i = 0; i < columns.Count; i++)
        {
            DerivedColumnSchema column = columns[i];
            string innerKey = innerKeyOf.TryGetValue(column.RowKey, out string? earlier) ? earlier : column.RowKey;

            if (!renamedAt[i])
            {
                if (!string.Equals(innerKey, column.RowKey, StringComparison.OrdinalIgnoreCase))
                    renames.Add((innerKey, column.RowKey));

                result.Add(column);
                continue;
            }

            string name = aliases[next++];
            string rowKey = name;

            if (!taken.Add(rowKey))
            {
                rowKey = $"{name}$dup{i}";

                while (!taken.Add(rowKey))
                    rowKey += "_";
            }

            if (!string.Equals(innerKey, rowKey, StringComparison.OrdinalIgnoreCase))
                renames.Add((innerKey, rowKey));

            result.Add(column with { Name = name, RowKey = rowKey, SourceAlias = null });
        }

        innerRowKeys = renames.Count == 0 ? null : renames.ToArray();
        return result;
    }

    /// <summary>
    /// Gives each column of a derived table a row key with no <c>.</c> in it, and returns in
    /// <paramref name="innerRowKeys"/> the renames from the old keys, or null when no key changes (every
    /// derived table except one over a <c>*</c> of a join).
    ///
    /// <para><b>Why.</b> A <c>*</c> over a join keys each cell of its rows as <c>{alias}.{column}</c>.
    /// A join that reads the derived table qualifies a key only when the key has no <c>.</c> (see
    /// <see cref="QueryRowMerger.BuildQualifiedLayout"/>), so such a cell kept the key of the inner
    /// source: the outer query looked for <c>x.j1.id</c> and found nothing, and a table of the outer
    /// join with the alias <c>j1</c> could overwrite the cell. With a plain key the derived table acts
    /// like any other.</para>
    ///
    /// <para>A column keeps its name as its key when no other column has that key; otherwise it gets
    /// <c>{name}$dup{ordinal}</c>, as <see cref="QueryProjectionResolver.GetRowKeys"/> does for a select
    /// list. A key with no <c>.</c> never changes, so a derived table of any other shape is unchanged.</para>
    /// </summary>
    internal static IReadOnlyList<DerivedColumnSchema> WithPlainRowKeys(
        IReadOnlyList<DerivedColumnSchema> columns,
        out (string InnerKey, string RowKey)[]? innerRowKeys)
    {
        innerRowKeys = null;
        int qualified = 0;

        foreach (DerivedColumnSchema column in columns)
        {
            if (column.RowKey.Contains('.'))
                qualified++;
        }

        if (qualified == 0)
            return columns;

        HashSet<string> taken = new(columns.Count, StringComparer.OrdinalIgnoreCase);

        foreach (DerivedColumnSchema column in columns)
        {
            if (!column.RowKey.Contains('.'))
                taken.Add(column.RowKey);
        }

        List<DerivedColumnSchema> renamed = new(columns.Count);
        (string InnerKey, string RowKey)[] renames = new (string, string)[qualified];
        int next = 0;

        for (int i = 0; i < columns.Count; i++)
        {
            DerivedColumnSchema column = columns[i];

            if (!column.RowKey.Contains('.'))
            {
                renamed.Add(column);
                continue;
            }

            string rowKey = column.Name;

            if (!taken.Add(rowKey))
            {
                rowKey = $"{column.Name}$dup{i}";

                while (!taken.Add(rowKey))
                    rowKey += "_";
            }

            renames[next++] = (column.RowKey, rowKey);
            renamed.Add(column with { RowKey = rowKey, SourceAlias = null });
        }

        innerRowKeys = renames;
        return renamed;
    }

    /// <summary>
    /// The bound sources of <paramref name="innerBound"/> in the order that its FROM clause writes them.
    /// The walk follows <see cref="SelectQuery.Source"/>, and visits the operands of a join that was
    /// written as a <c>RIGHT JOIN</c> (<see cref="JoinSource.OperandsSwapped"/>) right first. Each leaf is
    /// matched to its bound source by reference. A bound source that the walk does not reach keeps its
    /// place after the others, tables before derived tables, so no column is ever dropped.
    ///
    /// <para>The walk uses a stack, not recursion, because the depth of a join tree is the number of
    /// its sources.</para>
    /// </summary>
    private static List<object> SourcesInWrittenOrder(BoundSelectQuery innerBound)
    {
        int count = innerBound.Sources.Count + innerBound.DerivedSources.Count;
        List<object> ordered = new(count);
        HashSet<object> placed = new(ReferenceEqualityComparer.Instance);

        Stack<QuerySource> pending = new();
        pending.Push(innerBound.Query.Source);

        while (pending.Count > 0)
        {
            QuerySource current = pending.Pop();

            if (current is JoinSource join)
            {
                // Pushed in reverse, so the operand written first is visited first.
                pending.Push(join.OperandsSwapped ? join.Left : join.Right);
                pending.Push(join.OperandsSwapped ? join.Right : join.Left);
                continue;
            }

            object? bound = null;

            foreach (BoundTableSource table in innerBound.Sources)
            {
                if (ReferenceEquals(table.Source, current))
                {
                    bound = table;
                    break;
                }
            }

            if (bound is null)
            {
                foreach (BoundDerivedTableSource derived in innerBound.DerivedSources)
                {
                    if (ReferenceEquals(derived.Source, current))
                    {
                        bound = derived;
                        break;
                    }
                }
            }

            if (bound is not null && placed.Add(bound))
                ordered.Add(bound);
        }

        if (ordered.Count == count)
            return ordered;

        foreach (BoundTableSource table in innerBound.Sources)
        {
            if (placed.Add(table))
                ordered.Add(table);
        }

        foreach (BoundDerivedTableSource derived in innerBound.DerivedSources)
        {
            if (placed.Add(derived))
                ordered.Add(derived);
        }

        return ordered;
    }

    /// <summary>
    /// Builds the output schema for a FROM-less SELECT from its projection AST nodes and its one
    /// evaluated row. A column has the type of its value.
    ///
    /// <para>A NULL value has no type of its own. Then the column takes the static type of the evaluated
    /// expression in <paramref name="resolvedProjections"/>, where each uncorrelated subquery is already
    /// folded: a scalar subquery with no row is a NULL that keeps the type of the subquery column, so
    /// <c>SELECT (SELECT v FROM em WHERE id = 1)</c> declares the type of <c>v</c>, as in PostgreSQL. A NULL
    /// literal has no static type and keeps the String fallback.</para>
    /// </summary>
    public static IReadOnlyList<DerivedColumnSchema> BuildFromless(
        IReadOnlyList<NodeAst> projections,
        IReadOnlyDictionary<string, ColumnValue> evaluatedRow,
        IReadOnlyList<NodeAst>? resolvedProjections = null)
    {
        List<DerivedColumnSchema> columns = new(projections.Count);
        string[] rowKeys = QueryProjectionResolver.GetRowKeys(projections);

        for (int i = 0; i < projections.Count; i++)
        {
            NodeAst projection = projections[i];
            string name = QueryProjectionResolver.GetOutputNameFromProjectionExpression(projection, i);

            evaluatedRow.TryGetValue(rowKeys[i], out ColumnValue? val);

            ColumnType type;
            ColumnType? elementType = null;

            if (val is not null && val.Type != ColumnType.Null)
            {
                type = val.Type;

                // The one row is already evaluated, so an array's element type is known from its value.
                if (type == ColumnType.Array)
                    elementType = val.ArrayElementType;
            }
            else if (resolvedProjections?[i] is { } resolved
                && DeclaredFromlessType(resolved) is { Type: not ColumnType.Null } declared)
            {
                type = declared.Type;

                if (type == ColumnType.Array && declared.ElementType != ColumnType.Null)
                    elementType = declared.ElementType;
            }
            else
            {
                type = ColumnType.String;
            }

            columns.Add(new DerivedColumnSchema(name, type)
            {
                RowKey = rowKeys[i],
                ElementType = elementType,
            });
        }

        return columns;
    }

    /// <summary>
    /// The static type of an evaluated FROM-less projection. A NULL that replaces a scalar subquery gives
    /// the declared type of the subquery column, which the static rules can lack (an aggregate). A sequence
    /// function call gives the type its function declares, because <c>setval</c> returns NULL when its
    /// value or <c>is_called</c> argument is NULL, and a parameter there has no static type. Any other
    /// expression gives its type under the static rules.
    /// </summary>
    private static ExpressionType? DeclaredFromlessType(NodeAst resolved)
    {
        NodeAst target = QueryExpressionClassifier.UnwrapAlias(resolved);

        if (target.nodeType == NodeType.Null)
            return SubqueryResultTypes.DeclaredTypeOf(target);

        if (SequenceStatementBinder.IsSequenceCall(target))
            return new ExpressionType(ScalarFunctionEvaluator.InferReturnType(target.leftAst!.yytext!.ToLowerInvariant(), []));

        return ConditionalResultTypes.TypeOf(resolved, lookup: null);
    }

    /// <summary>
    /// The declared type of the column of a scalar subquery, recorded by <see cref="SubqueryResultTypes"/>,
    /// or null for any other node. Two nodes carry it:
    /// <list type="bullet">
    /// <item>The NULL that replaces an uncorrelated scalar subquery with no value. A stored definition binds
    /// every uncorrelated scalar subquery to such a NULL.</item>
    /// <item>The <see cref="NodeType.ExprScalarSubquery"/> that stays in the tree for a correlated subquery,
    /// which runs for each outer row. Its declared type comes from the schema builder when the static rules
    /// give none, as for an aggregate body such as <c>MAX(v)</c>. Without it, <c>CREATE TABLE … AS SELECT</c>
    /// and a materialized view declared a String column for an Int64 value and then refused to store the
    /// value.</item>
    /// </list>
    /// </summary>
    private static ExpressionType? RecordedSubqueryType(NodeAst target) =>
        target.nodeType is NodeType.Null or NodeType.ExprScalarSubquery or NodeType.Placeholder
            ? SubqueryResultTypes.DeclaredTypeOf(target)
            : null;

    private static ColumnType InferType(
        NodeAst expression,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        NodeAst target = QueryExpressionClassifier.UnwrapAlias(expression);

        // Compound aggregate check is hoisted before nodeType dispatch so arithmetic-topped
        // compounds (ExprAdd, ExprDiv, …) are also handled — not just ExprFuncCall-wrapped ones.
        if (QueryExpressionClassifier.IsCompoundAggregateProjection(target))
            return InferCompoundAggregateType(target, innerBound, innerResolver, parameters);

        if (target.nodeType == NodeType.BytesLiteral)
            return ColumnType.Bytes;

        // A scalar subquery keeps the declared type of its column, so the column has that type and not
        // the String fallback. The hidden placeholder of an outer value in a correlated body (a LATERAL
        // derived table) keeps the type of its outer column the same way. See RecordedSubqueryType.
        if (RecordedSubqueryType(target) is { } recorded)
            return recorded.Type;

        // A statement parameter has the type of its value, when the caller gave the values.
        if (target.nodeType == NodeType.Placeholder
            && target.yytext is { } placeholder
            && parameters is not null
            && parameters.TryGetValue(placeholder, out ColumnValue? value)
            && value.Type != ColumnType.Null)
        {
            return value.Type;
        }

        // A literal has the type its value evaluates to. `SELECT 1 FROM t` used to declare a String
        // column that carried Int64 cells; a set operation compares the declared types of its
        // operands, so `SELECT 1 FROM t UNION SELECT id FROM u` failed as String against Int64. A
        // NULL literal has no type of its own and keeps the String fallback, as PostgreSQL types an
        // unknown as text; a set operation reads a NULL literal as untyped before it gets here.
        switch (target.nodeType)
        {
            case NodeType.Integer:
                return ColumnType.Integer64;

            case NodeType.Float:
                return ColumnType.Float64;

            case NodeType.String:
                return ColumnType.String;
        }

        if (target.nodeType == NodeType.Identifier && target.yytext is not null)
        {
            string lookupKey = innerResolver.ResolveRowLookupKey(target.yytext);
            return ResolveColumnType(innerBound, lookupKey, target.yytext);
        }

        // A CASE, COALESCE, IFNULL or IF whose result type the binding recorded has that type; the
        // evaluator widens every value to it (see ConditionalResultTypes). The record is on the
        // binding's own resolver, not on the fresh one Build makes for name lookups.
        if (innerBound.RowNames.TryGetConditionalResultType(target, out ExpressionType conditional)
            && conditional.Type != ColumnType.Null)
            return conditional.Type;

        if (target.nodeType == NodeType.ExprFuncCall)
        {
            if (QueryExpressionClassifier.IsAggregateProjection(target))
                return InferAggregateType(target, innerBound, innerResolver, parameters);

            string funcName = target.leftAst!.yytext!.ToLowerInvariant();

            if (ScalarFunctionEvaluator.IsRegisteredScalarFunction(funcName))
                return InferScalarFunctionType(funcName, target.rightAst, innerBound, innerResolver, parameters);

            return ColumnType.String;
        }

        // Plain arithmetic: the rule the evaluator applies (TemporalArithmetic.ArithmeticResultType),
        // so a CTAS column or client metadata has the type the value will have. An operand whose type
        // is not statically known keeps the String fallback.
        if (target.nodeType is NodeType.ExprAdd or NodeType.ExprSub or NodeType.ExprMult or NodeType.ExprDiv
            && target.leftAst is not null && target.rightAst is not null)
        {
            // `jsonb - key` removes a key or an element and stays a document.
            if (target.nodeType == NodeType.ExprSub && InferArgType(target.leftAst, innerBound, innerResolver, parameters) == ColumnType.Jsonb)
                return ColumnType.Jsonb;

            return TemporalArithmetic.ArithmeticResultType(
                       target.nodeType,
                       InferArgType(target.leftAst, innerBound, innerResolver, parameters),
                       InferArgType(target.rightAst, innerBound, innerResolver, parameters))
                   ?? ColumnType.String;
        }

        // Concatenation and the bitwise operators: the evaluator's own type table. As for arithmetic,
        // a pair the evaluator would refuse, or an operand of unknown type, keeps the String fallback.
        if (target.nodeType is NodeType.ExprConcat or NodeType.ExprBitAnd or NodeType.ExprBitOr
                or NodeType.ExprBitXor or NodeType.ExprShiftLeft or NodeType.ExprShiftRight
            && target.leftAst is not null && target.rightAst is not null)
        {
            return ConcatAndBitwiseOperators.ResultType(
                       target.nodeType,
                       InferArgType(target.leftAst, innerBound, innerResolver, parameters),
                       InferArgType(target.rightAst, innerBound, innerResolver, parameters))
                   ?? ColumnType.String;
        }

        if (target.nodeType == NodeType.ExprBitNot && target.leftAst is not null)
        {
            return ConcatAndBitwiseOperators.ResultType(
                       NodeType.ExprBitNot,
                       InferArgType(target.leftAst, innerBound, innerResolver, parameters),
                       ColumnType.Null)
                   ?? ColumnType.String;
        }

        if (target.nodeType == NodeType.ExprCast)
            return CastScalarFunctions.InferCastReturnType(target.rightAst!);

        if (target.nodeType == NodeType.ExprCase)
            return InferCaseType(target, innerBound, innerResolver, parameters);

        if (target.nodeType == NodeType.ExprSubscript)
            return InferSubscriptType(target.leftAst!, innerBound, innerResolver, parameters);

        // Unary minus keeps its operand's type: a number or an interval.
        if (target.nodeType == NodeType.ExprNegate)
            return InferType(target.leftAst!, innerBound, innerResolver, parameters);

        if (IsBooleanResult(target.nodeType))
            return ColumnType.Bool;

        // ARRAY[…] always evaluates to an array (or fails), whatever its elements are. Its element
        // type is resolved separately, by InferArrayElementType.
        if (target.nodeType == NodeType.ArrayLiteral)
            return ColumnType.Array;

        return ColumnType.String;
    }

    /// <summary>
    /// True for an expression whose value is always a Boolean or NULL: a comparison, a logical
    /// operator, a truth test, a pattern match, a membership or quantified test, an <c>EXISTS</c>, and a
    /// Boolean literal. The evaluator returns <see cref="ColumnType.Bool"/> for each of them, so the
    /// declared type must be Bool too. Without this, <c>SELECT n &gt; 0 AS positive</c> (and the same
    /// item in a RETURNING list) declared a String column that carried Bool cells, and a client that
    /// reads values by the declared type got the wrong type, even for a result with no rows.
    /// </summary>
    internal static bool IsBooleanResult(NodeType nodeType) => nodeType is
        NodeType.Bool or
        NodeType.ExprEquals or NodeType.ExprNotEquals or
        NodeType.ExprLessThan or NodeType.ExprGreaterThan or
        NodeType.ExprLessEqualsThan or NodeType.ExprGreaterEqualsThan or
        NodeType.ExprIsDistinctFrom or
        NodeType.ExprBetween or
        NodeType.ExprAnd or NodeType.ExprOr or NodeType.ExprNot or
        NodeType.ExprIsNull or NodeType.ExprIsNotNull or
        NodeType.ExprIsTrue or NodeType.ExprIsNotTrue or NodeType.ExprIsFalse or NodeType.ExprIsNotFalse or
        NodeType.ExprLike or NodeType.ExprILike or
        NodeType.ExprRegexMatch or NodeType.ExprRegexMatchCi or NodeType.ExprRegexNotMatch or NodeType.ExprRegexNotMatchCi or
        NodeType.ExprInMembership or NodeType.ExprNotInMembership or
        NodeType.ExprInSubquery or NodeType.ExprNotInSubquery or
        NodeType.ExprExistsSubquery or NodeType.ExprExistsCorrelated or
        NodeType.ExprQuantifiedComparison;

    /// <summary>
    /// The return type of a scalar function call. The argument types decide it for a type-polymorphic
    /// function: <c>abs(p)</c> is NUMERIC for a NUMERIC argument and Integer64 for an integer one.
    /// <para>An argument this builder cannot type (a scalar subquery, for one) reads as String, and a
    /// function whose inference refuses a type mix (COALESCE of String and Integer64) would then fail
    /// the whole query while building metadata, although the row values are fine. Such a refusal falls
    /// back to the argument-free inference, the declaration hint this builder gave before it passed
    /// argument types; evaluation still reports a real type error for the row.</para>
    /// </summary>
    private static ColumnType InferScalarFunctionType(
        string funcName,
        NodeAst? argumentList,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        try
        {
            return ScalarFunctionEvaluator.InferReturnType(funcName, InferArgListTypes(argumentList, innerBound, innerResolver, parameters));
        }
        catch (CamusDBException)
        {
            return ScalarFunctionEvaluator.InferReturnType(funcName, []);
        }
    }

    /// <summary>
    /// The static type of <c>array[index]</c> is the array's element type. It is known for an array
    /// column of a base table (its declared element type) and for an <c>ARRAY[…]</c> literal (the
    /// common type of its elements, the type evaluation converts them to). For any other operand
    /// the type is only known per row, so this falls back to <see cref="ColumnType.String"/>, like the
    /// other expressions this builder cannot type statically.
    /// </summary>
    private static ColumnType InferSubscriptType(
        NodeAst arrayOperand,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        if (arrayOperand.nodeType == NodeType.Identifier && arrayOperand.yytext is not null)
        {
            string lookupKey = innerResolver.ResolveRowLookupKey(arrayOperand.yytext);

            foreach (BoundTableSource source in innerBound.Sources)
            {
                foreach (TableColumnSchema column in source.Layout.Columns ?? [])
                {
                    if (column.Type == ColumnType.Array
                        && SchemaElementStateRules.IsReadable(column)
                        && (lookupKey == column.Name || MatchesQualifiedKey(lookupKey, source.Alias, column.Name)))
                        return column.ArrayElementType ?? ColumnType.String;
                }
            }

            return ColumnType.String;
        }

        if (arrayOperand.nodeType == NodeType.ExprFuncCall && arrayOperand.leftAst?.yytext is { } functionName)
            return ScalarFunctionEvaluator.InferArrayElementType(functionName) ?? ColumnType.String;

        if (arrayOperand.nodeType == NodeType.ArrayLiteral)
            return InferArrayLiteralElementType(arrayOperand, innerBound) ?? ColumnType.String;

        return ColumnType.String;
    }

    /// <summary>
    /// The element type an <c>ARRAY[…]</c> literal evaluates to, when the statement shows the type of
    /// every element: the common type of the elements (<see cref="ArrayLiteralTypes"/>), the type the
    /// evaluator converts every element to. Null when an element's type is not known (a placeholder,
    /// a call whose type comes from its value): that element can still widen the type, so a transport
    /// reads it off the evaluated value instead. An empty or all-NULL literal is null too: it evaluates
    /// with no element type.
    /// </summary>
    private static ColumnType? InferArrayLiteralElementType(NodeAst arrayLiteral, BoundSelectQuery innerBound) =>
        ArrayLiteralTypes.DeclaredElementType(arrayLiteral, ConditionalResultTypes.LookupFor(innerBound, excludeOutputAliases: false));

    /// <summary>
    /// The static type of a CASE, for derived-table and client column metadata.
    ///
    /// <para>When every result branch (each THEN, and the ELSE) has a numeric type, the type is their
    /// arithmetic supertype (<see cref="MixedNumericComparison.ArithmeticResultType"/>), as in Spanner:
    /// <c>CASE WHEN c THEN p ELSE 0 END</c> on a NUMERIC <c>p</c> is NUMERIC. A NULL branch does not
    /// count. A derived table widens each cell to this type (<see cref="NumericWidening"/>), so the
    /// type must be the widest branch type: a narrower one would let a join plan a hash key for a
    /// column whose cells have two types.</para>
    ///
    /// <para>Otherwise the type is that of a representative branch: the ELSE result, else the first
    /// WHEN's result, falling back to <see cref="ColumnType.String"/> when neither yields a known type.
    /// Such a type is only a declaration hint. A CASE in a bound statement does not get here: the
    /// binding records its result type (<see cref="ConditionalResultTypes"/>), and
    /// <see cref="InferType"/> returns that first. This path types a CASE the binding could not type,
    /// such as one whose branches are all function calls.</para>
    /// </summary>
    private static ColumnType InferCaseType(
        NodeAst caseNode,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        NodeAst? elseResult = caseNode.extendedOne;
        NodeAst? firstThen = null;
        ColumnType? numeric = null;
        bool allNumeric = true;

        // InferArgType, not InferType: it types a literal branch (ELSE 0), which InferType leaves as String.
        void Fold(NodeAst result)
        {
            ColumnType type = InferArgType(result, innerBound, innerResolver, parameters);
            if (type == ColumnType.Null || !allNumeric)
                return;

            if (!MixedNumericComparison.IsNumeric(type))
            {
                allNumeric = false;
                return;
            }

            numeric = numeric is { } current ? MixedNumericComparison.ArithmeticResultType(current, type) : type;
        }

        if (caseNode.rightAst is not null)
        {
            foreach (NodeAst clause in CamusDB.Core.CommandsExecutor.Controllers.DML.SQLExecutorBaseCreator
                         .EnumerateWhenClauses(caseNode.rightAst))
            {
                firstThen ??= clause.rightAst;
                if (clause.rightAst is not null)
                    Fold(clause.rightAst);
            }
        }

        if (elseResult is not null)
            Fold(elseResult);

        if (allNumeric && numeric is { } widest)
            return widest;

        NodeAst? representative = elseResult ?? firstThen;
        return representative is null
            ? ColumnType.String
            : InferType(representative, innerBound, innerResolver, parameters);
    }

    /// <summary>
    /// Infers the return type of a compound aggregate expression (aggregate nested inside a
    /// non-aggregate node). Two shapes are handled:
    /// <list type="bullet">
    ///   <item>Scalar function wrapper such as <c>COALESCE(SUM(x), 0)</c>: collects the inferred
    ///     type of each argument and forwards them to
    ///     <see cref="ScalarFunctionEvaluator.InferReturnType"/> so the outer function returns
    ///     the real type instead of <see cref="ColumnType.Null"/>.</item>
    ///   <item>Arithmetic binary op such as <c>SUM(a)+1</c> or <c>SUM(a)/SUM(b)</c>: infers
    ///     both operand types and returns the wider numeric type.</item>
    /// </list>
    /// </summary>
    private static ColumnType InferCompoundAggregateType(
        NodeAst target,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        if (target.nodeType == NodeType.ExprFuncCall)
        {
            string funcName = target.leftAst!.yytext!.ToLowerInvariant();
            if (ScalarFunctionEvaluator.IsRegisteredScalarFunction(funcName))
            {
                ColumnType[] argTypes = InferArgListTypes(target.rightAst, innerBound, innerResolver, parameters);
                return ScalarFunctionEvaluator.InferReturnType(funcName, argTypes);
            }

            return ColumnType.String;
        }

        // Arithmetic binary op: return the wider numeric type of both operands.
        ColumnType left  = target.leftAst  is not null ? InferArgType(target.leftAst,  innerBound, innerResolver, parameters) : ColumnType.Null;
        ColumnType right = target.rightAst is not null ? InferArgType(target.rightAst, innerBound, innerResolver, parameters) : ColumnType.Null;
        return WiderNumericType(left, right);
    }

    private static ColumnType InferAggregateType(
        NodeAst funcCall,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        string funcName = funcCall.leftAst!.yytext!.ToLowerInvariant();

        return funcName switch
        {
            "count" => ColumnType.Integer64,
            "sum" => InferAggregateArgumentType(funcCall, innerBound, innerResolver, parameters, fallback: ColumnType.Float64),
            // AVG of NUMERIC stays NUMERIC (Spanner); every other average is Float64, as the
            // aggregator computes it (an integer average is never an integer).
            "avg" => InferAggregateArgumentType(funcCall, innerBound, innerResolver, parameters, fallback: ColumnType.Float64) == ColumnType.Numeric
                ? ColumnType.Numeric
                : ColumnType.Float64,
            "min" or "max" => InferAggregateArgumentType(funcCall, innerBound, innerResolver, parameters, fallback: ColumnType.String),
            // A state aggregate declares its result: the return type of its Finish method.
            _ when AggregateFunctionCatalog.IsStateAggregate(funcName) => AggregateFunctionCatalog.ResolveStateAggregate(funcName).ReturnType,
            _ => ColumnType.String,
        };
    }

    private static ColumnType InferAggregateArgumentType(
        NodeAst funcCall,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters,
        ColumnType fallback)
    {
        if (funcCall.rightAst is null)
            return fallback;

        NodeAst argument = funcCall.rightAst.nodeType == NodeType.ExprArgumentList
            ? funcCall.rightAst.leftAst ?? funcCall.rightAst
            : funcCall.rightAst;

        if (argument.nodeType == NodeType.ExprAllFields)
            return ColumnType.Integer64;

        return InferType(argument, innerBound, innerResolver, parameters);
    }

    /// <summary>
    /// Collects the inferred <see cref="ColumnType"/> for each argument in a function's argument
    /// list. Used to pass real argument types to <see cref="ScalarFunctionEvaluator.InferReturnType"/>
    /// for compound-aggregate expressions so the outer function (e.g. COALESCE) does not receive an
    /// empty list and fall back to <see cref="ColumnType.Null"/>.
    /// </summary>
    private static ColumnType[] InferArgListTypes(
        NodeAst? argList,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        if (argList is null)
            return [];

        List<ColumnType> types = new();
        CollectArgTypes(argList, innerBound, innerResolver, parameters, types);
        return types.ToArray();
    }

    private static void CollectArgTypes(
        NodeAst argNode,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters,
        List<ColumnType> types)
    {
        if (argNode.nodeType == NodeType.ExprArgumentList)
        {
            if (argNode.leftAst is not null)
                CollectArgTypes(argNode.leftAst, innerBound, innerResolver, parameters, types);

            if (argNode.rightAst is not null)
                CollectArgTypes(argNode.rightAst, innerBound, innerResolver, parameters, types);

            return;
        }

        types.Add(InferArgType(argNode, innerBound, innerResolver, parameters));
    }

    /// <summary>
    /// Infers the <see cref="ColumnType"/> of a single expression node when it appears as a
    /// function argument or arithmetic operand. Fast-paths for literals and identifiers avoid
    /// re-entering the compound-aggregate logic; the default case delegates to
    /// <see cref="InferType"/> so nested compounds (e.g. COALESCE inside another COALESCE)
    /// and bare aggregate calls are resolved correctly.
    /// </summary>
    private static ColumnType InferArgType(
        NodeAst arg,
        BoundSelectQuery innerBound,
        QueryRowNameResolver innerResolver,
        IReadOnlyDictionary<string, ColumnValue>? parameters)
    {
        return arg.nodeType switch
        {
            NodeType.Integer    => ColumnType.Integer64,
            NodeType.Float      => ColumnType.Float64,
            NodeType.String     => ColumnType.String,
            NodeType.Bool       => ColumnType.Bool,
            NodeType.Null       => SubqueryResultTypes.DeclaredTypeOf(arg)?.Type ?? ColumnType.Null,
            NodeType.Identifier => arg.yytext is not null
                ? ResolveColumnType(innerBound, innerResolver.ResolveRowLookupKey(arg.yytext), arg.yytext)
                : ColumnType.String,
            // All other nodes (bare aggregates, compounds, scalar funcs, casts) go through
            // InferType so type inference is consistent and recursive.
            _ => InferType(arg, innerBound, innerResolver, parameters),
        };
    }

    /// <summary>
    /// Returns the wider of two types for arithmetic inference. Two numeric operands follow the
    /// evaluator's rule (<see cref="MixedNumericComparison.ArithmeticResultType"/>); otherwise the
    /// looser legacy order applies: Float64 &gt; Float32 &gt; Integer64, then String.
    /// </summary>
    private static ColumnType WiderNumericType(ColumnType a, ColumnType b)
    {
        if (MixedNumericComparison.ArithmeticResultType(a, b) is { } exact) return exact;
        if (a == ColumnType.Float64 || b == ColumnType.Float64) return ColumnType.Float64;
        if (a == ColumnType.Float32 || b == ColumnType.Float32) return ColumnType.Float32;
        if (a == ColumnType.Integer64 || b == ColumnType.Integer64) return ColumnType.Integer64;
        return ColumnType.String;
    }

    /// <summary>
    /// Resolves the declared <see cref="ColumnType"/> for an identifier projection. <paramref name="lookupKey"/>
    /// is the resolver's authoritative row-key form: the bare column name for a single-source query, and the
    /// <c>alias.column</c> qualified form for any join (see <see cref="QueryRowNameResolver.UsesQualifiedRowKeys"/>).
    /// The physical-source match must therefore compare against <em>both</em> the bare name and the
    /// alias-qualified name — comparing only the bare <c>column.Name</c> makes every join-projected column fall
    /// through to <see cref="ColumnType.String"/>, which silently mis-declares non-self-describing wire forms
    /// (uuid, bytes) and breaks type-driven client decoding even though the row payload is correct.
    /// </summary>
    private static ColumnType ResolveColumnType(BoundSelectQuery innerBound, string lookupKey, string originalIdentifier)
    {
        foreach (BoundTableSource source in innerBound.Sources)
        {
            foreach (TableColumnSchema column in source.Layout.Columns ?? [])
            {
                if (!SchemaElementStateRules.IsReadable(column))
                    continue;

                if (lookupKey == column.Name || MatchesQualifiedKey(lookupKey, source.Alias, column.Name))
                    return column.Type;
            }
        }

        if (innerBound.DerivedSources.Count > 0)
        {
            bool isQualified = TrySplitQualified(originalIdentifier, out string qualifier, out string bareName);

            foreach (BoundDerivedTableSource source in innerBound.DerivedSources)
            {
                if (source.FindColumnByLookupKey(lookupKey) is { } column)
                    return column.Type;

                // The qualifier names the derived table. Two derived tables of a join can have a column of
                // the same name, so a match on the name alone gave a1.c3 the type of a0.c3.
                if (isQualified && string.Equals(qualifier, source.Alias, StringComparison.OrdinalIgnoreCase) && source.HasColumn(bareName))
                    return source.GetColumnType(bareName);
            }
        }

        return ColumnType.String;
    }

    /// <summary>
    /// Allocation-free equivalent of <c>lookupKey == QueryRowNameResolver.FormatQualifiedKey(alias, columnName)</c>:
    /// an ordinal comparison against the <c>{alias}.{column}</c> form without materializing the qualified
    /// string. This runs once per scanned source column for every identifier projection on every query, so
    /// building the candidate key just to compare it dominated the schema-derivation allocation profile.
    /// </summary>
    private static bool MatchesQualifiedKey(string lookupKey, string alias, string columnName)
    {
        if (lookupKey.Length != alias.Length + 1 + columnName.Length)
            return false;

        return lookupKey[alias.Length] == '.'
            && lookupKey.AsSpan(0, alias.Length).SequenceEqual(alias)
            && lookupKey.AsSpan(alias.Length + 1).SequenceEqual(columnName);
    }

    private static bool TrySplitQualified(string identifier, out string alias, out string columnName)
    {
        int dotIndex = identifier.IndexOf('.');

        if (dotIndex <= 0 || dotIndex >= identifier.Length - 1)
        {
            alias = "";
            columnName = identifier;
            return false;
        }

        alias = identifier[..dotIndex];
        columnName = identifier[(dotIndex + 1)..];
        return true;
    }
}
