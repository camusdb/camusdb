/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.App.Models;

/// <summary>
/// Failure envelope shared by every dashboard endpoint. It matches the shape the rest of the HTTP
/// surface uses (<c>status</c> / <c>code</c> / <c>message</c>) so the browser can render one error
/// path, and so a card that is refused for privilege looks the same as one refused for any other
/// reason.
/// </summary>
public sealed class DashboardFailureResponse
{
    public string Status { get; set; } = "failed";

    public string? Code { get; set; }

    public string? Message { get; set; }
}

/// <summary>
/// Node identity plus the live load gauges, in one payload, because the page renders them as one
/// band and a second round trip would let the two halves disagree by a poll interval.
///
/// <para>Everything here is <b>node-local</b>. The load counters describe this process only, and the
/// readiness fields describe this node's own view of the cluster. Nothing is aggregated across
/// peers.</para>
/// </summary>
public sealed class DashboardSummaryResponse
{
    public string Status { get; set; } = "ok";

    // ── Identity ────────────────────────────────────────────────────────────
    public string LocalEndpoint { get; set; } = "";

    public string LocalRole { get; set; } = "";

    public bool Initialized { get; set; }

    public bool Ready { get; set; }

    public int HostedPartitions { get; set; }

    /// <summary>
    /// True while this node leads a partition with an open backfill-refusal episode or a failing
    /// snapshot rescue. Such a partition can still commit through its healthy quorum, so this is
    /// deliberately not a readiness condition — but it is the degraded state a probe cannot see.
    /// </summary>
    public bool CommitStalled { get; set; }

    public bool ClusterMode { get; set; }

    public bool AuthenticationEnabled { get; set; }

    /// <summary>The signed-in user the top bar names, or null with authentication off.</summary>
    public string? SignedInAs { get; set; }

    public string DataDirectory { get; set; } = "";

    public string Version { get; set; } = "";

    public long UptimeSeconds { get; set; }

    // ── Load ────────────────────────────────────────────────────────────────

    /// <summary>Foreground data requests executing right now, from <c>ForegroundRequestGauge</c>.</summary>
    public int InFlightRequests { get; set; }

    /// <summary>Explicit HTTP transactions currently open on this node.</summary>
    public int ActiveTransactions { get; set; }

    public int PreparedStatements { get; set; }

    public long PreparedStatementBytes { get; set; }

    /// <summary>
    /// The poll interval the page should use for this panel, from
    /// <c>CamusDBOptions.DashboardRefreshSeconds</c>, already clamped. Served rather than hardcoded
    /// in the script so an operator can slow a busy node down without shipping a new page.
    /// </summary>
    public int RefreshSeconds { get; set; }

    /// <summary>
    /// True when the caller is a superuser or holds MONITOR, or when authentication is off. The two
    /// privileged panels, metrics and slow queries, answer such a caller. The page can use it to skip
    /// requesting them rather than provoking a 403 it already knows is coming.
    /// </summary>
    public bool CanReadPrivileged { get; set; }
}

/// <summary>One aggregated instrument, as <c>SHOW ENGINE STATS</c> reports it.</summary>
/// <param name="Source">Meter that published it: <c>camusdb.server</c>, <c>kommander</c> or <c>kahuna</c>.</param>
/// <param name="Metric">Instrument name, e.g. <c>camus.request.count</c>.</param>
/// <param name="Tags">Canonical tag string, empty when the instrument carries no tags.</param>
/// <param name="Kind">counter, histogram or gauge.</param>
/// <param name="Count">Number of samples recorded.</param>
/// <param name="Total">Sum, for a counter or histogram. Null for a gauge.</param>
/// <param name="Min">Smallest sample. Histogram only.</param>
/// <param name="Max">Largest sample. Histogram only.</param>
/// <param name="Last">Most recent sample, or the gauge's instantaneous value.</param>
public sealed record DashboardMetricRow(
    string Source,
    string Metric,
    string Tags,
    string Kind,
    long Count,
    double? Total,
    double? Min,
    double? Max,
    double? Last);

/// <summary>
/// The curated instrument set for the engine panel.
///
/// <para><b>Values are raw and cumulative.</b> The collector accumulates from process start and has
/// no reset, and the server holds no previous sample, so it cannot compute a rate. The browser keeps
/// the last sample per instrument and divides by the elapsed monotonic time. That is why
/// <see cref="MonotonicMs"/> is here: a wall clock can step, and a rate computed across a step is
/// wrong.</para>
/// </summary>
public sealed class DashboardMetricsResponse
{
    public string Status { get; set; } = "ok";

    /// <summary>
    /// False when <c>engine_metrics_enabled</c> is off. The row list is then empty. This is reported
    /// as a state rather than an error, because an empty list alone cannot be told apart from a node
    /// that has simply recorded nothing yet.
    /// </summary>
    public bool MetricsEnabled { get; set; }

    /// <summary>The node these numbers belong to. They are never cluster-wide.</summary>
    public string Node { get; set; } = "";

    /// <summary>Wall clock of the sample, for display only.</summary>
    public long SampledAtUnixMs { get; set; }

    /// <summary>Monotonic reading of the same instant. Compute every rate against this, not the clock.</summary>
    public long MonotonicMs { get; set; }

    /// <summary>Instruments dropped by the row cap, so a truncated panel never reads as a complete one.</summary>
    public int Omitted { get; set; }

    public List<DashboardMetricRow> Rows { get; set; } = new();
}

/// <summary>One database as the registry knows it. Reading this opens no database.</summary>
public sealed class DashboardDatabaseRow
{
    public string Name { get; set; } = "";

    public string Id { get; set; } = "";

    /// <summary>Name of the database this one was branched from, or null for a root database.</summary>
    public string? BranchedFrom { get; set; }

    /// <summary>
    /// Whether this node currently holds an open descriptor for it.
    ///
    /// <para>False is an ordinary state, not a fault, and it covers two different histories: a
    /// database nobody has opened since the node started was never in memory at all, and one that
    /// idle eviction reclaimed is exactly the eviction policy working. The page must therefore say
    /// "not loaded" rather than "evicted", which would assert an event that may never have happened
    /// — and it must not colour either state as a warning.</para>
    /// </summary>
    public bool Resident { get; set; }
}

/// <summary>The registry list, filtered to what the caller may see.</summary>
public sealed class DashboardDatabasesResponse
{
    public string Status { get; set; } = "ok";

    public List<DashboardDatabaseRow> Databases { get; set; } = new();
}

/// <summary>One relation inside a database, for the drill-down panel.</summary>
public sealed class DashboardTableRow
{
    public string Name { get; set; } = "";

    public string Kind { get; set; } = "table";
}

/// <summary>
/// Tables of one database. Requested on an explicit click only — see the endpoint's summary for why
/// this must never join the refresh timer.
/// </summary>
public sealed class DashboardTablesResponse
{
    public string Status { get; set; } = "ok";

    public string Database { get; set; } = "";

    public List<DashboardTableRow> Tables { get; set; } = new();
}

/// <summary>One setting, as <c>SHOW VARIABLES</c> reports it, secrets already masked.</summary>
/// <param name="Name">The underscored YAML key.</param>
/// <param name="Value">Effective value, masked for a secret.</param>
/// <param name="Default">Built-in default.</param>
/// <param name="Source">Which layer supplied the value.</param>
/// <param name="Mutability">runtime or restart.</param>
/// <param name="Scope">cluster or node.</param>
public sealed record DashboardVariableRow(
    string Name,
    string? Value,
    string? Default,
    string Source,
    string Mutability,
    string Scope);

/// <summary>One entry of the live cluster-settings overlay.</summary>
public sealed record DashboardClusterSettingRow(string Name, string? Value);

/// <summary>
/// The configuration panel: what this engine was built with, and what the cluster overlay currently
/// changes. Superuser only, matching the bar on both underlying statements.
/// </summary>
public sealed class DashboardConfigResponse
{
    public string Status { get; set; } = "ok";

    public List<DashboardVariableRow> Variables { get; set; } = new();

    /// <summary>
    /// False on an engine composed without a cluster-settings service. The overlay list is then
    /// empty. Reported rather than thrown, because a throw would blank a panel over a condition that
    /// is not an error.
    /// </summary>
    public bool OverlayAvailable { get; set; }

    public List<DashboardClusterSettingRow> ClusterSettings { get; set; } = new();
}

/// <summary>
/// One recorded slow statement, as the panel draws it.
///
/// <para>The execution facts travel with the duration on purpose. A panel that showed only "4.2 s"
/// would send the reader to a SQL console to ask why, and by then the conditions that made the
/// statement slow are gone — which is the whole reason the log records them at the time.</para>
/// </summary>
public sealed record DashboardSlowQueryRow(
    long Seq,
    string StartedAt,
    double DurationMs,
    string Database,
    string? User,
    string Kind,
    long RowsReturned,
    long RowsRead,
    bool FullScan,
    bool Spilled,
    string Outcome,
    string? ErrorCode,
    bool Truncated,
    string Sql);

/// <summary>
/// The newest entries in this node's slow query log.
///
/// <para><b>Node-local, like every other panel.</b> The log holds what this process served and is
/// never gathered from peers, so a three-node cluster needs the dashboard opened on all three. The
/// page says so, because an operator who assumes otherwise reads a quiet panel as a quiet
/// cluster.</para>
///
/// <para><b>Superuser only.</b> The rows carry the literal SQL text of statements other users ran,
/// which can hold predicate values from tables the caller has no grant on. The bar is not enforced
/// here: the panel runs <c>SHOW SLOW QUERIES</c> through the executor, so the statement's own gate
/// applies and cannot drift from a second copy.</para>
/// </summary>
public sealed class DashboardSlowQueriesResponse
{
    public string Status { get; set; } = "ok";

    /// <summary>
    /// False when <c>slow_query_log_enabled</c> is off. The row list is then empty. Reported as a
    /// state rather than an error, because an empty list on its own cannot be told apart from a node
    /// that has simply had nothing slow — and reading "nothing slow" off a disabled log is exactly
    /// the wrong conclusion.
    /// </summary>
    public bool LogEnabled { get; set; }

    /// <summary>The node these entries belong to. They are never cluster-wide.</summary>
    public string Node { get; set; } = "";

    /// <summary>Duration at or above which a statement is recorded, so the panel can say what it is showing.</summary>
    public int ThresholdMs { get; set; }

    /// <summary>Entries the ring holds before it overwrites the oldest.</summary>
    public int Capacity { get; set; }

    /// <summary>
    /// Sequence number of the newest entry, or 0 when the log is empty. With
    /// <see cref="Capacity"/> it tells the reader whether entries were overwritten: a newest
    /// sequence above the capacity means the ring has wrapped and the panel is a sample, not the
    /// whole history.
    /// </summary>
    public long NewestSequence { get; set; }

    /// <summary>Entries dropped by the panel's row cap, so a truncated panel never reads as a complete one.</summary>
    public int Omitted { get; set; }

    public List<DashboardSlowQueryRow> Rows { get; set; } = new();
}

/// <summary>Answer to a dashboard sign-in attempt. It never echoes the password back.</summary>
public sealed class DashboardLoginResponse
{
    public string Status { get; set; } = "ok";

    public string? Code { get; set; }

    public string? Message { get; set; }

    /// <summary>Where the browser should go next on success.</summary>
    public string? Redirect { get; set; }
}

/// <summary>
/// One open explicit transaction, as the Activity view draws it. The fields are the columns of
/// <c>SHOW [CLUSTER] TRANSACTIONS</c>, renamed to the page's JSON casing.
///
/// <para>A peer that did not answer is one row with only <see cref="Node"/> and <see cref="Error"/>
/// set, as the statement returns it. The page draws that row as an error, never as an empty
/// transaction.</para>
/// </summary>
public sealed class DashboardTransactionRow
{
    /// <summary>The id <c>KILL TRANSACTION</c> takes. Empty on a peer error row.</summary>
    public string TransactionId { get; set; } = "";

    public string Node { get; set; } = "";

    public string? Database { get; set; }

    /// <summary>The owner, or null when the node does not authenticate.</summary>
    public string? User { get; set; }

    public string? ClientAddress { get; set; }

    public string? Transport { get; set; }

    public string? Isolation { get; set; }

    public string? Locking { get; set; }

    public string? Mode { get; set; }

    /// <summary>ISO-8601 UTC, as the statement formats it.</summary>
    public string? StartedAt { get; set; }

    public double? AgeMs { get; set; }

    public double? IdleMs { get; set; }

    /// <summary><c>idle</c>, <c>running</c>, <c>finalizing</c> or <c>killing</c>.</summary>
    public string? State { get; set; }

    /// <summary>The <c>SHOW QUERIES</c> id of the statement running on the transaction, or null.</summary>
    public string? QueryId { get; set; }

    /// <summary>The last statement, masked by the statement and cut to the page's length.</summary>
    public string? LastSql { get; set; }

    /// <summary>True when <see cref="LastSql"/> was cut, by the statement or by the page's limit.</summary>
    public bool LastSqlTruncated { get; set; }

    public long ModifiedKeys { get; set; }

    public bool HoldsDdlLock { get; set; }

    /// <summary>Null for a transaction row; the peer's failure on an error row.</summary>
    public string? Error { get; set; }
}

/// <summary>
/// One running statement, as the Activity view draws it. The fields are the columns of
/// <c>SHOW [CLUSTER] QUERIES</c>, plus <see cref="KillTransactionId"/>.
/// </summary>
public sealed class DashboardStatementRow
{
    /// <summary>The id <c>CANCEL QUERY</c> takes. Empty on a peer error row.</summary>
    public string QueryId { get; set; } = "";

    public string Node { get; set; } = "";

    public string? ConnectionId { get; set; }

    public string? ClientAddress { get; set; }

    public string? Transport { get; set; }

    public string? User { get; set; }

    public string? Database { get; set; }

    /// <summary>The client handle <c>{L}.{C}</c> of the statement's transaction, or null.</summary>
    public string? TransactionId { get; set; }

    /// <summary>
    /// The <c>KILL TRANSACTION</c> id of the statement's transaction, when that transaction is an open
    /// explicit transaction in the same response. Null for an autocommit statement, whose transaction
    /// no kill can name.
    /// </summary>
    public string? KillTransactionId { get; set; }

    public string? Isolation { get; set; }

    public string? Kind { get; set; }

    /// <summary><c>planning</c> or <c>executing</c>.</summary>
    public string? Phase { get; set; }

    public string? StartedAt { get; set; }

    public double? ElapsedMs { get; set; }

    public long RowsReturned { get; set; }

    /// <summary>True when <c>CANCEL QUERY</c> can stop the statement: a read whose parse has ended.</summary>
    public bool Cancellable { get; set; }

    public bool CancelRequested { get; set; }

    public string? Sql { get; set; }

    public bool SqlTruncated { get; set; }

    public string? Error { get; set; }
}

/// <summary>
/// One list of the Activity view, filled from one statement.
///
/// <para>Each list fails on its own. A refusal of one statement sets <see cref="Failure"/> on its
/// list and leaves the other list intact, so an operator who can see transactions but not statements
/// still gets the half that works.</para>
/// </summary>
public sealed class DashboardActivityList<TRow>
{
    public List<TRow> Rows { get; set; } = new();

    /// <summary>Rows dropped by the row cap, so a cut list never reads as a complete one.</summary>
    public int Omitted { get; set; }

    /// <summary>
    /// True when the cluster form was refused because too many cluster lists ran at once
    /// (<c>CADB0558</c>). The page keeps the previous rows and marks them stale; it is not an error.
    /// </summary>
    public bool Stale { get; set; }

    /// <summary>The statement's failure, or null.</summary>
    public DashboardFailureResponse? Failure { get; set; }
}

/// <summary>
/// The running statements and open transactions of this node, or of every member, in one payload.
///
/// <para>One payload, because the two tabs of the Activity view count each other's rows and link to
/// each other: a transaction names the statement it runs, a statement names its transaction. Two
/// requests would let the halves disagree by a poll interval.</para>
/// </summary>
public sealed class DashboardActivityResponse
{
    public string Status { get; set; } = "ok";

    /// <summary><c>node</c> or <c>cluster</c>.</summary>
    public string Scope { get; set; } = "node";

    /// <summary>The node that answered.</summary>
    public string Node { get; set; } = "";

    /// <summary>
    /// <c>all</c> when the caller sees every user's rows (a superuser, a holder of <c>MONITOR</c>, or any
    /// caller with authentication off), <c>own</c> when the statements filtered the rows to the caller's
    /// own. A holder of <c>MONITOR</c> who is not a superuser sees the SQL text of other users with its
    /// literals masked.
    /// </summary>
    public string Rows { get; set; } = "all";

    /// <summary>False when <c>query_activity_enabled</c> is off on this node, so an empty statement list reads as "not listed".</summary>
    public bool StatementsListed { get; set; }

    public long CapturedAtUnixMs { get; set; }

    public DashboardActivityList<DashboardTransactionRow> Transactions { get; set; } = new();

    public DashboardActivityList<DashboardStatementRow> Statements { get; set; } = new();
}

/// <summary>Body of <c>POST /v1/dashboard/queries/cancel</c>.</summary>
public sealed class DashboardCancelQueryRequest
{
    public string? QueryId { get; set; }
}

/// <summary>Body of <c>POST /v1/dashboard/transactions/kill</c>.</summary>
public sealed class DashboardKillTransactionRequest
{
    public string? TransactionId { get; set; }
}

/// <summary>
/// Answer to a cancel or a kill that the statement accepted. A refusal answers with
/// <see cref="DashboardFailureResponse"/> and the statement's own code instead.
/// </summary>
public sealed class DashboardActionResponse
{
    public string Status { get; set; } = "ok";

    /// <summary><c>cancelled</c> or <c>killed</c>.</summary>
    public string Outcome { get; set; } = "";
}
