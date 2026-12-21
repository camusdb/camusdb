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
    //
    // The fields that describe the node itself are null for a caller that is not a superuser and holds
    // no MONITOR (CanReadPrivileged false). The readiness bits, the caller's own identity and the page's
    // settings are set for every caller.

    public string? LocalEndpoint { get; set; }

    public string? LocalRole { get; set; }

    public bool Initialized { get; set; }

    public bool Ready { get; set; }

    public int? HostedPartitions { get; set; }

    /// <summary>
    /// True while this node leads a partition with an open backfill-refusal episode or a failing
    /// snapshot rescue. Such a partition can still commit through its healthy quorum, so this is
    /// deliberately not a readiness condition — but it is the degraded state a probe cannot see.
    /// </summary>
    public bool CommitStalled { get; set; }

    public bool? ClusterMode { get; set; }

    public bool AuthenticationEnabled { get; set; }

    /// <summary>The signed-in user the top bar names, or null with authentication off.</summary>
    public string? SignedInAs { get; set; }

    public string? DataDirectory { get; set; }

    public string? Version { get; set; }

    public long? UptimeSeconds { get; set; }

    // ── Load ────────────────────────────────────────────────────────────────

    /// <summary>Foreground data requests executing right now, from <c>ForegroundRequestGauge</c>.</summary>
    public int? InFlightRequests { get; set; }

    /// <summary>Explicit HTTP transactions currently open on this node.</summary>
    public int? ActiveTransactions { get; set; }

    public int? PreparedStatements { get; set; }

    public long? PreparedStatementBytes { get; set; }

    /// <summary>
    /// The poll interval the page should use for this panel, from
    /// <c>CamusDBOptions.DashboardRefreshSeconds</c>, already clamped. Served rather than hardcoded
    /// in the script so an operator can slow a busy node down without shipping a new page.
    /// </summary>
    public int RefreshSeconds { get; set; }

    /// <summary>
    /// True when the caller is a superuser or holds MONITOR, or when authentication is off. The node's
    /// own fields of this summary are set only then, and the slow-query and node-resource panels answer
    /// only such a caller. The page can use it to skip requesting them rather than provoking a 403 it
    /// already knows is coming.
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

/// <summary>
/// One index of a database with what was counted for it: by this node in node scope, as <c>SHOW INDEX
/// USAGE</c> reports it, and by every node that answered in cluster scope.
/// </summary>
/// <param name="Unique">True for a unique index or the primary key.</param>
/// <param name="Reads">Reads that statements opened through the index.</param>
/// <param name="ConstraintReads">Reads that enforced a unique key or a foreign key.</param>
/// <param name="Writes">Index entries that writes added or removed.</param>
/// <param name="LastReadAt">Time of the newest read of either kind on any of the nodes, or null when there was none.</param>
/// <param name="TrackedSince">
/// Time from which the index is counted. In cluster scope it is the latest time over the nodes, because
/// the sums are complete only from then on.
/// </param>
/// <param name="NoReads">
/// True when the index only cost writes since <paramref name="TrackedSince"/> and a user could drop it.
/// An operator can drop an index because of this flag, so it is never set where the counts do not
/// support it. See <c>DashboardController.OnlyTakesWrites</c> for the index and
/// <c>DashboardController.MergeClusterIndexUsage</c> for what cluster scope needs on top.
/// </param>
/// <param name="Nodes">What each node counted, in cluster scope. Null in node scope.</param>
public sealed record DashboardIndexUsageRow(
    string Table,
    string Index,
    bool Unique,
    long Reads,
    long ConstraintReads,
    long EntriesRead,
    long Writes,
    string? LastReadAt,
    string TrackedSince,
    bool NoReads,
    IReadOnlyList<DashboardIndexUsageNodeRow>? Nodes = null);

/// <summary>What one node counted for one index. The values are those of <see cref="DashboardIndexUsageRow"/>.</summary>
public sealed record DashboardIndexUsageNodeRow(
    string Node,
    long Reads,
    long ConstraintReads,
    long EntriesRead,
    long Writes,
    string? LastReadAt,
    string TrackedSince);

/// <summary>One cluster member in an index usage answer.</summary>
/// <param name="Counting">Whether <c>index_usage_enabled</c> is on at the member. Null when it did not answer.</param>
/// <param name="Error">Why there are no counts of the member, or null when there are.</param>
public sealed record DashboardIndexUsageNode(string Node, bool? Counting, string? Error);

/// <summary>
/// The indexes of one database, the ones that only take writes first. Requested on a selection or a
/// refresh click only, because reading it opens the database on this node.
///
/// <para><b>Scope.</b> Each node counts the statements it ran, so an index with no reads in node scope can
/// be in use through another node. Cluster scope adds the counts of every node that answered.</para>
/// </summary>
public sealed class DashboardIndexUsageResponse
{
    public string Status { get; set; } = "ok";

    /// <summary><c>node</c> or <c>cluster</c>.</summary>
    public string Scope { get; set; } = "node";

    public string Database { get; set; } = "";

    /// <summary>The node that served the request.</summary>
    public string Node { get; set; } = "";

    /// <summary>
    /// False when <c>index_usage_enabled</c> is off, in cluster scope on any node that answered. The counts
    /// taken before are kept and still served, and no row is flagged then, because reads since the setting
    /// changed are not in them.
    /// </summary>
    public bool CountingEnabled { get; set; }

    /// <summary>
    /// The members the counts are from and the ones that are missing. Empty in node scope, and in cluster
    /// scope for a database without an index when every member answered.
    /// </summary>
    public List<DashboardIndexUsageNode> Nodes { get; set; } = new();

    /// <summary>Indexes the database has, including the ones the row cap left out.</summary>
    public int Indexes { get; set; }

    /// <summary>Indexes with <see cref="DashboardIndexUsageRow.NoReads"/> set, counted before the row cap.</summary>
    public int WithoutReads { get; set; }

    /// <summary>Indexes left out by the row cap. They are the ones with the fewest writes.</summary>
    public int Omitted { get; set; }

    public List<DashboardIndexUsageRow> Rows { get; set; } = new();
}

/// <summary>
/// Disk, CPU and memory of every cluster member, from <c>GET /v1/dashboard/node-stats?scope=cluster</c>.
/// Node scope answers with <see cref="AdminStatsResponse"/> instead.
/// </summary>
public sealed class DashboardClusterNodeStatsResponse
{
    public string Status { get; set; } = "ok";

    /// <summary>The node that served the request.</summary>
    public string Node { get; set; } = "";

    /// <summary>One entry per member, this node first.</summary>
    public List<DashboardMemberStats> Members { get; set; } = new();
}

/// <summary>
/// The resources of one member. A member that did not answer has <paramref name="Error"/> and no
/// <paramref name="Stats"/>. It is never served as zeros, which would read as a full disk.
/// </summary>
/// <param name="Endpoint">The member's Raft endpoint, as in the membership roster.</param>
public sealed record DashboardMemberStats(
    string Endpoint, CamusDB.Core.Diagnostics.NodeStats? Stats, string? Error);

/// <summary>
/// One Raft partition as this node sees it, from <c>SHOW PARTITIONS</c>. Every nullable value keeps its
/// null: each one means "unknown here" or "does not apply", and a 0 in its place would read as a
/// healthy reading.
/// </summary>
/// <param name="Id">Partition id. 0 is the system partition.</param>
/// <param name="Kind"><c>system</c> or <c>data</c>.</param>
/// <param name="State"><c>active</c>, <c>splitting</c> or <c>draining</c>.</param>
/// <param name="Leader">Leader endpoint, or null when this node does not know it.</param>
/// <param name="LeaderIsLocal">
/// True when this node leads the partition. It decides how to read the load values: on the leader a 0 is
/// idle, and on any other node a 0 can also mean that the leader's report has not arrived.
/// </param>
/// <param name="Voters">Comma-joined endpoints. Empty means that every node hosts the partition.</param>
/// <param name="LogOpsPerSecond">Write rate of the leader.</param>
/// <param name="MaxFollowerLag">
/// Entries that the slowest follower is behind. Null when this node does not lead the partition, and on
/// the leader when no follower has reported.
/// </param>
/// <param name="StalledFollowers">Followers with a stalled disk. Null when this node does not lead the partition.</param>
public sealed record DashboardPartitionRow(
    long Id,
    string Kind,
    string State,
    string? Routing,
    long? HashStart,
    long? HashEnd,
    long? Generation,
    string? Leader,
    string? LeaderSource,
    bool LeaderIsLocal,
    bool HostedLocally,
    long? Term,
    long? CommitIndex,
    long? ReplicationFactor,
    string Voters,
    string Learners,
    string Removing,
    bool AwaitingPlacement,
    double? LogOpsPerSecond,
    long? WalQueueDepth,
    double? CommitWaitMs,
    long? MaxFollowerLag,
    long? StalledFollowers);

/// <summary>
/// The partitions of the cluster as one node sees them, the ones with a follower problem first. Every
/// node lists every partition, and only a partition's leader knows its followers, so one answer covers
/// the follower health of the partitions that its node leads.
/// </summary>
public sealed class DashboardPartitionsResponse
{
    public string Status { get; set; } = "ok";

    /// <summary>The node whose view this is.</summary>
    public string Node { get; set; } = "";

    /// <summary>False on a standalone node, which has no followers: its lag is null for that reason.</summary>
    public bool ClusterMode { get; set; }

    /// <summary>Partitions listed by the node, including the ones the row cap left out.</summary>
    public int Partitions { get; set; }

    /// <summary>Partitions this node leads, counted before the row cap.</summary>
    public int Led { get; set; }

    /// <summary>Partitions whose leader this node does not know, counted before the row cap.</summary>
    public int UnknownLeader { get; set; }

    /// <summary>Partitions left out by the row cap.</summary>
    public int Omitted { get; set; }

    public List<DashboardPartitionRow> Rows { get; set; } = new();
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
/// <para><b>A superuser or the MONITOR privilege.</b> The rows carry the literal SQL text of statements
/// other users ran, which can hold predicate values from tables the caller has no grant on. A holder of
/// MONITOR who is not a superuser gets that text with its literals masked. The bar is not enforced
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

/// <summary>
/// The running totals of one statement shape in one database, as the top-statements view draws them.
/// Every value is cumulative since the shape was first seen on this node.
/// </summary>
/// <param name="ShapeId">The fingerprint of the statement without its literals. One shape can exist in two databases, so a row's key is the database plus this id.</param>
/// <param name="SumSqMs">Sum of the squared durations, which gives the variance of a window between two readings.</param>
/// <param name="Cv">Standard deviation over mean. A high value is a statement that is fast at some times and slow at others.</param>
/// <param name="LastPlan">Hash of the last plan, or null for a shape that never built one (an <c>INSERT … VALUES</c>).</param>
/// <param name="Truncated">True when <paramref name="Sql"/> is not the whole text of the sample statement.</param>
/// <param name="Sql">The text of the first statement seen for the shape, with that statement's literals.</param>
public sealed record DashboardStatementStatsRow(
    string Database,
    string ShapeId,
    string Kind,
    long Calls,
    long Errors,
    long Retries,
    double TotalMs,
    double SumSqMs,
    double MinMs,
    double MaxMs,
    double MeanMs,
    double StddevMs,
    double Cv,
    long RowsRead,
    long RowsReturned,
    long FullScans,
    long Spills,
    long PlanChanges,
    string? LastPlan,
    string FirstSeenAt,
    string LastSeenAt,
    bool Truncated,
    string Sql);

/// <summary>
/// The statement shapes that used the most time on this node, highest total first.
///
/// <para><b>Node-local.</b> Each node counts the statements it served, in memory, and the totals are
/// lost on restart.</para>
///
/// <para><b>A superuser or the MONITOR privilege.</b> The sample text holds the literals of the user who
/// first ran the shape, masked for a holder of MONITOR who is not a superuser. The bar and the mask are
/// the ones of <c>SHOW STATEMENT STATS</c>, which the endpoint runs through the executor.</para>
/// </summary>
public sealed class DashboardStatementStatsResponse
{
    public string Status { get; set; } = "ok";

    /// <summary>
    /// False when <c>statement_stats_enabled</c> is off. Rows can still be present then: turning the
    /// setting off stops recording and keeps the totals already taken.
    /// </summary>
    public bool RecordingEnabled { get; set; }

    /// <summary>The node these totals belong to.</summary>
    public string Node { get; set; } = "";

    /// <summary>
    /// Shapes the node holds at most. A new shape evicts an old one when the table is full, unless every
    /// shape held is in use.
    /// </summary>
    public int Capacity { get; set; }

    /// <summary>Shapes the node holds now, including the ones the row cap left out.</summary>
    public int Shapes { get; set; }

    /// <summary>
    /// Sum of <c>total_ms</c> over every shape, taken before the row cap, so a row's share of it does
    /// not depend on how many rows are shown.
    /// </summary>
    public double TotalMs { get; set; }

    /// <summary>
    /// Executions that were not counted because their shape arrived when the table was full of shapes in
    /// use. The counter moves once per execution, so it says nothing about how many distinct shapes are
    /// missing.
    /// Null when the node cannot report it: the counter is read from <c>SHOW ENGINE STATS</c>, which
    /// returns nothing with <c>engine_metrics_enabled</c> off.
    /// </summary>
    public long? UncountedExecutions { get; set; }

    /// <summary>Shapes left out by the row cap. They are the ones with the lowest total time.</summary>
    public int Omitted { get; set; }

    public List<DashboardStatementStatsRow> Rows { get; set; } = new();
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

/// <summary>
/// One open connection, as the Connections tab of the Activity view draws it. The fields are the
/// columns of <c>SHOW [CLUSTER] CONNECTIONS</c>, plus <see cref="CarriedThisRequest"/>.
/// </summary>
public sealed class DashboardConnectionRow
{
    /// <summary>The id a statement row names in <see cref="DashboardStatementRow.ConnectionId"/>. Empty on a peer error row.</summary>
    public string ConnectionId { get; set; } = "";

    /// <summary>The node that accepted the connection.</summary>
    public string Node { get; set; } = "";

    public string? ClientAddress { get; set; }

    /// <summary>The HTTP version of the last request, or null before the first one.</summary>
    public string? Protocol { get; set; }

    /// <summary><c>client</c>, or <c>peer</c> for a connection another node opened.</summary>
    public string? Kind { get; set; }

    /// <summary>The user of the last statement on the connection, or null.</summary>
    public string? User { get; set; }

    public string? OpenedAt { get; set; }

    public double? AgeMs { get; set; }

    public double? IdleMs { get; set; }

    public long Requests { get; set; }

    /// <summary>
    /// Statements that run on the connection now, without the one that read this list. Always 0 for
    /// statements of a node that has <c>query_activity_enabled</c> off; see
    /// <see cref="DashboardConnectionsResponse.StatementsCounted"/>.
    /// </summary>
    public long ActiveStatements { get; set; }

    public long OpenStreams { get; set; }

    /// <summary>
    /// True for the connection that carried the request this row answers. A browser can hold several
    /// connections to the node, and the others are not flagged.
    /// </summary>
    public bool CarriedThisRequest { get; set; }

    /// <summary>Null for a connection row; the peer's failure on an error row.</summary>
    public string? Error { get; set; }
}

/// <summary>
/// The open connections of this node, or of every member.
///
/// <para><see cref="Clients"/> and <see cref="Peers"/> count every connection the caller may see. The
/// list is capped, so its length can be smaller than their sum.</para>
/// </summary>
public sealed class DashboardConnectionsResponse
{
    public string Status { get; set; } = "ok";

    /// <summary><c>node</c> or <c>cluster</c>.</summary>
    public string Scope { get; set; } = "node";

    /// <summary>The node that answered.</summary>
    public string Node { get; set; } = "";

    /// <summary><c>all</c> or <c>own</c>, as in <see cref="DashboardActivityResponse.Rows"/>.</summary>
    public string Rows { get; set; } = "all";

    /// <summary>
    /// False when <c>query_activity_enabled</c> is off on this node. The connections are still listed,
    /// but their running statements are not known, so a count of 0 means "not counted".
    /// </summary>
    public bool StatementsCounted { get; set; }

    public long CapturedAtUnixMs { get; set; }

    /// <summary>Connections that clients opened, before the cap.</summary>
    public int Clients { get; set; }

    /// <summary>Connections that other nodes opened, before the cap.</summary>
    public int Peers { get; set; }

    public DashboardActivityList<DashboardConnectionRow> Connections { get; set; } = new();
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
