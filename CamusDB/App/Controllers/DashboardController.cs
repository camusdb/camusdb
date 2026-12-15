/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Net;
using System.Reflection;
using Microsoft.AspNetCore.Mvc;
using Kommander;
using CamusDB.Core;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Controllers;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.App.Models;
using CamusDB.App.Services;

namespace CamusDB.App.Controllers;

/// <summary>
/// The data behind the browser operator dashboard: node identity and load, the node's disk, CPU and
/// memory, a curated slice of the engine's own metrics, the slow queries and the statements that use
/// the most time, the cluster roster and the Raft partitions, the database registry, one database's
/// relations and the use of its indexes, the configuration, and the running statements, open
/// transactions and client connections. Two action routes cancel a query or kill a transaction.
///
/// <para><b>The read routes change nothing.</b> No read endpoint writes, opens a transaction, or
/// takes a lock. The page polls them on a timer, and every open browser tab multiplies whatever one
/// poll costs.</para>
///
/// <para><b>The action routes are guarded against forged requests.</b> They accept the session
/// cookie, which a browser sends by itself, so each request must pass
/// <see cref="DashboardSession.RefuseForgedAction"/>. The authentication middleware applies it before
/// it reads any credential; the actions apply it again, so a route the middleware's path match missed
/// is still refused. Each action runs its statement through the executor and changes nothing
/// itself.</para>
///
/// <para><b>The routes deliberately do not start with <c>/execute</c>.</b>
/// <see cref="ForegroundRequestGaugeMiddleware"/> counts any path with that prefix as foreground
/// load, and the auto-analyze scheduler backs off when the gauge is high. A dashboard polling an
/// <c>/execute</c> route would make an idle node look busy and suppress its own background
/// maintenance — the page would change the thing it exists to observe.</para>
///
/// <para><b>Privilege comes from the statements, not from here.</b> The metrics and configuration
/// panels run <c>SHOW ENGINE STATS</c>, <c>SHOW VARIABLES</c> and <c>SHOW CLUSTER SETTINGS</c>
/// through the executor, so the bar those statements already enforce applies unchanged and
/// cannot drift from a second copy. Node stats have no statement; that endpoint calls
/// <see cref="NodeStatsCollector.EnsureAuthorized"/>, the rule <c>/v1/admin/stats</c> uses. A refusal
/// surfaces as a normal failure envelope, which the page renders as one line inside that panel while
/// every other panel keeps working.</para>
/// </summary>
[ApiController]
public sealed class DashboardController : CommandsController
{
    /// <summary>
    /// Instruments the engine panel shows. It is an allowlist rather than the whole
    /// <c>SHOW ENGINE STATS</c> dump: that dump runs to hundreds of rows across three meters, which
    /// is a fine answer for a SQL client and an unreadable one for an operator glancing at a card.
    /// A name absent here is still reachable through the statement itself.
    /// </summary>
    private static readonly HashSet<string> CuratedMetrics = new(StringComparer.Ordinal)
    {
        // CamusDB's own request and statement path.
        "camus.request.count",
        "camus.request.duration",
        "camus.request.in_flight",
        "camus.execute.duration",
        "camus.sql.parse.duration",
        "camus.sql.parse.cache",
        "camus.query.rows",
        "camus.query.scan.duration",
        "camus.query_cache.requests",
        "camus.transaction.count",
        "camus.transaction.active",
        "camus.transaction.commit.duration",
        "camus.transaction.staged_mutations",
        "camus.kv.retry_waits",

        // Consensus, from Kommander.
        "raft.executor.operations_total",
        "raft.executor.operation_duration_ms",
        "raft.executor.client_queue_depth",
        "raft.wal.operations_total",
        "raft.wal.batches_total",
        "raft.wal.batch_size",
        "raft.wal.queue_depth",
        "raft.heartbeat_delay_ms",
        "raft.elections_started_total",
        "raft.backfill.no_progress_episodes_total",
        "raft.snapshot.transfer_failures_total",

        // Storage, from Kahuna.
        "kahuna.kv.write.batches",
        "kahuna.kv.write.batch_bytes",
        "kahuna.kv.write.batch_items",
        "kahuna.kv.write.entries",
        "kahuna.kv.write.raft_duration",
        "kahuna.kv.write.queue_age",
        "kahuna.kv.write.rejections",
        "kahuna.placement.leader_hint_hits",
        "kahuna.placement.leader_hint_misses",
    };

    /// <summary>
    /// Ceiling on returned metric rows. A curated instrument can still split into many rows by tag,
    /// and an unbounded payload polled every few seconds is its own load. What the cap drops is
    /// reported in <c>omitted</c> rather than silently trimmed, so a truncated panel never reads as
    /// a complete one.
    /// </summary>
    private const int MaxMetricRows = 400;

    /// <summary>
    /// Ceiling on slow-query entries the panel draws. The ring itself can be configured far larger,
    /// and a card is not where an operator reads two thousand statements — that is what
    /// <c>SHOW SLOW QUERIES</c> is for. What the cap drops is reported in <c>omitted</c>.
    /// </summary>
    private const int MaxSlowQueryRows = 50;

    /// <summary>
    /// Characters of statement text the panel returns per entry. The log has already truncated to
    /// its own configured length, but that length is an operator's choice and can be several
    /// kilobytes — which is a fine size for a SQL client and a payload the page would have to
    /// re-truncate anyway, on every poll, for every entry.
    /// </summary>
    private const int MaxSlowQuerySqlLength = 300;

    /// <summary>
    /// Statement shapes the top-statements view is served. A node can hold thousands; the ones past
    /// this many have the lowest total time, and their count is reported.
    /// </summary>
    private const int MaxStatementStatsRows = 200;

    /// <summary>Characters of sample SQL per statement shape.</summary>
    private const int MaxStatementStatsSqlLength = 300;

    /// <summary>Indexes the indexes view is served per database. What the cap drops is reported.</summary>
    private const int MaxIndexUsageRows = 200;

    /// <summary>Partitions the partitions tab is served. What the cap drops is reported.</summary>
    private const int MaxPartitionRows = 200;

    /// <summary>First character of an index name that belongs to the engine: the primary key (<c>~pk</c>) and the index of a foreign key (<c>~fk_…</c>).</summary>
    private const char EngineIndexPrefix = '~';

    /// <summary>Bounds on the served refresh interval, so a typo cannot produce a hot loop.</summary>
    private const int MinRefreshSeconds = 1;
    private const int MaxRefreshSeconds = 300;

    /// <summary>
    /// Process start, captured once. It is read from the OS where that works, and otherwise falls
    /// back to first use of this type — which under-reports uptime rather than throwing, because an
    /// approximate uptime is worth more on this page than a failed panel.
    /// </summary>
    private static readonly DateTime ProcessStartUtc = ResolveProcessStart();

    private readonly EmbeddedKahuna kahuna;

    private readonly ForegroundRequestGauge foregroundRequests;

    private readonly PreparedStatementRegistry preparedStatements;

    private readonly NodeStatsCollector nodeStats;

    public DashboardController(
        CommandExecutor executor,
        HttpTransactionCoordinator transactions,
        ILogger<ICamusDB> logger,
        CamusDBOptions options,
        EmbeddedKahuna kahuna,
        ForegroundRequestGauge foregroundRequests,
        PreparedStatementRegistry preparedStatements,
        NodeStatsCollector nodeStats)
        : base(executor, transactions, logger, options)
    {
        this.kahuna = kahuna;
        this.foregroundRequests = foregroundRequests;
        this.preparedStatements = preparedStatements;
        this.nodeStats = nodeStats;
    }

    /// <summary>
    /// Node identity and live load, in the one payload the page's top band renders.
    ///
    /// <para>Every signed-in account reads it, because the page needs it to start: who is signed in,
    /// whether authentication is on, the refresh interval, and whether the privileged panels will
    /// answer. The readiness bits go to everyone too, as <c>/v1/cluster/health</c> gives them to a caller
    /// with no credential. The rest describes the node itself: its data directory, its Raft address and
    /// role, its version and uptime, and counters of every user's work. That part needs a superuser or
    /// MONITOR, the bar of <c>/v1/admin/stats</c> and of the partitions view, and is null for anyone
    /// else.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/summary")]
    public async Task<IActionResult> GetSummary()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            ClusterHealthResponse health = ClusterController.BuildHealth(kahuna.Raft, kahuna.Kahuna);

            bool canReadNode = !options.AuthenticationEnabled || principal?.CanMonitorNode == true;

            DashboardSummaryResponse summary = new()
            {
                Initialized = health.Initialized,
                Ready = health.Ready,
                CommitStalled = health.CommitStalled,

                AuthenticationEnabled = options.AuthenticationEnabled,
                SignedInAs = principal?.UserName,

                RefreshSeconds = Math.Clamp(options.DashboardRefreshSeconds, MinRefreshSeconds, MaxRefreshSeconds),
                CanReadPrivileged = canReadNode,
            };

            if (canReadNode)
            {
                // Empty on a node early in boot, which has no endpoint yet. The band shows the rest
                // regardless rather than failing the whole panel over a name.
                summary.LocalEndpoint = ResolveLocalEndpoint();
                summary.LocalRole = health.LocalRole;
                summary.HostedPartitions = health.HostedPartitions;

                summary.ClusterMode = kahuna.IsClusterMode;
                summary.DataDirectory = options.DataDirectory ?? "";
                summary.Version = ResolveVersion();
                summary.UptimeSeconds = (long)(DateTime.UtcNow - ProcessStartUtc).TotalSeconds;

                summary.InFlightRequests = foregroundRequests.InFlight;
                summary.ActiveTransactions = transactions.ActiveCount;
                summary.PreparedStatements = preparedStatements.Count;
                summary.PreparedStatementBytes = preparedStatements.RetainedBytes;
            }

            return new JsonResult(summary);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// Disk, CPU and memory of this node (<c>scope=node</c>), for the Overview tiles: the same body as
    /// <c>GET /v1/admin/stats</c>, from the same collector. With <c>scope=cluster</c>, the same values of
    /// every member, for the members tab (<see cref="DashboardClusterNodeStatsResponse"/>).
    ///
    /// <para>The page needs its own route because the session cookie authenticates dashboard routes
    /// only, and <c>/v1/admin/stats</c> takes a bearer token.</para>
    ///
    /// <para>The bar is a superuser or the MONITOR privilege, which is lower than the superuser bar of
    /// the metrics and settings panels. <see cref="DashboardSummaryResponse.CanReadPrivileged"/> is
    /// false for a MONITOR account, so the page decides from this endpoint's 403.</para>
    ///
    /// <para>The collector answers from cached samples, so a poll scans no directory and takes no
    /// lock.</para>
    ///
    /// <para>Cluster scope makes one request per peer and takes a slot of
    /// <c>cluster_activity_max_concurrent_fan_outs</c>, so the page asks for it on demand only. The
    /// privilege is checked here and only here: a peer answers the node secret.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/node-stats")]
    public async Task<IActionResult> GetNodeStats([FromQuery] string? scope = null)
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            bool cluster = IsClusterScope(scope);
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);
            NodeStatsCollector.EnsureAuthorized(principal, options.AuthenticationEnabled);

            if (!cluster)
                return new JsonResult(AdminStatsResponse.From(nodeStats.Collect()));

            DashboardClusterNodeStatsResponse response = new() { Node = ResolveLocalEndpoint() };

            foreach (NodeAnswer<NodeStats> answer in await executor.QueryActivityService
                .GatherNodeStatsAsync(HttpContext.RequestAborted).ConfigureAwait(false))
                response.Members.Add(new DashboardMemberStats(answer.Node, answer.Value, answer.Error));

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The committed membership roster, for the cluster panel.
    ///
    /// <para>It exists because the browser cannot read <c>/v1/cluster/membership</c>: that route takes
    /// the bearer header only, and the page authenticates with the session cookie, which is accepted on
    /// dashboard routes alone so that no write route can be forged cross-site. Both routes build the
    /// same answer. This one accepts a superuser or the MONITOR privilege when authentication is on,
    /// the bar of <c>SHOW PARTITIONS</c>, whose leaders and replica sets name the same peer endpoints.
    /// The admin route keeps the superuser bar of the cluster admin API.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/cluster")]
    public async Task<IActionResult> GetCluster()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            if (options.AuthenticationEnabled)
            {
                Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);
                if (principal is null || !principal.CanMonitorNode)
                    throw new CamusDBException(
                        CamusDBErrorCodes.InsufficientPrivilege, "Cluster topology requires a superuser or the MONITOR privilege");
            }

            return new JsonResult(ClusterController.BuildMembership(kahuna.Raft));
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The Raft partitions as this node sees them, for the partitions tab of the cluster view.
    ///
    /// <para>The privilege gate is the one of <c>SHOW PARTITIONS</c>. The statement reads the node's
    /// in-memory Raft state, calls no peer and opens no database, so the page may poll it.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/partitions")]
    public async Task<IActionResult> GetPartitions()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);
            List<DashboardPartitionRow> rows = new();

            await foreach (QueryResultRow row in RunServerStatementAsync("SHOW PARTITIONS", principal).ConfigureAwait(false))
                rows.Add(new DashboardPartitionRow(
                    Id: Integer(row, "partition_id"),
                    Kind: Text(row, "kind"),
                    State: Text(row, "state"),
                    Routing: NullableText(row, "routing"),
                    HashStart: NullableInteger(row, "hash_start"),
                    HashEnd: NullableInteger(row, "hash_end"),
                    Generation: NullableInteger(row, "generation"),
                    Leader: NullableText(row, "leader"),
                    LeaderSource: NullableText(row, "leader_source"),
                    LeaderIsLocal: Flag(row, "leader_is_local"),
                    HostedLocally: Flag(row, "hosted_locally"),
                    Term: NullableInteger(row, "term"),
                    CommitIndex: NullableInteger(row, "commit_index"),
                    ReplicationFactor: NullableInteger(row, "replication_factor"),
                    Voters: Text(row, "voters"),
                    Learners: Text(row, "learners"),
                    Removing: Text(row, "removing"),
                    AwaitingPlacement: Flag(row, "awaiting_placement"),
                    LogOpsPerSecond: Number(row, "log_ops_per_sec"),
                    WalQueueDepth: NullableInteger(row, "wal_queue_depth"),
                    CommitWaitMs: Number(row, "commit_wait_ms"),
                    MaxFollowerLag: NullableInteger(row, "max_follower_lag"),
                    StalledFollowers: NullableInteger(row, "stalled_followers")));

            return new JsonResult(PartitionsResponseOf(rows, ResolveLocalEndpoint(), kahuna.IsClusterMode));
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// Orders, counts and caps the partitions. A partition with stalled followers comes first, then the
    /// one with the largest lag. A null is unknown, so it sorts after every number, including 0. The
    /// counts cover the rows that the cap leaves out.
    /// </summary>
    internal static DashboardPartitionsResponse PartitionsResponseOf(List<DashboardPartitionRow> rows, string node, bool clusterMode)
    {
        int led = 0;
        int unknownLeader = 0;

        foreach (DashboardPartitionRow row in rows)
        {
            if (row.LeaderIsLocal)
                led++;

            if (row.Leader is null)
                unknownLeader++;
        }

        rows.Sort(static (a, b) =>
        {
            // Nullable.Compare puts null below every value, so the reversed order puts it last.
            int compared = Nullable.Compare(b.StalledFollowers, a.StalledFollowers);
            if (compared == 0)
                compared = Nullable.Compare(b.MaxFollowerLag, a.MaxFollowerLag);

            return compared != 0 ? compared : a.Id.CompareTo(b.Id);
        });

        int total = rows.Count;
        if (total > MaxPartitionRows)
            rows.RemoveRange(MaxPartitionRows, total - MaxPartitionRows);

        return new DashboardPartitionsResponse
        {
            Node = node,
            ClusterMode = clusterMode,
            Partitions = total,
            Led = led,
            UnknownLeader = unknownLeader,
            Omitted = total - rows.Count,
            Rows = rows,
        };
    }

    /// <summary>
    /// The curated instrument set, as raw cumulative values.
    ///
    /// <para>No rate is computed here. The collector accumulates from process start and never resets,
    /// and this endpoint holds no previous sample, so a rate is the browser's job: it keeps the last
    /// value per instrument and divides by elapsed monotonic time. <c>monotonicMs</c> is served for
    /// exactly that division — a wall clock can step, and a rate measured across a step is wrong.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/metrics")]
    public async Task<IActionResult> GetMetrics()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardMetricsResponse response = new()
            {
                MetricsEnabled = options.EngineMetricsEnabled,
                SampledAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                MonotonicMs = Environment.TickCount64,
            };

            // Off is a state, not a failure: the statement itself answers with no rows and no error,
            // and a script probing a fleet should behave the same either way.
            if (!options.EngineMetricsEnabled)
                return new JsonResult(response);

            int omitted = 0;

            await foreach (QueryResultRow row in RunServerStatementAsync("SHOW ENGINE STATS", principal).ConfigureAwait(false))
            {
                string metric = Text(row, "metric");
                if (!CuratedMetrics.Contains(metric))
                    continue;

                if (response.Rows.Count >= MaxMetricRows)
                {
                    omitted++;
                    continue;
                }

                if (response.Node.Length == 0)
                    response.Node = Text(row, "node");

                response.Rows.Add(new DashboardMetricRow(
                    Source: Text(row, "source"),
                    Metric: metric,
                    Tags: Text(row, "tags"),
                    Kind: Text(row, "kind"),
                    Count: Integer(row, "count"),
                    Total: Number(row, "total"),
                    Min: Number(row, "min"),
                    Max: Number(row, "max"),
                    Last: Number(row, "last")));
            }

            response.Omitted = omitted;
            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The newest entries in this node's slow query log.
    ///
    /// <para>The caller must be a superuser or hold MONITOR, as for the statement, and that is checked
    /// first, so a node with the log off answers the same refusal.</para>
    ///
    /// <para>It runs <c>SHOW SLOW QUERIES</c> through the executor rather than reading the log
    /// directly, so the statement's privilege gate and its masking apply unchanged. Reading the ring here would
    /// mean a second copy of that rule, and a second copy is what eventually disagrees with the
    /// first — on a surface whose rows carry other users' SQL text.</para>
    ///
    /// <para>The statement already returns entries newest first, so no ordering is imposed here.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/slow-queries")]
    public async Task<IActionResult> GetSlowQueries()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            // The statement's own bar, decided before the early return below. Without it a caller the
            // statement refuses would learn whether the log is on, and so whether a heavy statement of
            // theirs would be recorded.
            if (options.AuthenticationEnabled && principal?.CanMonitorNode != true)
                throw new CamusDBException(
                    CamusDBErrorCodes.InsufficientPrivilege,
                    "The slow query log requires a superuser or the MONITOR privilege");

            DashboardSlowQueriesResponse response = new()
            {
                LogEnabled = options.SlowQueryLogEnabled,
                ThresholdMs = options.SlowQueryLogThresholdMs,
                Capacity = options.SlowQueryLogMaxEntries,
                Node = ResolveLocalEndpoint(),
            };

            // Off is a state, not a failure — the statement itself answers with no rows and no
            // error. Returning early also keeps a disabled node from paying for a parse per poll.
            if (!options.SlowQueryLogEnabled)
                return new JsonResult(response);

            int omitted = 0;

            await foreach (QueryResultRow row in RunServerStatementAsync("SHOW SLOW QUERIES", principal).ConfigureAwait(false))
            {
                long sequence = Integer(row, "seq");

                // The statement returns newest first, so the first row carries the highest sequence.
                if (sequence > response.NewestSequence)
                    response.NewestSequence = sequence;

                if (response.Rows.Count >= MaxSlowQueryRows)
                {
                    omitted++;
                    continue;
                }

                string sql = Text(row, "sql");
                bool truncated = Flag(row, "truncated") || sql.Length > MaxSlowQuerySqlLength;

                response.Rows.Add(new DashboardSlowQueryRow(
                    Seq: sequence,
                    StartedAt: Text(row, "started_at"),
                    DurationMs: Number(row, "duration_ms") ?? 0,
                    Database: Text(row, "database"),
                    User: NullableText(row, "user"),
                    Kind: Text(row, "kind"),
                    RowsReturned: Integer(row, "rows_returned"),
                    RowsRead: Integer(row, "rows_read"),
                    FullScan: Flag(row, "full_scan"),
                    Spilled: Flag(row, "spilled"),
                    Outcome: Text(row, "outcome"),
                    ErrorCode: NullableText(row, "error_code"),
                    Truncated: truncated,
                    Sql: CutText(sql, MaxSlowQuerySqlLength)));
            }

            response.Omitted = omitted;
            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The statement shapes that used the most time on this node since each was first seen.
    ///
    /// <para>It runs <c>SHOW STATEMENT STATS</c> through the executor, so that statement's privilege
    /// gate and its masking apply. The statement also runs when recording is off, because turning
    /// <c>statement_stats_enabled</c> off keeps the totals already taken.</para>
    ///
    /// <para>The statement orders its rows by coefficient of variation. They are ordered here by total
    /// time before the cap, so the cap drops the shapes that matter least to this view, and the total
    /// is summed over all of them first.</para>
    ///
    /// <para>The <c>SHOW</c> family is not recorded, so polling adds nothing to what it reads.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/statement-stats")]
    public async Task<IActionResult> GetStatementStats()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            List<(double TotalMs, QueryResultRow Row)> shapes = new();
            double totalMs = 0;

            await foreach (QueryResultRow row in RunServerStatementAsync("SHOW STATEMENT STATS", principal).ConfigureAwait(false))
            {
                double shapeMs = Number(row, "total_ms") ?? 0;
                totalMs += shapeMs;
                shapes.Add((shapeMs, row));
            }

            // Ties are broken by the row's key, so two polls of an idle node cut at the same shape.
            shapes.Sort(static (a, b) =>
            {
                int compared = b.TotalMs.CompareTo(a.TotalMs);
                if (compared == 0)
                    compared = string.CompareOrdinal(Text(a.Row, "database"), Text(b.Row, "database"));

                return compared != 0 ? compared : string.CompareOrdinal(Text(a.Row, "shape_id"), Text(b.Row, "shape_id"));
            });

            int shown = Math.Min(shapes.Count, MaxStatementStatsRows);

            DashboardStatementStatsResponse response = new()
            {
                RecordingEnabled = options.StatementStatsEnabled,
                Node = ResolveLocalEndpoint(),
                Capacity = options.StatementStatsMaxShapes,
                Shapes = shapes.Count,
                TotalMs = totalMs,
                Omitted = shapes.Count - shown,
                Rows = new List<DashboardStatementStatsRow>(shown),
            };

            for (int i = 0; i < shown; i++)
                response.Rows.Add(StatementStatsRowOf(shapes[i].Row));

            // A table that holds nothing has refused nothing, so an unused feature costs one statement.
            if (shapes.Count > 0 && options.EngineMetricsEnabled)
                response.UncountedExecutions = await ReadUncountedExecutionsAsync(principal).ConfigureAwait(false);

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    private DashboardStatementStatsRow StatementStatsRowOf(QueryResultRow row)
    {
        string sql = Text(row, "sample_sql");

        // The engine cuts the sample to slow_query_log_max_sql_length and keeps no flag for it. A
        // sample of exactly that length is taken as cut.
        bool truncated = sql.Length > MaxStatementStatsSqlLength || sql.Length == options.SlowQueryLogMaxSqlLength;

        return new DashboardStatementStatsRow(
            Database: Text(row, "database"),
            ShapeId: Text(row, "shape_id"),
            Kind: Text(row, "kind"),
            Calls: Integer(row, "calls"),
            Errors: Integer(row, "errors"),
            Retries: Integer(row, "retries"),
            TotalMs: Number(row, "total_ms") ?? 0,
            SumSqMs: Number(row, "sum_sq_ms") ?? 0,
            MinMs: Number(row, "min_ms") ?? 0,
            MaxMs: Number(row, "max_ms") ?? 0,
            MeanMs: Number(row, "mean_ms") ?? 0,
            StddevMs: Number(row, "stddev_ms") ?? 0,
            Cv: Number(row, "cv") ?? 0,
            RowsRead: Integer(row, "rows_read"),
            RowsReturned: Integer(row, "rows_returned"),
            FullScans: Integer(row, "full_scans"),
            Spills: Integer(row, "spills"),
            PlanChanges: Integer(row, "plan_changes"),
            LastPlan: NullableText(row, "last_plan"),
            FirstSeenAt: Text(row, "first_seen_at"),
            LastSeenAt: Text(row, "last_seen_at"),
            Truncated: truncated,
            Sql: CutText(sql, MaxStatementStatsSqlLength));
    }

    /// <summary>
    /// Executions the full statement table refused, or null when the node does not report the counter.
    /// The statement itself has no column for it.
    /// </summary>
    private async Task<long?> ReadUncountedExecutionsAsync(Principal? principal)
    {
        await foreach (QueryResultRow row in RunServerStatementAsync("SHOW ENGINE STATS LIKE 'statement_stats.dropped'", principal).ConfigureAwait(false))
            return Integer(row, "count");

        return null;
    }

    /// <summary>
    /// The database registry, filtered to what the caller may see.
    ///
    /// <para>This reads the registry and the descriptor cache only. It opens no database, which is
    /// what makes it safe on the refresh timer — see the table endpoint for the half that is not.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/databases")]
    public async Task<IActionResult> GetDatabases()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DatabaseRegistry registry = await executor.GetDatabaseRegistryAsync().ConfigureAwait(false);
            IReadOnlyList<DatabaseRegistryEntry> entries = registry.List();

            // A branch records its parent by id, and the panel shows names. Build the map once
            // rather than scanning the list per row.
            Dictionary<string, string> namesById = new(entries.Count, StringComparer.Ordinal);
            foreach (DatabaseRegistryEntry entry in entries)
                namesById[entry.Id] = entry.Name;

            DashboardDatabasesResponse response = new();

            foreach (DatabaseRegistryEntry entry in entries.OrderBy(e => e.Name, StringComparer.Ordinal))
            {
                // A database the caller has no grant on is simply absent, matching SHOW DATABASES.
                if (principal is not null && !principal.CanSeeDatabase(entry.Id))
                    continue;

                // The parent is named under the same rule: a caller with no grant on it sees no parent,
                // as SHOW ANCESTORS returns no row for it.
                string? parent = null;
                if (entry.Ancestors.Count > 0)
                {
                    string parentId = entry.Ancestors[0].DatabaseId;
                    if (principal is null || principal.CanSeeDatabase(parentId))
                        parent = namesById.TryGetValue(parentId, out string? parentName) ? parentName : parentId;
                }

                response.Databases.Add(new DashboardDatabaseRow
                {
                    Name = entry.Name,
                    Id = entry.Id,
                    BranchedFrom = parent,
                    Resident = executor.IsDatabaseResident(entry.Id),
                });
            }

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// Relations of one database, for the drill-down panel.
    ///
    /// <para><b>Never call this from a refresh timer.</b> Unlike the registry listing, this opens a
    /// <c>DatabaseDescriptor</c>. A descriptor loaded on a schedule defeats idle eviction, so every
    /// database an operator can see would stay resident for as long as a browser tab is open — the
    /// page would quietly pin the whole fleet's working set. The client requests it on an explicit
    /// selection and never repeats it.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/databases/{database}/tables")]
    public async Task<IActionResult> GetTables(string database)
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {

            if (string.IsNullOrWhiteSpace(database))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "A database name is required");

            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardTablesResponse response = new() { Database = database };

            await foreach (QueryResultRow row in RunDatabaseStatementAsync(database, "SHOW TABLES", principal).ConfigureAwait(false))
                response.Tables.Add(new DashboardTableRow { Name = Text(row, "tables") });

            await foreach (QueryResultRow row in RunDatabaseStatementAsync(database, "SHOW VIEWS", principal).ConfigureAwait(false))
                response.Tables.Add(new DashboardTableRow { Name = Text(row, "views"), Kind = "view" });

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// How statements used each index of one database, on this node (<c>scope=node</c>) or on every member
    /// (<c>scope=cluster</c>), the indexes that only take writes first.
    ///
    /// <para><b>Never call this from a refresh timer.</b> It opens a <c>DatabaseDescriptor</c>, with the
    /// effect on idle eviction that <see cref="GetTables"/> describes. The client requests it on a
    /// selection and on its refresh button. Cluster scope also makes one request per peer. It opens the
    /// database on this node only.</para>
    ///
    /// <para>The privilege gate is the one of <c>SHOW [CLUSTER] INDEX USAGE</c>, a superuser or the MONITOR
    /// privilege, and it is checked before the database opens (see <see cref="RunDatabaseStatementAsync"/>).
    /// Any other caller with a grant on the database gets 403. One with no grant gets the 404 of a name
    /// that is not registered, so the route does not tell which databases exist.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/databases/{database}/index-usage")]
    public async Task<IActionResult> GetIndexUsage(string database, [FromQuery] string? scope = null)
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            bool cluster = IsClusterScope(scope);

            if (string.IsNullOrWhiteSpace(database))
                throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "A database name is required");

            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardIndexUsageResponse response = new()
            {
                Scope = cluster ? "cluster" : "node",
                Database = database,
                Node = ResolveLocalEndpoint(),
            };

            if (cluster)
                await ReadClusterIndexUsageAsync(response, database, principal).ConfigureAwait(false);
            else
                await ReadNodeIndexUsageAsync(response, database, principal).ConfigureAwait(false);

            List<DashboardIndexUsageRow> rows = response.Rows;
            foreach (DashboardIndexUsageRow row in rows)
                response.WithoutReads += row.NoReads ? 1 : 0;

            rows.Sort(static (a, b) =>
            {
                int compared = b.NoReads.CompareTo(a.NoReads);
                if (compared == 0)
                    compared = b.Writes.CompareTo(a.Writes);
                if (compared == 0)
                    compared = string.CompareOrdinal(a.Table, b.Table);

                return compared != 0 ? compared : string.CompareOrdinal(a.Index, b.Index);
            });

            response.Indexes = rows.Count;
            if (rows.Count > MaxIndexUsageRows)
            {
                response.Omitted = rows.Count - MaxIndexUsageRows;
                rows.RemoveRange(MaxIndexUsageRows, response.Omitted);
            }

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    private async Task ReadNodeIndexUsageAsync(DashboardIndexUsageResponse response, string database, Principal? principal)
    {
        response.CountingEnabled = options.IndexUsageEnabled;

        await foreach (QueryResultRow row in RunDatabaseStatementAsync(database, "SHOW INDEX USAGE", principal).ConfigureAwait(false))
        {
            DashboardIndexUsageRow usage = new(
                Table: Text(row, "table"),
                Index: Text(row, "index"),
                Unique: Flag(row, "unique"),
                Reads: Integer(row, "reads"),
                ConstraintReads: Integer(row, "constraint_reads"),
                EntriesRead: Integer(row, "entries_read"),
                Writes: Integer(row, "writes"),
                LastReadAt: NullableText(row, "last_read_at"),
                TrackedSince: Text(row, "tracked_since"),
                NoReads: false);

            response.Rows.Add(usage with { NoReads = response.CountingEnabled && OnlyTakesWrites(usage) });
        }
    }

    private async Task ReadClusterIndexUsageAsync(DashboardIndexUsageResponse response, string database, Principal? principal)
    {
        List<QueryResultRow> rows = [];
        await foreach (QueryResultRow row in RunDatabaseStatementAsync(database, "SHOW CLUSTER INDEX USAGE", principal).ConfigureAwait(false))
            rows.Add(row);

        // The roster of a standalone node can name quorum witnesses, which serve no statements.
        IEnumerable<string> roster = kahuna.IsClusterMode
            ? kahuna.Raft.GetMembership().Members.Select(static member => member.Endpoint)
            : [];

        MergeClusterIndexUsage(response, rows, roster);
    }

    /// <summary>
    /// Adds up the rows of <c>SHOW CLUSTER INDEX USAGE</c> into one row per index.
    ///
    /// <para><b>When an index can be flagged.</b> "No reads" is a claim about the whole cluster, so it
    /// needs a full answer: every member of the committed roster is in the sums, and every one of them
    /// counts. If a member is missing or has <c>index_usage_enabled</c> off, no index is flagged, because
    /// that member can be the one that reads it.</para>
    ///
    /// <para>The roster is compared as well as the error rows. The statement asks the peers this node has
    /// in its Raft peer list, and that list is refreshed on its own schedule, so it can miss a member that
    /// joined a moment ago.</para>
    /// </summary>
    /// <param name="roster">The endpoints of the committed roster, or nothing on a standalone node.</param>
    internal static void MergeClusterIndexUsage(
        DashboardIndexUsageResponse response, IEnumerable<QueryResultRow> rows, IEnumerable<string> roster)
    {
        Dictionary<(string Table, string Index), (bool Unique, List<DashboardIndexUsageNodeRow> Nodes)> byIndex = new();
        HashSet<string> known = new(StringComparer.Ordinal);

        foreach (QueryResultRow row in rows)
        {
            string node = Text(row, "node");
            string? error = NullableText(row, "error");

            if (known.Add(node))
                response.Nodes.Add(new DashboardIndexUsageNode(node, error is null ? Flag(row, "counting") : null, error));

            if (error is not null)
                continue;

            (string, string) key = (Text(row, "table"), Text(row, "index"));
            if (!byIndex.TryGetValue(key, out (bool Unique, List<DashboardIndexUsageNodeRow> Nodes) index))
                byIndex[key] = index = (Flag(row, "unique"), []);

            index.Nodes.Add(new DashboardIndexUsageNodeRow(
                Node: node,
                Reads: Integer(row, "reads"),
                ConstraintReads: Integer(row, "constraint_reads"),
                EntriesRead: Integer(row, "entries_read"),
                Writes: Integer(row, "writes"),
                LastReadAt: NullableText(row, "last_read_at"),
                TrackedSince: Text(row, "tracked_since")));
        }

        // Without an index there is no row of a node that answered, so nothing says who did. There is
        // also nothing to flag.
        if (byIndex.Count > 0)
        {
            foreach (string member in roster)
            {
                if (known.Add(member))
                    response.Nodes.Add(new DashboardIndexUsageNode(member, Counting: null, "Not asked: it is in the roster, and this node does not have it as a peer yet"));
            }
        }

        response.CountingEnabled = response.Nodes.TrueForAll(static node => node.Counting != false);
        bool complete = response.Nodes.TrueForAll(static node => node.Counting == true);

        foreach (((string table, string index), (bool unique, List<DashboardIndexUsageNodeRow> nodes)) in byIndex)
        {
            DashboardIndexUsageRow usage = MergeNodes(table, index, unique, nodes);
            response.Rows.Add(usage with { NoReads = complete && OnlyTakesWrites(usage) });
        }
    }

    /// <summary>
    /// One row for an index from the counts of each node. The times are ISO-8601 UTC text of one fixed
    /// length, so their ordinal order is their time order.
    /// </summary>
    private static DashboardIndexUsageRow MergeNodes(string table, string index, bool unique, IReadOnlyList<DashboardIndexUsageNodeRow> nodes)
    {
        long reads = 0, constraintReads = 0, entriesRead = 0, writes = 0;
        string? lastRead = null;
        string trackedSince = "";

        foreach (DashboardIndexUsageNodeRow node in nodes)
        {
            reads += node.Reads;
            constraintReads += node.ConstraintReads;
            entriesRead += node.EntriesRead;
            writes += node.Writes;

            if (node.LastReadAt is not null && string.CompareOrdinal(node.LastReadAt, lastRead) > 0)
                lastRead = node.LastReadAt;
            if (string.CompareOrdinal(node.TrackedSince, trackedSince) > 0)
                trackedSince = node.TrackedSince;
        }

        return new DashboardIndexUsageRow(
            table, index, unique, reads, constraintReads, entriesRead, writes, lastRead, trackedSince, NoReads: false, nodes);
    }

    /// <summary>
    /// Whether the counts show an index that cost writes and served nothing. Three kinds of index are
    /// never reported, because zero reads do not make them removable: a unique index and the primary key
    /// enforce a constraint also when nothing reads them, and an index that belongs to the engine cannot
    /// be dropped on its own.
    /// </summary>
    private static bool OnlyTakesWrites(DashboardIndexUsageRow usage) =>
        usage is { Reads: 0, ConstraintReads: 0, Writes: > 0, Unique: false }
        && !usage.Index.StartsWith(EngineIndexPrefix);

    /// <summary>
    /// Resolved configuration plus the live cluster-settings overlay. Superuser only, because
    /// <c>SHOW CLUSTER SETTINGS</c> is. <c>SHOW VARIABLES</c> also accepts the MONITOR privilege, so the
    /// cluster settings run first: a refused caller then reads the bar of the whole panel, and a MONITOR
    /// account is not told that MONITOR is enough.
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/config")]
    public async Task<IActionResult> GetConfig()
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardConfigResponse response = new();

            // An engine composed without a cluster-settings service rejects the statement. That is a
            // shape of this deployment, not a fault, so it is reported as a flag: throwing here would
            // blank a panel that has perfectly good variables to show. A refused caller is not caught
            // here and gets the superuser bar.
            try
            {
                await foreach (QueryResultRow row in RunServerStatementAsync("SHOW CLUSTER SETTINGS", principal).ConfigureAwait(false))
                    response.ClusterSettings.Add(new DashboardClusterSettingRow(
                        Text(row, "setting"), Text(row, "value")));

                response.OverlayAvailable = true;
            }
            catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.InvalidInternalOperation)
            {
                response.OverlayAvailable = false;
            }

            await foreach (QueryResultRow row in RunServerStatementAsync("SHOW VARIABLES", principal).ConfigureAwait(false))
                response.Variables.Add(new DashboardVariableRow(
                    Name: Text(row, "variable"),
                    Value: Text(row, "value"),
                    Default: Text(row, "default"),
                    Source: Text(row, "source"),
                    Mutability: Text(row, "mutability"),
                    Scope: Text(row, "scope")));

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The open explicit transactions and the running statements, of this node
    /// (<c>scope=node</c>) or of every member (<c>scope=cluster</c>).
    ///
    /// <para>It runs <c>SHOW [CLUSTER] TRANSACTIONS</c> and then <c>SHOW [CLUSTER] QUERIES</c>
    /// through the executor, one after the other. The statements filter the rows to the caller, mask
    /// credential literals, and give a peer that did not answer one error row; this endpoint repeats
    /// none of that. Each list is filled on its own, so a refusal of one statement leaves the other
    /// list intact.</para>
    ///
    /// <para><b>Cost.</b> Node scope reads two in-memory registries and makes no peer call. Cluster
    /// scope makes one request per peer for each statement and takes a slot of
    /// <c>cluster_activity_max_concurrent_fan_outs</c> while it runs; the page therefore asks for it
    /// on demand only. A <c>CADB0558</c> refusal marks the list stale instead of failing it.</para>
    ///
    /// <para><b>The poll hides itself.</b> <c>SHOW QUERIES</c> lists the statement that runs it. The
    /// row of this request's own <c>SHOW QUERIES</c> (same node, same connection, same text) is
    /// dropped, so a page left open does not show its own poll as activity.</para>
    ///
    /// <para>Rows are sorted on the server before the cap, so the cap drops the least interesting
    /// ones: transactions by idle time and then age, statements by elapsed time, peer error rows
    /// first.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/activity")]
    public async Task<IActionResult> GetActivity([FromQuery] string? scope = null)
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            bool cluster = IsClusterScope(scope);
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardActivityResponse response = new()
            {
                Scope = cluster ? "cluster" : "node",
                Node = ResolveLocalEndpoint(),
                Rows = options.AuthenticationEnabled && principal?.CanMonitorNode != true ? "own" : "all",
                StatementsListed = options.QueryActivityEnabled,
                CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            };

            List<DashboardTransactionRow> transactions = [];
            try
            {
                await foreach (QueryResultRow row in RunServerStatementAsync(
                    cluster ? ShowClusterTransactionsSql : ShowTransactionsSql, principal).ConfigureAwait(false))
                    transactions.Add(ReadTransactionRow(row));
            }
            catch (CamusDBException e)
            {
                transactions.Clear();
                RecordListFailure(response.Transactions, e);
            }

            string pollSql = cluster ? ShowClusterQueriesSql : ShowQueriesSql;
            string? ownConnection = Core.Diagnostics.StatementOrigin.Current?.Connection?.Id;

            List<DashboardStatementRow> statements = [];
            try
            {
                await foreach (QueryResultRow row in RunServerStatementAsync(pollSql, principal).ConfigureAwait(false))
                {
                    DashboardStatementRow statement = ReadStatementRow(row);
                    if (IsOwnPoll(statement, pollSql, response.Node, ownConnection))
                        continue;

                    statements.Add(statement);
                }
            }
            catch (CamusDBException e)
            {
                statements.Clear();
                RecordListFailure(response.Statements, e);
            }

            LinkStatementsToTransactions(statements, transactions);

            // Peer error rows first, so the cap never drops the row that says a node did not answer.
            transactions.Sort(static (a, b) =>
            {
                int byError = (b.Error is not null).CompareTo(a.Error is not null);
                if (byError != 0)
                    return byError;

                int byIdle = (b.IdleMs ?? 0).CompareTo(a.IdleMs ?? 0);
                return byIdle != 0 ? byIdle : (b.AgeMs ?? 0).CompareTo(a.AgeMs ?? 0);
            });

            statements.Sort(static (a, b) =>
            {
                int byError = (b.Error is not null).CompareTo(a.Error is not null);
                return byError != 0 ? byError : (b.ElapsedMs ?? 0).CompareTo(a.ElapsedMs ?? 0);
            });

            CapInto(response.Transactions, transactions);
            CapInto(response.Statements, statements);

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// The open client connections of this node (<c>scope=node</c>) or of every member
    /// (<c>scope=cluster</c>), from <c>SHOW [CLUSTER] CONNECTIONS</c>.
    ///
    /// <para><b>Separate from <see cref="GetActivity"/> because of its cost.</b> Cluster scope makes one
    /// more request per peer and takes one more slot of
    /// <c>cluster_activity_max_concurrent_fan_outs</c>. An operator who looks at transactions does not
    /// pay for a list that is not open.</para>
    ///
    /// <para><b>The poll does not count itself.</b> The <c>SHOW CONNECTIONS</c> of this request is a
    /// running statement on the connection that carried the request.
    /// <see cref="WithoutOwnPoll"/> takes it out of that row's count. Without that, the page's own
    /// connection would always look busy and sort first.</para>
    ///
    /// <para>The order and the cap are in <see cref="FillConnections"/>.</para>
    /// </summary>
    [HttpGet]
    [Route("/v1/dashboard/connections")]
    public async Task<IActionResult> GetConnections([FromQuery] string? scope = null)
    {
        IActionResult? refusal = RefuseIfUnavailable();
        if (refusal is not null)
            return refusal;

        try
        {
            bool cluster = IsClusterScope(scope);
            Principal? principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            DashboardConnectionsResponse response = new()
            {
                Scope = cluster ? "cluster" : "node",
                Node = ResolveLocalEndpoint(),
                Rows = options.AuthenticationEnabled && principal?.CanMonitorNode != true ? "own" : "all",
                StatementsCounted = options.QueryActivityEnabled,
                CapturedAtUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            };

            string? ownConnection = Core.Diagnostics.StatementOrigin.Current?.Connection?.Id;

            List<DashboardConnectionRow> connections = [];
            try
            {
                await foreach (QueryResultRow row in RunServerStatementAsync(
                    cluster ? ShowClusterConnectionsSql : ShowConnectionsSql, principal).ConfigureAwait(false))
                    connections.Add(WithoutOwnPoll(ReadConnectionRow(row), ownConnection, options.QueryActivityEnabled));
            }
            catch (CamusDBException e)
            {
                connections.Clear();
                RecordListFailure(response.Connections, e);
            }

            FillConnections(response, connections);

            return new JsonResult(response);
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// Runs <c>CANCEL QUERY @id</c> with the query id in the body bound as <c>@id</c>.
    ///
    /// <para>The id is a bound parameter and never part of the SQL text, so it needs no check of its
    /// own beyond a length cap: an id of any other shape is an id that matches no statement, and the
    /// statement answers it as it answers any unknown id. The statement decides everything else:
    /// whether the caller may see the statement, which node owns it, and whether it is a read that a
    /// cancel can stop.</para>
    /// </summary>
    [HttpPost]
    [Route(DashboardSession.CancelQueryRoute)]
    public async Task<IActionResult> CancelQuery()
    {
        IActionResult? refusal = RefuseIfUnavailable() ?? RefuseIfForged();
        if (refusal is not null)
            return refusal;

        string? queryId = null;
        Principal? principal = null;

        try
        {
            DashboardCancelQueryRequest? request = await ReadActionBodyAsync<DashboardCancelQueryRequest>().ConfigureAwait(false);
            queryId = request?.QueryId;

            RequireActivityId(queryId, "queryId");

            principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
                txnState: null!,
                database: "",
                sql: CancelQuerySql,
                parameters: BindActivityId(queryId!),
                principal: principal)).ConfigureAwait(false);

            LogAction("cancel query", queryId, principal, "cancelled");
            return new JsonResult(new DashboardActionResponse { Outcome = "cancelled" });
        }
        catch (CamusDBException e)
        {
            LogAction("cancel query", queryId, principal, e.Code);
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    /// <summary>
    /// Runs <c>KILL TRANSACTION @id</c> with the transaction id in the body bound as <c>@id</c>.
    ///
    /// <para>The id is bound for the reason <see cref="CancelQuery"/> gives. The statement records the
    /// caller's user, client address and node on the killed transaction, so its client's error names
    /// who ended it, as for a kill sent over SQL.</para>
    /// </summary>
    [HttpPost]
    [Route(DashboardSession.KillTransactionRoute)]
    public async Task<IActionResult> KillTransaction()
    {
        IActionResult? refusal = RefuseIfUnavailable() ?? RefuseIfForged();
        if (refusal is not null)
            return refusal;

        string? transactionId = null;
        Principal? principal = null;

        try
        {
            DashboardKillTransactionRequest? request = await ReadActionBodyAsync<DashboardKillTransactionRequest>().ConfigureAwait(false);
            transactionId = request?.TransactionId;

            RequireActivityId(transactionId, "transactionId");

            principal = await ResolveRequestPrincipalAsync().ConfigureAwait(false);

            await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(
                txnState: null!,
                database: "",
                sql: KillTransactionSql,
                parameters: BindActivityId(transactionId!),
                principal: principal)).ConfigureAwait(false);

            LogAction("kill transaction", transactionId, principal, "killed");
            return new JsonResult(new DashboardActionResponse { Outcome = "killed" });
        }
        catch (CamusDBException e)
        {
            LogAction("kill transaction", transactionId, principal, e.Code);
            return Failure(e);
        }
        catch (Exception e)
        {
            return Unexpected(e);
        }
    }

    // ── Helpers ─────────────────────────────────────────────────────────────

    private const string ShowTransactionsSql = "SHOW TRANSACTIONS";
    private const string ShowClusterTransactionsSql = "SHOW CLUSTER TRANSACTIONS";
    private const string ShowQueriesSql = "SHOW QUERIES";
    private const string ShowClusterQueriesSql = "SHOW CLUSTER QUERIES";
    private const string ShowConnectionsSql = "SHOW CONNECTIONS";
    private const string ShowClusterConnectionsSql = "SHOW CLUSTER CONNECTIONS";

    /// <summary>The <c>kind</c> of a connection that another node opened.</summary>
    private const string PeerConnectionKind = "peer";

    /// <summary>
    /// Ceiling on each activity list. A busy node can run thousands of statements at once, and a
    /// table polled every few seconds is not where an operator reads them; <c>SHOW QUERIES</c> is.
    /// What the cap drops is counted in <c>omitted</c>.
    /// </summary>
    private const int MaxActivityRows = 200;

    /// <summary>Characters of statement text per activity row, as for the slow-query panel.</summary>
    private const int MaxActivitySqlLength = 300;

    /// <summary>Largest action body read. A body holds one id; anything larger is not a dashboard request.</summary>
    private const int MaxActionBodyBytes = 4096;

    /// <summary>
    /// True for <c>cluster</c>, false for <c>node</c> or no value. Any other value is refused, so a
    /// misspelled scope never passes for the answer of the other one.
    /// </summary>
    private static bool IsClusterScope(string? scope)
    {
        if (string.IsNullOrEmpty(scope) || string.Equals(scope, "node", StringComparison.Ordinal))
            return false;

        if (string.Equals(scope, "cluster", StringComparison.Ordinal))
            return true;

        throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "scope must be 'node' or 'cluster'");
    }

    private static DashboardTransactionRow ReadTransactionRow(QueryResultRow row)
    {
        string? lastSql = NullableText(row, "last_sql");
        bool truncated = lastSql is not null && lastSql.Length > MaxActivitySqlLength;

        return new DashboardTransactionRow
        {
            TransactionId = Text(row, "transaction_id"),
            Node = Text(row, "node"),
            Database = NullableText(row, "database_name"),
            User = NullableText(row, "user_name"),
            ClientAddress = NullableText(row, "client_address"),
            Transport = NullableText(row, "transport"),
            Isolation = NullableText(row, "isolation"),
            Locking = NullableText(row, "locking"),
            Mode = NullableText(row, "mode"),
            StartedAt = NullableText(row, "started_at"),
            AgeMs = Number(row, "age_ms"),
            IdleMs = Number(row, "idle_ms"),
            State = NullableText(row, "state"),
            QueryId = NullableText(row, "query_id"),
            LastSql = truncated ? CutText(lastSql!, MaxActivitySqlLength) : lastSql,
            LastSqlTruncated = truncated,
            ModifiedKeys = Integer(row, "modified_keys"),
            HoldsDdlLock = Flag(row, "holds_ddl_lock"),
            Error = NullableText(row, "error"),
        };
    }

    private static DashboardStatementRow ReadStatementRow(QueryResultRow row)
    {
        string? sql = NullableText(row, "sql");
        bool truncated = sql is not null && sql.Length > MaxActivitySqlLength;

        return new DashboardStatementRow
        {
            QueryId = Text(row, "query_id"),
            Node = Text(row, "node"),
            ConnectionId = NullableText(row, "connection_id"),
            ClientAddress = NullableText(row, "client_address"),
            Transport = NullableText(row, "transport"),
            User = NullableText(row, "user_name"),
            Database = NullableText(row, "database_name"),
            TransactionId = NullableText(row, "transaction_id"),
            Isolation = NullableText(row, "isolation"),
            Kind = NullableText(row, "kind"),
            Phase = NullableText(row, "phase"),
            StartedAt = NullableText(row, "started_at"),
            ElapsedMs = Number(row, "elapsed_ms"),
            RowsReturned = Integer(row, "rows_returned"),
            Cancellable = Flag(row, "cancellable"),
            CancelRequested = Flag(row, "cancel_requested"),
            Sql = truncated ? CutText(sql!, MaxActivitySqlLength) : sql,
            SqlTruncated = truncated,
            Error = NullableText(row, "error"),
        };
    }

    private static DashboardConnectionRow ReadConnectionRow(QueryResultRow row) => new()
    {
        ConnectionId = Text(row, "connection_id"),
        Node = Text(row, "node"),
        ClientAddress = NullableText(row, "client_address"),
        Protocol = NullableText(row, "protocol"),
        Kind = NullableText(row, "kind"),
        User = NullableText(row, "user_name"),
        OpenedAt = NullableText(row, "opened_at"),
        AgeMs = Number(row, "age_ms"),
        IdleMs = Number(row, "idle_ms"),
        Requests = Integer(row, "requests"),
        ActiveStatements = Integer(row, "active_queries"),
        OpenStreams = Integer(row, "open_streams"),
        Error = NullableText(row, "error"),
    };

    /// <summary>
    /// Flags the connection that carried this request and takes this request's own statement out of
    /// its count. With <paramref name="statementsCounted"/> false the statement was never registered,
    /// so there is nothing to take out.
    /// </summary>
    private static DashboardConnectionRow WithoutOwnPoll(DashboardConnectionRow row, string? ownConnection, bool statementsCounted)
    {
        if (ownConnection is null || !string.Equals(row.ConnectionId, ownConnection, StringComparison.Ordinal))
            return row;

        row.CarriedThisRequest = true;
        if (statementsCounted && row.ActiveStatements > 0)
            row.ActiveStatements--;

        return row;
    }

    /// <summary>
    /// Counts <paramref name="connections"/>, sorts them and fills the capped list of
    /// <paramref name="response"/>.
    ///
    /// <para>Peer error rows come first, then the clients by active statements and by idle time, then
    /// the node-to-node connections. The page hides the node-to-node rows until the operator asks for
    /// them, and they are idle for long times. Sorted among the clients, they would push client rows
    /// past the cap and leave the page with fewer rows than it can show.</para>
    /// </summary>
    internal static void FillConnections(DashboardConnectionsResponse response, List<DashboardConnectionRow> connections)
    {
        foreach (DashboardConnectionRow connection in connections)
        {
            if (connection.Error is not null)
                continue;

            if (IsPeer(connection))
                response.Peers++;
            else
                response.Clients++;
        }

        connections.Sort(static (a, b) =>
        {
            int byError = (b.Error is not null).CompareTo(a.Error is not null);
            if (byError != 0)
                return byError;

            int byKind = IsPeer(a).CompareTo(IsPeer(b));
            if (byKind != 0)
                return byKind;

            int byActive = b.ActiveStatements.CompareTo(a.ActiveStatements);
            if (byActive != 0)
                return byActive;

            return (b.IdleMs ?? 0).CompareTo(a.IdleMs ?? 0);
        });

        CapInto(response.Connections, connections);
    }

    private static bool IsPeer(DashboardConnectionRow row) =>
        string.Equals(row.Kind, PeerConnectionKind, StringComparison.Ordinal);

    /// <summary>
    /// True for the row of the <c>SHOW QUERIES</c> this request runs. It is the only statement on
    /// this node with exactly that text, on this request's connection, while the list is built. A
    /// second dashboard tab that shares the connection is a dashboard poll too, so dropping its row
    /// as well hides nothing an operator needs.
    /// </summary>
    private static bool IsOwnPoll(DashboardStatementRow row, string pollSql, string localNode, string? ownConnection) =>
        row.Error is null &&
        string.Equals(row.Node, localNode, StringComparison.Ordinal) &&
        string.Equals(row.Sql, pollSql, StringComparison.Ordinal) &&
        string.Equals(row.ConnectionId, ownConnection, StringComparison.Ordinal);

    /// <summary>
    /// Sets <see cref="DashboardStatementRow.KillTransactionId"/> on each statement whose transaction
    /// is in <paramref name="transactions"/>. A statement reports its transaction as the client handle
    /// <c>{L}.{C}</c>, and the transaction id ends with <c>-t{L}.{C}</c>, on the same node.
    /// </summary>
    private static void LinkStatementsToTransactions(List<DashboardStatementRow> statements, List<DashboardTransactionRow> transactions)
    {
        if (statements.Count == 0 || transactions.Count == 0)
            return;

        Dictionary<(string Node, string Handle), string> byHandle = new(transactions.Count);
        foreach (DashboardTransactionRow transaction in transactions)
        {
            int marker = transaction.TransactionId.IndexOf("-t", StringComparison.Ordinal);
            if (transaction.Error is null && marker > 0)
                byHandle[(transaction.Node, transaction.TransactionId[(marker + 2)..])] = transaction.TransactionId;
        }

        foreach (DashboardStatementRow statement in statements)
        {
            if (statement.TransactionId is { } handle &&
                byHandle.TryGetValue((statement.Node, handle), out string? id))
                statement.KillTransactionId = id;
        }
    }

    private void RecordListFailure<TRow>(DashboardActivityList<TRow> list, CamusDBException e)
    {
        // Too many cluster lists at once is a moment of load, not a fault of this list.
        if (e.Code == CamusDBErrorCodes.ConcurrencyLimitExceeded)
        {
            list.Stale = true;
            return;
        }

        LogCommandFailure(e);
        list.Failure = new DashboardFailureResponse { Code = e.Code, Message = e.Message };
    }

    private static void CapInto<TRow>(DashboardActivityList<TRow> list, List<TRow> rows)
    {
        if (rows.Count > MaxActivityRows)
        {
            list.Omitted = rows.Count - MaxActivityRows;
            rows.RemoveRange(MaxActivityRows, rows.Count - MaxActivityRows);
        }

        list.Rows = rows;
    }

    /// <summary>
    /// The same check the authentication middleware runs before it reads a credential. Repeated here
    /// so an action is refused even when the request reached it by a path the middleware's match did
    /// not cover.
    /// </summary>
    private IActionResult? RefuseIfForged()
    {
        DashboardSession.ActionRefusal? refusal = DashboardSession.RefuseForgedAction(Request, options.AuthenticationEnabled);
        if (refusal is not { } refused)
            return null;

        return new JsonResult(new DashboardFailureResponse
        {
            Code = refused.StatusCode == StatusCodes.Status403Forbidden
                ? CamusDBErrorCodes.InsufficientPrivilege
                : CamusDBErrorCodes.InvalidInput,
            Message = refused.Message,
        })
        {
            StatusCode = refused.StatusCode,
        };
    }

    /// <summary>
    /// Reads a small JSON action body. A body over <see cref="MaxActionBodyBytes"/>, or one that is not
    /// JSON, answers <see cref="CamusDBErrorCodes.InvalidInput"/>.
    /// </summary>
    private async Task<T?> ReadActionBodyAsync<T>() where T : class
    {
        if (Request.ContentLength > MaxActionBodyBytes)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "The request body is too large");

        byte[] buffer = new byte[MaxActionBodyBytes + 1];
        int length = 0;
        int read;
        while (length < buffer.Length &&
               (read = await Request.Body.ReadAsync(buffer.AsMemory(length), HttpContext.RequestAborted).ConfigureAwait(false)) > 0)
            length += read;

        if (length > MaxActionBodyBytes)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, "The request body is too large");

        if (length == 0)
            return null;

        try
        {
            return System.Text.Json.JsonSerializer.Deserialize<T>(buffer.AsSpan(0, length), jsonOptions);
        }
        catch (System.Text.Json.JsonException e)
        {
            throw InvalidRequestBody(e);
        }
    }

    private const string CancelQuerySql = "CANCEL QUERY @id";
    private const string KillTransactionSql = "KILL TRANSACTION @id";

    /// <summary>
    /// Longest id an action accepts. A query id is about 30 characters and a transaction id about 45;
    /// anything longer is no id the node minted, and the cap keeps a body of junk out of the statement
    /// and the log.
    /// </summary>
    private const int MaxActivityIdLength = 64;

    /// <summary>Refuses a missing, empty or over-long id with <see cref="CamusDBErrorCodes.InvalidInput"/>.</summary>
    private static void RequireActivityId(string? id, string field)
    {
        if (string.IsNullOrEmpty(id))
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{field} is required");

        if (id.Length > MaxActivityIdLength)
            throw new CamusDBException(CamusDBErrorCodes.InvalidInput, $"{field} is longer than any id");
    }

    /// <summary>
    /// <paramref name="text"/> cut to at most <paramref name="max"/> characters. A cut that would split a
    /// surrogate pair keeps one character less, so the page never shows half of an emoji as U+FFFD.
    /// </summary>
    internal static string CutText(string text, int max)
    {
        if (text.Length <= max)
            return text;

        int length = char.IsHighSurrogate(text[max - 1]) ? max - 1 : max;
        return text[..length];
    }

    /// <summary>The parameters that bind <paramref name="id"/> to <c>@id</c> as a string.</summary>
    private static Dictionary<string, ColumnValue> BindActivityId(string id) =>
        new(1, StringComparer.Ordinal) { ["@id"] = new ColumnValue(ColumnType.String, id) };

    /// <summary>
    /// The id as it goes into the action's log line. It is text the caller chose, so control
    /// characters become <c>?</c> and a line can never be split, and an over-long one is cut to the
    /// cap.
    /// </summary>
    private static string LoggableId(string? id)
    {
        if (string.IsNullOrEmpty(id))
            return "";

        ReadOnlySpan<char> text = id.AsSpan(0, Math.Min(id.Length, MaxActivityIdLength));
        return string.Create(text.Length, text.ToString(), static (span, source) =>
        {
            for (int i = 0; i < span.Length; i++)
                span[i] = char.IsControl(source[i]) ? '?' : source[i];
        });
    }

    /// <summary>
    /// One line per cancel or kill sent from the dashboard: what, which id, who, from where, and the
    /// outcome (<c>cancelled</c>, <c>killed</c>, or the refusal's code). Never the target's SQL text.
    /// The id passes through <see cref="LoggableId"/>, because it is text the caller chose.
    /// </summary>
    private void LogAction(string action, string? targetId, Principal? principal, string outcome)
    {
        if (!logger.IsEnabled(LogLevel.Information))
            return;

        string user =principal?.UserName ?? (options.AuthenticationEnabled ? "(unknown)" : "(authentication off)");
        string client = HttpContext.Connection.RemoteIpAddress?.ToString() ?? "";

        logger.LogInformation(
            "Dashboard {Action} '{TargetId}' by {User} from {ClientAddress}: {Outcome}",
            action, LoggableId(targetId), user, client, outcome);
    }

    /// <summary>
    /// Runs a server-level SHOW statement in-process, with no database context and no transaction.
    ///
    /// <para>The statements routed here return before the executor opens anything, so a null
    /// transaction and an empty database name are correct rather than a shortcut. Going through the
    /// executor is the point: the privilege gate, the masking of secrets and the exact column set all
    /// come from the statement, so this controller cannot disagree with the SQL surface.</para>
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> RunServerStatementAsync(string sql, Principal? principal)
    {
        ExecuteSQLTicket ticket = new(
            txnState: null!,
            database: "",
            sql: sql,
            parameters: null,
            principal: principal);

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket).ConfigureAwait(false);

        await foreach (QueryResultRow row in cursor.ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// Runs a SHOW statement that needs a database context. This opens a descriptor — see
    /// <see cref="GetTables"/> for why that must stay off the refresh timer.
    ///
    /// <para><b>The executor opens the database, never this method.</b> The executor checks the caller
    /// first, so a refused caller loads no descriptor. Taking the transaction from the database, as the
    /// SQL endpoints do, would open it before that check.</para>
    ///
    /// <para>The statement must carry a transaction, because the executor marks it as having run a
    /// statement before it dispatches. This one is synthetic and read-only, at timestamp zero. It makes
    /// no round trip to Kahuna, takes no locks, and needs no commit or rollback. It has no snapshot, so
    /// use this method only for a statement that reads the in-memory catalog and the node's
    /// counters.</para>
    /// </summary>
    private async IAsyncEnumerable<QueryResultRow> RunDatabaseStatementAsync(string database, string sql, Principal? principal)
    {
        ExecuteSQLTicket ticket = new(
            txnState: KvTransaction.CreateReadOnly(),
            database: database,
            sql: sql,
            parameters: null,
            principal: principal);

        (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket).ConfigureAwait(false);

        await foreach (QueryResultRow row in cursor.ConfigureAwait(false))
            yield return row;
    }

    /// <summary>
    /// Fail-closed gate for the whole dashboard surface. Returns the answer to send, or null when
    /// the request may proceed.
    ///
    /// <para>It refuses in three ways, and the difference between them is deliberate. A dashboard
    /// switched off answers <b>404</b>, exactly as its page does: the surface does not exist on this
    /// node, and a "forbidden" would advertise something an operator chose to remove. A credential
    /// over plaintext is refused by the usual transport rule. And with authentication disabled there
    /// is no principal to gate on at all, so the surface answers only a loopback caller that
    /// addressed it as localhost or a loopback address; <see cref="DashboardSession.RefusalFor(CamusDBOptions, HttpContext)"/>
    /// holds the rule and why the host name matters. The authentication middleware applies the same
    /// rule to every dashboard route first.</para>
    ///
    /// <para>It returns a result rather than throwing because "switched off" is not an error the
    /// engine classifies, and routing it through <see cref="CamusDBException"/> would map it to the
    /// wrong status.</para>
    /// </summary>
    private IActionResult? RefuseIfUnavailable()
    {
        if (!options.DashboardEnabled)
            return NotFound();

        try
        {
            EnsureSecureTransport();
        }
        catch (CamusDBException e)
        {
            return Failure(e);
        }

        string? notServed = DashboardSession.RefusalFor(options, HttpContext);
        if (notServed is not null)
            return Failure(new CamusDBException(CamusDBErrorCodes.InsufficientPrivilege, notServed));

        return null;
    }

    private JsonResult Failure(CamusDBException e)
    {
        LogCommandFailure(e);
        return new JsonResult(new DashboardFailureResponse { Code = e.Code, Message = e.Message })
        {
            StatusCode = CamusDBErrorCodes.GetHttpStatus(e.Code),
        };
    }

    /// <summary>
    /// Last-resort answer for a failure the engine did not classify.
    ///
    /// <para>Without it an unexpected exception reaches the framework's error handler, which answers
    /// with an HTML page. The dashboard's script asks for JSON, so it would degrade the panel with
    /// "the node did not answer" — true but useless, and it hides the real fault from whoever is
    /// looking at the page. A JSON envelope keeps the panel's message honest, and the exception is
    /// logged in full for the operator.</para>
    /// </summary>
    private JsonResult Unexpected(Exception e)
    {
        logger.LogError(e, "Dashboard request failed unexpectedly");
        return new JsonResult(new DashboardFailureResponse
        {
            // "CA0000" is the house code for a failure the engine did not classify, matching
            // the SQL endpoints.
            Code = "CA0000",
            Message = "The node could not answer this panel. The failure is in the server log.",
        })
        {
            StatusCode = StatusCodes.Status500InternalServerError,
        };
    }

    private static string ResolveVersion() =>
        Assembly.GetEntryAssembly()?.GetName().Version?.ToString() ?? "";

    private static DateTime ResolveProcessStart()
    {
        try
        {
            return System.Diagnostics.Process.GetCurrentProcess().StartTime.ToUniversalTime();
        }
        catch (Exception)
        {
            return DateTime.UtcNow;
        }
    }

    private static string Text(QueryResultRow row, string column) =>
        row.Row.TryGetValue(column, out ColumnValue? value) ? value.StrValue ?? "" : "";

    /// <summary>
    /// Reads a text cell that is meaningfully nullable. <c>user</c> is null when the node is not
    /// authenticating and <c>error_code</c> is null unless the statement failed; flattening either to
    /// an empty string would make "no identity to report" indistinguishable from an empty name.
    /// </summary>
    private static string? NullableText(QueryResultRow row, string column) =>
        row.Row.TryGetValue(column, out ColumnValue? value) && value.Type != ColumnType.Null
            ? value.StrValue
            : null;

    private static bool Flag(QueryResultRow row, string column) =>
        row.Row.TryGetValue(column, out ColumnValue? value) && value.Type != ColumnType.Null && value.BoolValue;

    /// <summary>
    /// This node's endpoint, or an empty string early in boot before one exists. A panel that names
    /// the node its rows came from is what stops an operator reading one node's log as the cluster's.
    /// </summary>
    private string ResolveLocalEndpoint()
    {
        try
        {
            return kahuna.Raft.GetLocalEndpoint();
        }
        catch (Exception)
        {
            return "";
        }
    }

    private static long Integer(QueryResultRow row, string column) =>
        row.Row.TryGetValue(column, out ColumnValue? value) ? value.LongValue : 0;

    /// <summary>Reads an integer cell whose NULL means "unknown", which must not become a 0.</summary>
    private static long? NullableInteger(QueryResultRow row, string column) =>
        row.Row.TryGetValue(column, out ColumnValue? value) && value.Type != ColumnType.Null
            ? value.LongValue
            : null;

    /// <summary>
    /// Reads a nullable numeric cell. <c>SHOW ENGINE STATS</c> leaves total/min/max/last as SQL NULL
    /// wherever the metric kind does not define them, and a null must stay null rather than become a
    /// zero the page would draw as a real reading.
    /// </summary>
    private static double? Number(QueryResultRow row, string column)
    {
        if (!row.Row.TryGetValue(column, out ColumnValue? value))
            return null;

        return value.Type switch
        {
            ColumnType.Null => null,
            ColumnType.Integer64 => value.LongValue,
            _ => value.FloatValue,
        };
    }
}
