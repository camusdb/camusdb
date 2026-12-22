/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Workload.Client;

namespace CamusDB.Workload.Cli;

/// <summary>
/// Decides which options a backend can honor, before any connection opens.
///
/// <para>The postgres backend runs the shapes whose SQL and invariants are the same on any
/// PostgreSQL-compatible database: accounts, bank, fanout, tpcc and tpch. It refuses every option that
/// depends on a CamusDB feature, instead of ignoring it, because an ignored option would put a CamusDB
/// setting in <c>manifest.json</c> that the other database never ran with, and a comparison would then
/// read the two runs as configured alike. The refused options are the pipelined wire frames, pessimistic
/// locking, the endpoint routing, the REST protocol, the driver's round-trip profile, and the probes
/// that read CamusDB's own HTTP API. The Elle and token shapes use CamusDB connections directly and
/// do not run there.</para>
///
/// <para>The bank and fanout shapes run at serializable only. A transfer reads each balance and writes
/// back the computed value. CamusDB's optimistic read committed checks at commit that no row it read has
/// changed, so a concurrent transfer to the same row aborts and retries. PostgreSQL-style read committed
/// takes a new snapshot per statement and has no such check, so the second writer overwrites the first:
/// a lost update, which the run reports as a conservation failure. That verdict describes the isolation
/// level, not the database, and the two runs would not be comparable.</para>
/// </summary>
public static class BackendSupport
{
    /// <summary>The run shapes the postgres backend supports.</summary>
    public static readonly IReadOnlyList<string> PostgresRunShapes = ["accounts", "bank", "fanout", "tpcc", "tpch"];

    /// <summary>
    /// Parses <c>--backend</c>. Returns the message for an unknown name, or null with
    /// <paramref name="backend"/> set.
    /// </summary>
    public static string? Parse(CommonOptions o, out DatabaseBackend backend)
        => DatabaseBackends.TryParse(o.Backend, out backend)
            ? null
            : $"--backend must be camus or postgres (got '{o.Backend}').";

    /// <summary>
    /// The message for an option of <paramref name="o"/> that <paramref name="backend"/> cannot honor, or
    /// null when every option applies. Covers the options all verbs share.
    /// </summary>
    public static string? CommonError(CommonOptions o, DatabaseBackend backend)
    {
        if (backend != DatabaseBackend.Postgres)
            return null;
        if (!string.Equals(o.Protocol, "grpc", StringComparison.OrdinalIgnoreCase))
            return $"--protocol {o.Protocol} selects a CamusDB wire protocol; the postgres backend speaks the PostgreSQL protocol only.";
        if (!string.IsNullOrWhiteSpace(o.RoutingMode) || !string.IsNullOrWhiteSpace(o.RoutingNodes))
            return "--routing-mode and --routing-nodes configure the CamusDB client's routing; the postgres backend spreads " +
                   "connections over the --endpoint hosts instead.";
        return null;
    }

    /// <summary>The message for a <c>run</c> option that <paramref name="backend"/> cannot honor, or null.</summary>
    public static string? RunError(RunOptions o, DatabaseBackend backend)
    {
        if (CommonError(o, backend) is string common)
            return common;
        if (BeginWithFirstStatementError(o, backend) is string begin)
            return begin;
        if (backend != DatabaseBackend.Postgres)
            return null;
        if (!PostgresRunShapes.Contains(o.Workload))
            return $"--workload {o.Workload} runs on CamusDB only; the postgres backend runs {string.Join(", ", PostgresRunShapes)}.";
        if (o.Workload is "bank" or "fanout"
            && o.Isolation.Trim().Equals("read_committed", StringComparison.OrdinalIgnoreCase))
            return $"--workload {o.Workload} needs --isolation serializable on the postgres backend: its transfers read a balance " +
                   "and write back the computed value, which PostgreSQL-style read committed lets a concurrent transfer " +
                   "overwrite (a lost update), so the run would fail its conservation check by design.";
        if (o.Pipeline)
            return "--pipeline sends CamusDB's pipelined frames; the postgres backend sends one statement per round trip.";
        if (string.Equals(o.Locking?.Trim(), "pessimistic", StringComparison.OrdinalIgnoreCase))
            return "--locking pessimistic is a CamusDB transaction option with no PostgreSQL equivalent; leave it at optimistic.";
        if (!string.IsNullOrWhiteSpace(o.ScanProbeInterval)
            && !o.ScanProbeInterval.Trim().Equals("off", StringComparison.OrdinalIgnoreCase)
            && o.ScanProbeInterval.Trim() != "0")
            return "--scan-probe-interval pins a CamusDB connection to each gateway; it does not run on the postgres backend.";
        if (o.NodeEndpoints.Any())
            return "--node-endpoint reads CamusDB's HTTP API; it does not apply to the postgres backend.";
        if (o.ClientRoundTripProfile)
            return "--client-round-trip-profile reads the CamusDB driver's profile; Npgsql publishes none.";
        return null;
    }

    /// <summary>
    /// The message for a <c>--begin-with-first-statement</c> that cannot take effect, or null. The flag
    /// applies to the shapes that run explicit transactions one statement at a time. With
    /// <c>--pipeline</c> it adds nothing, because the pipelined shapes already send <c>BEGIN</c> inside
    /// their first exchange. On CamusDB it needs gRPC: <c>BEGIN</c> rides a pipelined send, which REST
    /// carries as one exchange per statement. On the postgres backend it is accepted and changes nothing,
    /// because Npgsql always sends <c>BEGIN</c> with the first statement.
    /// </summary>
    public static string? BeginWithFirstStatementError(RunOptions o, DatabaseBackend backend)
    {
        if (!o.BeginWithFirstStatement)
            return null;
        if (o.Workload is not ("accounts" or "bank" or "fanout" or "tpcc"))
            return $"--begin-with-first-statement applies to the accounts, bank, fanout and tpcc shapes, which run explicit transactions one statement at a time (got {o.Workload}).";
        if (o.Pipeline)
            return "--begin-with-first-statement adds nothing to --pipeline, which already sends BEGIN inside its first exchange.";
        if (backend == DatabaseBackend.Camus && !string.Equals(o.Protocol, "grpc", StringComparison.OrdinalIgnoreCase))
            return "--begin-with-first-statement needs --protocol grpc: BEGIN rides a pipelined send, which REST carries as one exchange per statement.";
        return null;
    }

    /// <summary>
    /// The largest pool an open-loop run sizes on its own. <see cref="RunOptions.MaxInFlight"/> defaults
    /// to 4,096, which as server sessions would measure the database's session overhead instead of the
    /// workload. A run that needs more passes <c>--connections</c>.
    /// </summary>
    public const int OpenLoopPoolCeiling = 512;

    /// <summary>
    /// The size of the PostgreSQL connection pool for a run. A closed-loop run keeps
    /// <see cref="RunOptions.Workers"/> operations in flight, and each needs its own connection, so the
    /// pool holds one per worker and no worker waits for a connection inside the measured window. An
    /// open-loop run holds up to <see cref="RunOptions.MaxInFlight"/> operations, capped at
    /// <see cref="OpenLoopPoolCeiling"/>. An operation takes its connection after dispatch, so a wait for
    /// one is part of its response latency, as a wait in the CamusDB client's queue is.
    /// <c>--connections</c> raises the pool in both modes.
    /// </summary>
    public static int PostgresPoolSize(RunOptions o)
    {
        int inFlight = o.Mode == "closed" ? o.Workers : Math.Min(o.MaxInFlight, OpenLoopPoolCeiling);
        return Math.Max(1, Math.Max(o.Connections, inFlight));
    }
}
