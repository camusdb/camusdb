/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

namespace CamusDB.Workload.Results;

/// <summary>
/// The run's provenance: everything needed to reproduce it and to refuse an invalid comparison against
/// a run made under different durability/settlement settings. Durability-relevant server configuration
/// is operator-supplied because the client cannot observe it; the fingerprint and seed tie the run to
/// the exact seeded data. Locking/isolation/auto-prepare/timeout and <c>ExpectFaults</c> are recorded
/// because runs under different concurrency-control or fault-tolerance settings are not comparable —
/// in particular, an <c>ExpectFaults</c> run had validity waivers active. The table count and the
/// workload kind are recorded for the same reason and because the run artifacts need them to be read:
/// the transfer ledger names rows by index, and only the table count says which table an index is in.
///
/// <para>Routing is recorded for the same reason and one more: a client silently ignores routing advice
/// naming a node outside its trust map, so a run configured for learned routing against a wrong or empty
/// map behaves exactly like a run with routing off, and nothing in its numbers says so. Recording both
/// the requested mode and the map is what lets a later reader tell those two runs apart.</para>
/// </summary>
public sealed record RunManifest(
    string ToolVersion,
    string? GitCommit,
    string Endpoint,
    string Database,
    string Protocol,
    string Mode,
    ulong Seed,
    long Rows,
    int PayloadBytes,
    int Tables,
    string WorkloadKind,
    int Workers,
    int Connections,
    int TargetOps,
    int ReadPercent,
    int WritePercent,
    int WritesPerTransaction,
    string Locking,
    string Isolation,
    bool NoAutoPrepare,
    int? RequestTimeoutSeconds,

    /// <summary>
    /// The learned-routing mode the run asked for (<c>Off</c>, <c>Learned</c>, <c>Auto</c>), or null when
    /// none was passed and the driver's own default was in force. This is the <em>requested</em> mode, not
    /// the resolved one: <c>Auto</c> demotes itself to <c>Off</c> when the trust map names fewer than two
    /// reachable addresses, and that demotion happens inside the client where the workload cannot see it.
    /// Read it together with <see cref="RoutingNodes"/>, which is what decides whether it could engage.
    /// </summary>
    string? RoutingMode,

    /// <summary>
    /// The routing trust map as passed (<c>identity=address</c> pairs), or null when none was configured.
    /// The client only ever dials addresses listed here and ignores advice naming anything else, so an
    /// empty or mistaken map is the difference between a routing run and a control run that looks
    /// identical in every other field.
    /// </summary>
    string? RoutingNodes,

    bool ExpectFaults,
    string SchemaFingerprint,
    string StartedAtUtc,
    string Runtime,
    string Os,
    int ProcessorCount,
    string ClientPackageVersion,

    /// <summary>Extra connection-string pairs appended verbatim to every client connection (e.g.
    /// <c>CoalescingDelay=0</c>), or null when none were passed. A client with different batching is a
    /// different client: the latency it measures is not comparable across values.</summary>
    string? ConnectionOptions = null,

    /// <summary>True when the write shapes sent each transaction as pipelined frames (<c>--pipeline</c>)
    /// instead of one round trip per statement. Recorded because the two are different clients: the
    /// write latency of one is not comparable to the other's, and the summary's
    /// <c>ExchangesPerWriteTxn</c> says what the mode actually achieved against the server it met.</summary>
    bool Pipeline = false,
    string TxnMode = "explicit",

    /// <summary>The TPC-H scale factor and query selection of a <c>tpch</c> run, null for every other shape.
    /// Two runs at different scales, or over different query sets, measure different work.</summary>
    string? TpchScale = null,
    string? TpchQueries = null,
    string? TpccWarehouses = null,
    string? TpccScale = null,

    /// <summary>The database driven: <c>camus</c>, or <c>postgres</c> for a PostgreSQL-compatible server
    /// over Npgsql (<c>--backend</c>). A manifest written before the option existed reads as <c>camus</c>.
    /// Runs on different backends are a cross-database comparison, which <c>compare</c> refuses unless
    /// asked with <c>--allow backend</c>.</summary>
    string Backend = "camus",

    /// <summary>Whether <c>BEGIN</c> travelled in the same exchange as each transaction's first statement:
    /// set by <c>--begin-with-first-statement</c> on CamusDB, and always true on the postgres backend,
    /// whose driver does it by itself. A manifest written before the field existed reads as false.</summary>
    bool BeginWithFirstStatement = false);
