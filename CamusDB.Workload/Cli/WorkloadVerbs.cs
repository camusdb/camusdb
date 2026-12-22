/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CommandLine;

namespace CamusDB.Workload.Cli;

/// <summary>
/// Options common to every workload verb: how to reach the server and which logical dataset to use.
/// </summary>
public abstract class CommonOptions
{
    [Option("endpoint", Required = true, HelpText = "Server endpoint, e.g. http://127.0.0.1:5096 (gRPC port). Comma-separated pool allowed. With --backend postgres: host:port list, port 26257 by default.")]
    public string Endpoint { get; set; } = "";

    [Option("backend", Default = "camus", HelpText = "Database to drive: camus (default) or postgres, a PostgreSQL-compatible server such as CockroachDB, over Npgsql. The postgres backend runs accounts, bank, fanout, tpcc and tpch.")]
    public string Backend { get; set; } = "camus";

    [Option("database", Required = true, HelpText = "Workload database name.")]
    public string Database { get; set; } = "";

    [Option("protocol", Default = "grpc", HelpText = "Wire protocol: grpc (default) or rest.")]
    public string Protocol { get; set; } = "grpc";

    [Option("seed", Default = 1847UL, HelpText = "Deterministic seed for ids, payloads, and operation selection.")]
    public ulong Seed { get; set; }

    [Option("rows", Default = 100_000L, HelpText = "Number of seeded rows across all workload tables.")]
    public long Rows { get; set; }

    [Option("tables", Default = 1, HelpText = "Number of workload tables the rows are spread over. 1 (default) uses workload_accounts; more use workload_accounts_00.. and put the dataset on every partition. Must be the same for init and run, and must not exceed --rows.")]
    public int Tables { get; set; }

    [Option("payload-bytes", Default = 256, HelpText = "Size of the deterministic payload string per row.")]
    public int PayloadBytes { get; set; }

    [Option("no-auto-prepare", Default = false, HelpText = "Append MaxAutoPrepare=0 to every connection string (read, write, setup), disabling client auto-prepare.")]
    public bool NoAutoPrepare { get; set; }

    [Option("routing-mode", HelpText = "Learned statement routing: Off, Learned, or Auto. Omitted = driver default (Auto, which engages only when --routing-nodes maps two or more distinct endpoints).")]
    public string? RoutingMode { get; set; }

    [Option("routing-nodes", HelpText = "Trust map from server node identities to endpoint pool members, e.g. '10.101.0.2:7070=http://localhost:15095,10.101.0.3:7072=http://localhost:15096'. Only mapped, pool-member addresses are ever routed to.")]
    public string? RoutingNodes { get; set; }

    [Option("request-timeout", HelpText = "Per-request timeout in seconds appended to every connection string (client default when omitted).")]
    public int? RequestTimeout { get; set; }

    [Option("connection-options", HelpText = "Extra connection-string pairs appended verbatim to every connection string (read, write, setup), e.g. 'CoalescingDelay=0;ChannelPoolSize=4'; with --backend postgres, Npgsql keys that override the defaults. Recorded in the run manifest; runs that differ here are not comparable.")]
    public string? ConnectionOptions { get; set; }
}

/// <summary>
/// Idempotently creates the database/table/index and seeds the deterministic dataset. Setup runs
/// entirely outside any measured interval.
/// </summary>
[Verb("init", HelpText = "Create schema and seed the deterministic dataset (idempotent).")]
public sealed class InitOptions : CommonOptions
{
    [Option("batch", Default = 500, HelpText = "Rows per seeding transaction.")]
    public int Batch { get; set; }

    [Option("workload", Default = "accounts", HelpText = "accounts (default) seeds only the workload dataset every shape needs. tpch also creates and loads the TPC-H tables at --tpch-scale, after that dataset. tpcc also creates and loads the TPC-C tables for --tpcc-warehouses at --tpcc-scale.")]
    public string Workload { get; set; } = "accounts";

    [Option("tpch-scale", Default = 0.01, HelpText = "TPC-H scale factor for --workload tpch: 1 is about 8.66 million rows, 0.01 (default) about 86,000. At least 0.01.")]
    public double TpchScale { get; set; }

    [Option("tpch-load-connections", Default = 8, HelpText = "Connections the TPC-H load spreads its INSERT statements over.")]
    public int TpchLoadConnections { get; set; }

    [Option("tpcc-warehouses", Default = 1, HelpText = "TPC-C warehouses for --workload tpcc. One warehouse at --tpcc-scale 1 is about 500,000 rows, plus 100,000 items shared by all.")]
    public int TpccWarehouses { get; set; }

    [Option("tpcc-scale", Default = 1.0, HelpText = "Fraction of the specified TPC-C cardinalities to load for --workload tpcc: 1 (default) is 100,000 items and 3,000 customers and orders per district; 0.1 is a tenth of each. Between 0.01 and 1. Not a TPC-C scale; it exists so a test can load in seconds.")]
    public double TpccScale { get; set; }

    [Option("tpcc-load-connections", Default = 8, HelpText = "Connections the TPC-C load spreads its INSERT statements over.")]
    public int TpccLoadConnections { get; set; }
}

/// <summary>
/// Validates the schema/data fingerprint, warms up, runs the measured interval, drains in-flight
/// work, reconciles correctness, and writes results.
/// </summary>
[Verb("run", HelpText = "Run the measured mixed workload and write result artifacts.")]
public sealed class RunOptions : CommonOptions
{
    [Option("output", Required = true, HelpText = "Output directory for artifacts. Must not already exist.")]
    public string Output { get; set; } = "";

    [Option("mode", Default = "open", HelpText = "Load model: open (open-loop, target-ops) or closed (saturation, workers/sweep).")]
    public string Mode { get; set; } = "open";

    [Option("target-ops", Default = 800, HelpText = "Open-loop: submitted operations per second.")]
    public int TargetOps { get; set; }

    [Option("workers", Default = 64, HelpText = "Number of concurrent workers (in-flight ops in closed-loop).")]
    public int Workers { get; set; }

    [Option("concurrency-sweep", HelpText = "Closed-loop: comma-separated worker counts, e.g. 1,8,16,32,64,128,256. Each point runs the full measured pipeline into its own <output>/workers-N directory and reconciles independently, so every point is a complete run bundle. A cross-point sweep.csv and sweep.md are written at the top level.")]
    public string? ConcurrencySweep { get; set; }

    [Option("read-percent", Default = 60, HelpText = "Percent of operations that are read-only point reads.")]
    public int ReadPercent { get; set; }

    [Option("write-percent", Default = 40, HelpText = "Percent of operations that are optimistic read/write transactions.")]
    public int WritePercent { get; set; }

    [Option("writes-per-transaction", Default = 1, HelpText = "Row updates per write transaction (all within the worker's shard).")]
    public int WritesPerTransaction { get; set; }

    [Option("duration", Default = "5m", HelpText = "Measured interval, e.g. 5m, 30s, 10s.")]
    public string Duration { get; set; } = "5m";

    [Option("warmup", Default = "30s", HelpText = "Warm-up period before measurement.")]
    public string Warmup { get; set; } = "30s";

    [Option("drain", Default = "10s", HelpText = "Drain period for in-flight work after measurement.")]
    public string Drain { get; set; } = "10s";

    [Option("connections", Default = 8, HelpText = "gRPC connections to open (each carries a small stream pool); widens client concurrency.")]
    public int Connections { get; set; }

    [Option("max-in-flight", Default = 4096, HelpText = "Open-loop: cap on pending+in-flight ops before a schedule drop is counted.")]
    public int MaxInFlight { get; set; }

    [Option("init-if-missing", Default = false, HelpText = "Seed the dataset first if absent (local convenience; setup is never measured).")]
    public bool InitIfMissing { get; set; }

    [Option("locking", Default = "optimistic", HelpText = "Write-transaction locking: optimistic (default) or pessimistic.")]
    public string Locking { get; set; } = "optimistic";

    [Option("isolation", Default = "read_committed", HelpText = "Write-transaction isolation: read_committed (default) or serializable.")]
    public string Isolation { get; set; } = "read_committed";

    [Option("expect-faults", Default = false, HelpText = "Chaos runs: conflicts and open-loop pacing shortfalls become validity warnings instead of INVALID, and reconciliation tolerates them.")]
    public bool ExpectFaults { get; set; }

    [Option("reconcile-timeout", Default = 600, HelpText = "Seconds reconciliation keeps retrying its aggregate reads while the cluster is still settling, before reporting 'could not verify'. Post-measurement only; it never extends the measured window.")]
    public int ReconcileTimeout { get; set; }

    [Option("reconcile-request-timeout", Default = 120, HelpText = "Per-request deadline in seconds for the setup and reconciliation connections (baseline reads, SUM/COUNT aggregates, the per-row scan, the final-state read of the Elle shapes). Separate from --request-timeout, which is tuned for the measured point operations: an aggregate over a hot table takes seconds, and reading it on the load deadline reported a live cluster as unavailable.")]
    public int ReconcileRequestTimeout { get; set; }

    [Option("scan-probe-interval", Default = "off", HelpText = "In-window scan-visibility probe: SELECT COUNT(*) on every gateway of --endpoint every interval (e.g. 5s) for the whole run, recorded to scan-probe.csv and judged in reconciliation — a count below the row count fails the run, and so does a failed read unless --expect-faults. 'off' (default) disables it.")]
    public string ScanProbeInterval { get; set; } = "off";

    [Option("scan-probe-timeout", Default = 60, HelpText = "Per-request deadline in seconds for the scan probe's own connections.")]
    public int ScanProbeTimeout { get; set; }

    [Option("no-row-attribution", Default = false, HelpText = "Transfer workloads: skip the per-row balance/version check and judge atomicity on SUM(balance) alone. The aggregate cannot see leaked writes that cancel out, so a run started with this flag can report PASS while atomicity is broken. It costs one full scan before the run and one after; use it only when that scan is genuinely unaffordable.")]
    public bool NoRowAttribution { get; set; }

    [Option("metrics-endpoint", Separator = ',', HelpText = "Per-node Prometheus endpoints to scrape for the whole run, as name=url (repeatable, or comma-separated): camus1=http://camus1:5095/metrics. Collected into node-metrics.csv and used for the per-node sections of bottleneck-report.md. Omitted means no server-side time series is collected.")]
    public IEnumerable<string> MetricsEndpoints { get; set; } = Array.Empty<string>();

    [Option("metrics-interval", Default = "5s", HelpText = "Scrape interval for --metrics-endpoint (minimum 1s).")]
    public string MetricsInterval { get; set; } = "5s";

    [Option("node-endpoint", Separator = ',', HelpText = "Per-node HTTP API bases, as name=url (repeatable, or comma-separated): camus1=http://camus1:5095. Each node is asked for /v1/version, /v1/cluster/health and SHOW VARIABLES, and the answers are written to cluster-facts.json so a later comparison can refuse two runs that were not on the same build or durability settings.")]
    public IEnumerable<string> NodeEndpoints { get; set; } = Array.Empty<string>();

    /// <summary>
    /// A copy of these options for one sweep point. It clones every field rather than listing the ones
    /// that matter: a sweep must vary exactly the worker count, and a hand-written copy silently drops
    /// whatever option is added to this class next.
    /// </summary>
    public RunOptions CloneFor(int workers, string output)
    {
        RunOptions clone = (RunOptions)MemberwiseClone();
        clone.Workers = workers;
        clone.Output = output;
        clone.ConcurrencySweep = null;
        return clone;
    }

    [Option("client-round-trip-profile", Default = false, HelpText = "Collect the driver's round-trip profile for the whole run into client-round-trip.csv: for each operation kind, the time in the driver's queue, in the exchange with the server and before the caller resumes, as totals sampled at --metrics-interval. It needs a driver that publishes the profile; an older one leaves the file empty. Off by default, because it adds a few measurements to every operation.")]
    public bool ClientRoundTripProfile { get; set; }

    [Option("pipeline", Default = false, HelpText = "Send each write transaction as pipelined frames instead of one round trip per statement: [BEGIN, reads] then [updates, conditional COMMIT] — two exchanges per transaction instead of six on the bank shape. Applies to the accounts, bank and fanout shapes over gRPC against a server that reads the pipeline contract; elsewhere the client falls back to one exchange per step and summary.json's exchangesPerWriteTxn shows it. Recorded in manifest.json; runs that differ here are different clients.")]
    public bool Pipeline { get; set; }

    [Option("begin-with-first-statement", Default = false, HelpText = "Send BEGIN in the same exchange as the transaction's first statement, as Npgsql does on PostgreSQL, instead of as an exchange of its own: five exchanges per bank transfer instead of six. Every later statement still costs one round trip. Applies to the accounts, bank, fanout and tpcc shapes over gRPC; the postgres backend always behaves this way. Recorded in manifest.json.")]
    public bool BeginWithFirstStatement { get; set; }

    [Option("workload", Default = "accounts", HelpText = "Write shape: accounts (shard-disjoint read-modify-write, conflict-free), bank (contended transfers within the dataset with a conserved SUM(balance) invariant), fanout (bank transfers whose two legs always land in different tables; needs --tables >= 2), append (Elle list-append transactions on a separate table, recorded to history.edn for an Elle check; reads become read-only list-append transactions), rw (Elle rw-register transactions: blind writes and point reads of single rows, recorded to history.edn for the rw-register checker), predicate (group reads by predicate and single-row writes, recorded as register reads of every key the predicate can match, for the rw-register checker), or tokens (each write deletes a token row and inserts its successor in one transaction on a separate table of --tokens rows, checked per slot after the run; reads look a slot up in a read-only transaction and must find exactly one row), or tpch (read-only: every operation is one of the 22 TPC-H queries over the tables loaded by init --workload tpch, compared with a reference answer taken before the measured window; needs --read-percent 100 and --mode closed), or tpcc (every operation is one of the five TPC-C transactions in the standard mix over the tables loaded by init --workload tpcc, with no think time; the consistency conditions of the specification are checked before and after the run; needs --write-percent 100).")]
    public string Workload { get; set; } = "accounts";

    [Option("txn-mode", Default = "explicit", HelpText = "Elle shapes (append, rw, predicate): how a transaction reaches the server. explicit = BEGIN, one round trip per statement, COMMIT; autocommit = no BEGIN, every statement its own transaction (so every Elle transaction is one step long); pipeline = the statements of a transaction as pipelined frames with BEGIN in the first and the commit in the last.")]
    public string TxnMode { get; set; } = "explicit";

    [Option("elle-key-distribution", Default = "", HelpText = "Elle shapes: how a step picks among the active keys (or groups). uniform = every active key equally likely; exponential = the first active slot takes about half the steps, the next a quarter, and so on (Jepsen's default, which makes a rare anomaly show on a hot key in a bounded run). Empty = uniform for append, exponential for rw and predicate.")]
    public string ElleKeyDistribution { get; set; } = "";

    [Option("rw-keys", Default = 10, HelpText = "Register workload: registers active at one time.")]
    public int RwKeys { get; set; }

    [Option("rw-max-writes-per-key", Default = 32, HelpText = "Register workload: writes a register takes before its slot moves to a new key.")]
    public int RwMaxWritesPerKey { get; set; }

    [Option("rw-max-txn-length", Default = 4, HelpText = "Register workload: most read/write steps in one transaction (each transaction has 1 to this many). Forced to 1 by --txn-mode autocommit.")]
    public int RwMaxTxnLength { get; set; }

    [Option("rw-key-type", Default = "int64", HelpText = "Register workload: SQL type of the key column, each on a table of its own: int64, string or numeric.")]
    public string RwKeyType { get; set; } = "int64";

    [Option("rw-access", Default = "pk", HelpText = "Register workload: the access path of reads and writes. pk = by primary key (blind UPSERT writes); secondary = by an unindexed copy of the key (UPDATE located by a scan, INSERT when it matched nothing); index = by an indexed copy of the key; join = the row is reached through a reference table (blind UPSERT writes of both rows). pipeline mode needs pk or join.")]
    public string RwAccess { get; set; } = "pk";

    [Option("predicate-groups", Default = 8, HelpText = "Predicate workload: groups active at one time.")]
    public int PredicateGroups { get; set; }

    [Option("predicate-group-size", Default = 8, HelpText = "Predicate workload: keys in a group's universe; a group read is recorded as this many register reads.")]
    public int PredicateGroupSize { get; set; }

    [Option("predicate-max-writes-per-group", Default = 12, HelpText = "Predicate workload: writes a group takes before its slot moves to a new group. Fewer than the group size leaves absent keys for phantoms to appear in.")]
    public int PredicateMaxWritesPerGroup { get; set; }

    [Option("predicate-max-txn-length", Default = 3, HelpText = "Predicate workload: most steps (group reads or single-row writes) in one transaction. Forced to 1 by --txn-mode autocommit.")]
    public int PredicateMaxTxnLength { get; set; }

    [Option("predicate-read", Default = "index", HelpText = "Predicate workload: the predicate a group read uses. index = WHERE grp = g on an indexed column; scan = WHERE grp2 = g on an unindexed column (a table scan); range = WHERE k BETWEEN lo AND hi on the primary key.")]
    public string PredicateRead { get; set; } = "index";

    [Option("stop-after-completed", Default = 0L, HelpText = "End the measured window early once this many operations completed successfully, or at --duration, whichever comes first. 0 = run for the whole duration. Lets a run be defined by a transaction count (a million committed transactions) rather than by a guess at the throughput; the rates are computed over the time actually measured.")]
    public long StopAfterCompleted { get; set; }

    [Option("append-keys", Default = 10, HelpText = "Append workload: lists active at one time. Fewer keys means more contention, and more dependency edges for Elle.")]
    public int AppendKeys { get; set; }

    [Option("append-max-writes-per-key", Default = 64, HelpText = "Append workload: appends a list takes before its slot moves to a new key. Keeps lists short; Elle's cost grows with list length.")]
    public int AppendMaxWritesPerKey { get; set; }

    [Option("append-max-txn-length", Default = 4, HelpText = "Append workload: most read/append steps in one transaction (each transaction has 1 to this many).")]
    public int AppendMaxTxnLength { get; set; }

    [Option("tpch-scale", Default = 0.01, HelpText = "TPC-H workload: the scale factor the database was loaded at by init --workload tpch. The run refuses a database loaded at another scale or seed.")]
    public double TpchScale { get; set; }

    [Option("tpch-queries", Default = "", HelpText = "TPC-H workload: the queries to run, as numbers and ranges (1,3,6 or 1-6,14). Empty runs all 22.")]
    public string TpchQueries { get; set; } = "";

    [Option("tpcc-warehouses", Default = 1, HelpText = "TPC-C workload: the warehouses the database was loaded with by init --workload tpcc. Worker i is bound to warehouse i mod warehouses, so fewer workers than warehouses leaves some idle.")]
    public int TpccWarehouses { get; set; }

    [Option("tpcc-scale", Default = 1.0, HelpText = "TPC-C workload: the fraction the database was loaded at by init --workload tpcc. The run refuses a database loaded with other warehouses, scale or seed.")]
    public double TpccScale { get; set; }

    [Option("tokens", Default = 2000L, HelpText = "Token workload: tokens in workload_tokens, one row per slot. Fewer tokens means more moves racing for the same row.")]
    public long Tokens { get; set; }
}

/// <summary>
/// Removes only objects created by an explicitly named workload database. Refuses an empty, default,
/// or unrecognized target so a stray invocation can never drop an unrelated database.
/// </summary>
[Verb("cleanup", HelpText = "Drop the named workload database. Refuses empty/default/unknown targets.")]
public sealed class CleanupOptions : CommonOptions
{
    [Option("confirm", Required = true, HelpText = "Must equal the --database value to authorize the drop.")]
    public string Confirm { get; set; } = "";
}

/// <summary>
/// Generates <c>bottleneck-report.md</c> from an existing run's client artifacts plus a server
/// <c>/metrics</c> scrape captured under the same run id. Pure post-processing — connects to nothing.
/// </summary>
[Verb("report", HelpText = "Build bottleneck-report.md from a run's summary.json and a server /metrics scrape.")]
public sealed class ReportOptions
{
    [Option("output", Required = true, HelpText = "Run directory containing manifest.json and summary.json; the report is written here.")]
    public string Output { get; set; } = "";

    [Option("metrics", HelpText = "Path to a scraped Prometheus /metrics text file from the server. Required unless --node-metrics is given.")]
    public string? Metrics { get; set; }

    [Option("node-metrics", HelpText = "Path to a node-metrics.csv collected by a run's --metrics-endpoint sampler. Adds the per-node sections (work distribution, per-node storage/WAL, backlog growth) to the report.")]
    public string? NodeMetrics { get; set; }
}

/// <summary>
/// Compares two finished run directories and refuses the pair when a field that must not differ did.
/// Pure post-processing — it connects to nothing and reads only what the runs already wrote.
/// </summary>
[Verb("compare", HelpText = "Compare two run directories; refuse the pair when an invariant field differs.")]
public sealed class CompareOptions
{
    [Option("baseline", Required = true, HelpText = "Run directory to compare against.")]
    public string Baseline { get; set; } = "";

    [Option("candidate", Required = true, HelpText = "Run directory being judged.")]
    public string Candidate { get; set; } = "";

    [Option("allow", Separator = ',', HelpText = "Field names whose difference is the thing under test and may be waived, e.g. workers. Waivers are printed in the report.")]
    public IEnumerable<string> Allow { get; set; } = Array.Empty<string>();

    [Option("require-ratio", HelpText = "Fail unless the candidate reaches this multiple of the baseline's completed ops/s, e.g. 10.0.")]
    public double? RequireRatio { get; set; }

    [Option("require-ops", HelpText = "Fail unless the candidate reaches this absolute completed ops/s floor, e.g. 2100.")]
    public double? RequireOps { get; set; }

    [Option("p99-budget-ms", HelpText = "Fail when the candidate's worst read/write p99 exceeds this frozen latency budget. A throughput gain bought with a collapsing tail is not a gain.")]
    public double? P99BudgetMs { get; set; }

    [Option("output", HelpText = "Write the verdict to comparison.md in this directory as well as to the console.")]
    public string? Output { get; set; }
}

/// <summary>
/// Aggregates repeated runs of one workload into a baseline: the median a later run is measured
/// against, and how much the repetitions disagreed. Pure post-processing.
/// </summary>
[Verb("baseline", HelpText = "Summarize repeated runs of one workload: median throughput and how repeatable it is.")]
public sealed class BaselineOptions
{
    [Option("runs", Required = true, Separator = ',', HelpText = "Run directories to aggregate (repeatable, or comma-separated). At least three are needed before a spread means anything.")]
    public IEnumerable<string> Runs { get; set; } = Array.Empty<string>();

    [Option("output", HelpText = "Write the result to baseline.md in this directory as well as to the console.")]
    public string? Output { get; set; }
}
