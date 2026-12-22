/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Data.Common;
using System.Reflection;
using CamusDB.Client;
using CamusDB.Workload.Cli;
using CamusDB.Workload.Client;
using CamusDB.Workload.Elle;
using CamusDB.Workload.Metrics;
using CamusDB.Workload.Operations;
using CamusDB.Workload.Results;
using CamusDB.Workload.Scheduling;
using CamusDB.Workload.Tpcc;
using CamusDB.Workload.Tpch;
using CamusDB.Workload.Util;
using CamusDB.Workload.Workload;
using CommandLine;

namespace CamusDB.Workload;

/// <summary>
/// Entry point for the mixed-workload driver. Dispatches the <c>init</c> / <c>run</c> / <c>cleanup</c>
/// verbs. All setup (schema, seeding) happens outside any measured interval; only the <c>run</c> verb's
/// measurement window feeds the reported numbers.
/// </summary>
public static class Program
{
    public static async Task<int> Main(string[] args)
    {
        using CancellationTokenSource cts = new();
        Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

        try
        {
            return await Parser.Default
                .ParseArguments<InitOptions, RunOptions, CleanupOptions, ReportOptions, CompareOptions, BaselineOptions>(args)
                .MapResult(
                    (InitOptions o) => RunInitAsync(o, cts.Token),
                    (RunOptions o) => RunWorkloadAsync(o, cts.Token),
                    (CleanupOptions o) => RunCleanupAsync(o, cts.Token),
                    (ReportOptions o) => RunReportAsync(o, cts.Token),
                    (CompareOptions o) => RunCompareAsync(o, cts.Token),
                    (BaselineOptions o) => RunBaselineAsync(o, cts.Token),
                    errors => Task.FromResult(1))
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            Console.Error.WriteLine("Canceled.");
            return 130;
        }
        catch (Exception ex)
        {
            // A transport transient (e.g. a client request timeout) during setup/reconciliation should
            // fail cleanly with a message and a non-zero code, not an unhandled stack trace.
            Console.Error.WriteLine($"Workload failed: {ex.GetType().Name}: {ex.Message}");
            return 1;
        }
    }

    private static async Task<int> RunInitAsync(InitOptions o, CancellationToken ct)
    {
        if (DatasetShapeError(o) is string shapeError)
        {
            Console.Error.WriteLine(shapeError);
            return 2;
        }
        if (o.Workload is not ("accounts" or "tpch" or "tpcc"))
        {
            Console.Error.WriteLine(
                $"init --workload must be accounts, tpch or tpcc (got '{o.Workload}'); every other shape sets its own table up during run.");
            return 2;
        }
        if ((BackendSupport.Parse(o, out DatabaseBackend backend) ?? BackendSupport.CommonError(o, backend)) is string backendError)
        {
            Console.Error.WriteLine(backendError);
            return 2;
        }
        bool tpcc = o.Workload == "tpcc";
        if (tpcc && TpccScale.Error(o.TpccWarehouses, o.TpccScale) is string tpccError)
        {
            Console.Error.WriteLine($"--tpcc-warehouses / --tpcc-scale: {tpccError}");
            return 2;
        }
        bool tpch = o.Workload == "tpch";
        if (tpch && TpchGenerator.ScaleError(o.TpchScale) is string scaleError)
        {
            Console.Error.WriteLine($"--tpch-scale: {scaleError}");
            return 2;
        }

        Dataset dataset = new(o.Seed, o.Rows, o.PayloadBytes, o.Tables);
        await ConnectionSet.EnsureDatabaseAsync(o.Endpoint, o.Database, SetupSettings(o), ct).ConfigureAwait(false);
        await using DbConnection conn = await OpenSingleAsync(o, ct).ConfigureAwait(false);

        Console.WriteLine($"Ensuring schema for database '{o.Database}' (fingerprint {dataset.Fingerprint()})...");
        await dataset.EnsureSchemaAsync(conn, ct).ConfigureAwait(false);
        Console.WriteLine($"Seeding {o.Rows} rows over {dataset.Tables} table(s) (batch {o.Batch})...");
        await dataset.SeedAsync(conn, o.Batch, ct).ConfigureAwait(false);

        if (tpch)
        {
            // A statement of the load carries up to 1,400 rows and the closing counts scan whole tables,
            // so the load connections get a deadline of their own rather than the point-operation one.
            int loadTimeout = Math.Max(o.RequestTimeout ?? 0, TpchLoadRequestTimeoutSeconds);
            TpchGenerator generator = new(o.Seed, o.TpchScale);
            Console.WriteLine(
                $"Loading TPC-H at scale {TpchGenerator.ScaleText(o.TpchScale)}: {generator.Orders:N0} orders, " +
                $"{generator.Parts:N0} parts, {generator.Customers:N0} customers, {generator.Suppliers:N0} suppliers " +
                $"over {o.TpchLoadConnections} connection(s)...");
            await TpchLoader.LoadAsync(
                () => OpenSingleAsync(o, ct, loadTimeout), generator, o.Seed, o.TpchLoadConnections, Console.WriteLine, ct)
                .ConfigureAwait(false);
        }

        if (tpcc)
        {
            int loadTimeout = Math.Max(o.RequestTimeout ?? 0, TpchLoadRequestTimeoutSeconds);
            TpccScale scale = new(o.TpccWarehouses, o.TpccScale);
            Console.WriteLine(
                $"Loading TPC-C: {scale.Warehouses:N0} warehouse(s) at scale {scale.FractionText} ({scale.Items:N0} items, " +
                $"{scale.Customers:N0} customers and orders per district) over {o.TpccLoadConnections} connection(s)...");
            await TpccLoader.LoadAsync(
                () => OpenSingleAsync(o, ct, loadTimeout), new TpccGenerator(o.Seed, scale), o.Seed, o.TpccLoadConnections,
                Console.WriteLine, ct).ConfigureAwait(false);
        }

        Console.WriteLine("Init complete.");
        return 0;
    }

    /// <summary>Per-request deadline of the TPC-H load connections, unless --request-timeout is longer.</summary>
    private const int TpchLoadRequestTimeoutSeconds = 120;

    /// <summary>Per-request deadline of a TPC-H run when --request-timeout is not given. The client's own
    /// default is 10 seconds, which most of the 22 queries exceed at any useful scale; 600 seconds is also
    /// where the latency histogram's range ends.</summary>
    private const int TpchRequestTimeoutSeconds = 600;

    /// <summary>
    /// The message for a dataset shape that cannot be seeded, or null when the shape is sound. A table
    /// per row is the hard ceiling: a table with no rows is created, never read, and never splits, so
    /// the run would quietly test less than it claims. Checked by both verbs because <c>init</c> writes
    /// the schema the later <c>run</c> depends on.
    /// </summary>
    private static string? DatasetShapeError(CommonOptions o)
    {
        if (o.Tables < 1)
            return $"--tables must be >= 1 (got {o.Tables}).";
        if (o.Rows < 1)
            return $"--rows must be >= 1 (got {o.Rows}).";
        if (o.Tables > o.Rows)
            return $"--tables ({o.Tables}) cannot exceed --rows ({o.Rows}); every table must hold at least one row.";
        return null;
    }

    /// <summary>The result of one measured run: its exit code plus what a sweep needs to rank it.</summary>
    private sealed record RunOutcome(int ExitCode, RunSummary? Summary, bool ReconciliationPassed)
    {
        /// <summary>An option the run refused before doing any work.</summary>
        public static RunOutcome Rejected { get; } = new(2, null, false);
    }

    /// <summary>
    /// Dispatches the <c>run</c> verb: one measured run, or a concurrency sweep that performs one
    /// complete run per worker count.
    ///
    /// <para>A sweep point is a full run — its own warm-up, measured window, artifacts and
    /// reconciliation — rather than a second measured window sharing the first one's setup. Sharing
    /// would make each point's correctness accounting depend on the point before it, so a single bad
    /// point would invalidate the rest of the sweep instead of itself.</para>
    /// </summary>
    private static async Task<int> RunWorkloadAsync(RunOptions o, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(o.ConcurrencySweep))
            return (await RunOneAsync(o, ct).ConfigureAwait(false)).ExitCode;

        if (!TryParseSweep(o.ConcurrencySweep, out List<int> points, out string? sweepError))
        {
            Console.Error.WriteLine($"--concurrency-sweep: {sweepError}");
            return 2;
        }
        if (o.Mode != "closed")
        {
            Console.Error.WriteLine(
                "--concurrency-sweep varies the number of in-flight workers, which only defines the load in " +
                "closed-loop mode. Pass --mode closed, or sweep --target-ops with separate open-loop runs.");
            return 2;
        }
        if (Directory.Exists(o.Output))
        {
            Console.Error.WriteLine($"Output directory already exists: {o.Output}. Refusing to overwrite.");
            return 2;
        }

        Console.WriteLine($"Concurrency sweep over {points.Count} point(s): {string.Join(", ", points)}");

        List<SweepPoint> results = new();
        int worstExitCode = 0;

        foreach (int workers in points)
        {
            string pointOutput = Path.Combine(o.Output, $"workers-{workers}");
            Console.WriteLine();
            Console.WriteLine($"===> Sweep point: {workers} worker(s) -> {pointOutput}");

            RunOutcome outcome = await RunOneAsync(o.CloneFor(workers, pointOutput), ct).ConfigureAwait(false);
            worstExitCode = Math.Max(worstExitCode, outcome.ExitCode);

            if (outcome.Summary is null)
            {
                // The point was refused before it ran, so there is nothing to rank. Later points would
                // be refused for the same reason, and continuing would bury the message.
                Console.Error.WriteLine($"Sweep stopped at {workers} worker(s): the run was refused.");
                break;
            }

            results.Add(new SweepPoint(workers, outcome.Summary, outcome.ReconciliationPassed, pointOutput));

            // Write the cross-point artifacts after every point, so an interrupted sweep still leaves a
            // readable table of what it measured before it stopped.
            Directory.CreateDirectory(o.Output);
            await File.WriteAllTextAsync(Path.Combine(o.Output, "sweep.csv"), SweepReport.RenderCsv(results), ct).ConfigureAwait(false);
            await File.WriteAllTextAsync(Path.Combine(o.Output, "sweep.md"), SweepReport.RenderMarkdown(results), ct).ConfigureAwait(false);
        }

        if (results.Count > 0)
        {
            Console.WriteLine();
            Console.Write(SweepReport.RenderMarkdown(results));
            Console.WriteLine($"Sweep artifacts: {Path.Combine(o.Output, "sweep.md")}");
        }

        return worstExitCode;
    }

    /// <summary>Parses the sweep list, rejecting a non-positive or duplicated point.</summary>
    private static bool TryParseSweep(string value, out List<int> points, out string? error)
    {
        points = new List<int>();
        error = null;

        foreach (string part in value.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
        {
            if (!int.TryParse(part, out int workers) || workers < 1)
            {
                error = $"'{part}' is not a worker count (expected a positive integer).";
                return false;
            }
            if (points.Contains(workers))
            {
                error = $"worker count {workers} appears more than once.";
                return false;
            }
            points.Add(workers);
        }

        if (points.Count == 0)
        {
            error = "no worker counts were given.";
            return false;
        }
        return true;
    }

    /// <summary>
    /// Runs one measured workload end to end and reports what it produced, not just whether it
    /// worked: a concurrency sweep needs each point's summary and reconciliation verdict to decide
    /// where the saturation point is.
    /// </summary>
    private static async Task<RunOutcome> RunOneAsync(RunOptions o, CancellationToken ct)
    {
        if (o.ReadPercent + o.WritePercent != 100)
        {
            Console.Error.WriteLine($"--read-percent + --write-percent must equal 100 (got {o.ReadPercent}+{o.WritePercent}).");
            return RunOutcome.Rejected;
        }
        if (!TryParseLocking(o.Locking, out CamusLocking locking))
        {
            Console.Error.WriteLine($"--locking must be optimistic or pessimistic (got '{o.Locking}').");
            return RunOutcome.Rejected;
        }
        if (!TryParseIsolation(o.Isolation, out CamusIsolationLevel isolation))
        {
            Console.Error.WriteLine($"--isolation must be read_committed or serializable (got '{o.Isolation}').");
            return RunOutcome.Rejected;
        }
        if (o.Workload is not ("accounts" or "bank" or "fanout" or "append" or "rw" or "predicate" or "tokens" or "tpch" or "tpcc"))
        {
            Console.Error.WriteLine($"--workload must be accounts, bank, fanout, append, rw, predicate, tokens, tpch or tpcc (got '{o.Workload}').");
            return RunOutcome.Rejected;
        }
        if ((BackendSupport.Parse(o, out DatabaseBackend backend) ?? BackendSupport.RunError(o, backend)) is string backendError)
        {
            Console.Error.WriteLine(backendError);
            return RunOutcome.Rejected;
        }
        // A PostgreSQL connection runs one statement at a time, so that backend sizes its pool to the
        // operations in flight; see BackendSupport.PostgresPoolSize.
        int clientConnections = backend == DatabaseBackend.Postgres ? BackendSupport.PostgresPoolSize(o) : o.Connections;
        bool tpcc = o.Workload == "tpcc";
        if (tpcc)
        {
            if (o.WritePercent != 100)
            {
                Console.Error.WriteLine(
                    "--workload tpcc draws each operation from its own five-transaction mix: pass --read-percent 0 --write-percent 100 " +
                    $"(got {o.ReadPercent}/{o.WritePercent}).");
                return RunOutcome.Rejected;
            }
            if (TpccScale.Error(o.TpccWarehouses, o.TpccScale) is string tpccError)
            {
                Console.Error.WriteLine($"--tpcc-warehouses / --tpcc-scale: {tpccError}");
                return RunOutcome.Rejected;
            }
        }
        bool tpch = o.Workload == "tpch";
        IReadOnlyList<TpchQuery> tpchQueries = [];
        if (tpch)
        {
            if (o.ReadPercent != 100)
            {
                Console.Error.WriteLine($"--workload tpch is read-only: pass --read-percent 100 --write-percent 0 (got {o.ReadPercent}/{o.WritePercent}).");
                return RunOutcome.Rejected;
            }
            if (o.Mode != "closed")
            {
                Console.Error.WriteLine(
                    "--workload tpch needs --mode closed: its queries differ in cost by orders of magnitude, so a fixed " +
                    "arrival rate describes no load; --workers is the number of concurrent query streams.");
                return RunOutcome.Rejected;
            }
            if (TpchGenerator.ScaleError(o.TpchScale) is string scaleError)
            {
                Console.Error.WriteLine($"--tpch-scale: {scaleError}");
                return RunOutcome.Rejected;
            }
            if (!TpchQueries.TryParseSelection(o.TpchQueries, out tpchQueries, out string? selectionError))
            {
                Console.Error.WriteLine($"--tpch-queries: {selectionError}");
                return RunOutcome.Rejected;
            }
            o.RequestTimeout ??= TpchRequestTimeoutSeconds;
        }
        bool elleShape = o.Workload is "append" or "rw" or "predicate";
        if (!ElleTxnModes.TryParse(o.TxnMode, out ElleTxnMode txnMode))
        {
            Console.Error.WriteLine($"--txn-mode must be explicit, autocommit or pipeline (got '{o.TxnMode}').");
            return RunOutcome.Rejected;
        }
        if (txnMode != ElleTxnMode.Explicit && !elleShape)
        {
            Console.Error.WriteLine($"--txn-mode applies to the append, rw and predicate shapes only (got --workload {o.Workload}).");
            return RunOutcome.Rejected;
        }
        KeyDistribution? keyDistribution = null;
        if (!string.IsNullOrWhiteSpace(o.ElleKeyDistribution))
        {
            switch (o.ElleKeyDistribution.Trim().ToLowerInvariant())
            {
                case "uniform": keyDistribution = KeyDistribution.Uniform; break;
                case "exponential": keyDistribution = KeyDistribution.Exponential; break;
                default:
                    Console.Error.WriteLine($"--elle-key-distribution must be uniform or exponential (got '{o.ElleKeyDistribution}').");
                    return RunOutcome.Rejected;
            }
            if (!elleShape)
            {
                Console.Error.WriteLine($"--elle-key-distribution applies to the append, rw and predicate shapes only (got --workload {o.Workload}).");
                return RunOutcome.Rejected;
            }
        }
        if (o.Workload == "rw" && (o.RwKeys < 1 || o.RwMaxWritesPerKey < 1 || o.RwMaxTxnLength < 1))
        {
            Console.Error.WriteLine(
                $"--rw-keys, --rw-max-writes-per-key and --rw-max-txn-length must each be >= 1 " +
                $"(got {o.RwKeys}, {o.RwMaxWritesPerKey}, {o.RwMaxTxnLength}).");
            return RunOutcome.Rejected;
        }
        if (!RegisterOperation.TryParseKeyType(o.RwKeyType, out RegisterKeyType rwKeyType))
        {
            Console.Error.WriteLine($"--rw-key-type must be int64, string or numeric (got '{o.RwKeyType}').");
            return RunOutcome.Rejected;
        }
        if (!RegisterOperation.TryParseAccess(o.RwAccess, out RegisterAccess rwAccess))
        {
            Console.Error.WriteLine($"--rw-access must be pk, secondary, index or join (got '{o.RwAccess}').");
            return RunOutcome.Rejected;
        }
        if (o.Workload == "rw" && txnMode == ElleTxnMode.Pipeline && rwAccess is RegisterAccess.Secondary or RegisterAccess.Index)
        {
            Console.Error.WriteLine(
                "--txn-mode pipeline sends every statement before any answer returns, so a write located by a secondary " +
                $"column cannot be pipelined; use --rw-access pk or join (got {o.RwAccess}).");
            return RunOutcome.Rejected;
        }
        if (o.Workload == "predicate"
            && (o.PredicateGroups < 1 || o.PredicateGroupSize < 2 || o.PredicateMaxWritesPerGroup < 1 || o.PredicateMaxTxnLength < 1))
        {
            Console.Error.WriteLine(
                $"--predicate-groups, --predicate-max-writes-per-group and --predicate-max-txn-length must each be >= 1 and " +
                $"--predicate-group-size >= 2 (got {o.PredicateGroups}, {o.PredicateMaxWritesPerGroup}, {o.PredicateMaxTxnLength}, {o.PredicateGroupSize}).");
            return RunOutcome.Rejected;
        }
        if (!PredicateOperation.TryParseRead(o.PredicateRead, out PredicateRead predicateRead))
        {
            Console.Error.WriteLine($"--predicate-read must be index, scan or range (got '{o.PredicateRead}').");
            return RunOutcome.Rejected;
        }
        if (o.StopAfterCompleted < 0)
        {
            Console.Error.WriteLine($"--stop-after-completed must be >= 0 (got {o.StopAfterCompleted}).");
            return RunOutcome.Rejected;
        }
        if (o.Workload == "tokens" && o.Tokens < 1)
        {
            Console.Error.WriteLine($"--tokens must be >= 1 (got {o.Tokens}).");
            return RunOutcome.Rejected;
        }
        if (o.Workload == "append" && (o.AppendKeys < 1 || o.AppendMaxWritesPerKey < 1 || o.AppendMaxTxnLength < 1))
        {
            Console.Error.WriteLine(
                $"--append-keys, --append-max-writes-per-key and --append-max-txn-length must each be >= 1 " +
                $"(got {o.AppendKeys}, {o.AppendMaxWritesPerKey}, {o.AppendMaxTxnLength}).");
            return RunOutcome.Rejected;
        }
        if (DatasetShapeError(o) is string shapeError)
        {
            Console.Error.WriteLine(shapeError);
            return RunOutcome.Rejected;
        }
        if (!Reporting.NodeTarget.TryParseAll(o.MetricsEndpoints, out List<Reporting.NodeTarget> metricsTargets, out string? targetError))
        {
            Console.Error.WriteLine($"--metrics-endpoint: {targetError}");
            return RunOutcome.Rejected;
        }
        TimeSpan metricsInterval;
        try
        {
            metricsInterval = DurationParser.Parse(o.MetricsInterval);
        }
        catch (FormatException)
        {
            Console.Error.WriteLine($"--metrics-interval is not a duration (got '{o.MetricsInterval}').");
            return RunOutcome.Rejected;
        }
        TimeSpan? scanProbeEvery = null;
        if (!string.IsNullOrWhiteSpace(o.ScanProbeInterval)
            && !o.ScanProbeInterval.Trim().Equals("off", StringComparison.OrdinalIgnoreCase)
            && o.ScanProbeInterval.Trim() != "0")
        {
            try
            {
                scanProbeEvery = DurationParser.Parse(o.ScanProbeInterval);
            }
            catch (FormatException)
            {
                Console.Error.WriteLine($"--scan-probe-interval is not a duration or 'off' (got '{o.ScanProbeInterval}').");
                return RunOutcome.Rejected;
            }
        }
        // An API base carries no default path: /v1/version and /v1/cluster/health are appended to it.
        if (!Reporting.NodeTarget.TryParseAll(o.NodeEndpoints, out List<Reporting.NodeTarget> nodeEndpoints, out string? nodeError, defaultPath: null))
        {
            Console.Error.WriteLine($"--node-endpoint: {nodeError}");
            return RunOutcome.Rejected;
        }
        if (o.Workload == "fanout" && o.Tables < 2)
        {
            Console.Error.WriteLine(
                $"--workload fanout moves each transfer between two different tables, so it needs --tables >= 2 (got {o.Tables}).");
            return RunOutcome.Rejected;
        }

        // Both transfer shapes conserve SUM(balance) and both retry a conflicted transfer, so they take
        // the same reconciliation treatment; only the choice of the second row differs.
        bool transfers = o.Workload is "bank" or "fanout";
        bool crossTable = o.Workload == "fanout";
        if (Directory.Exists(o.Output))
        {
            Console.Error.WriteLine($"Output directory already exists: {o.Output}. Refusing to overwrite.");
            return RunOutcome.Rejected;
        }

        Dataset dataset = new(o.Seed, o.Rows, o.PayloadBytes, o.Tables);

        // The per-row check exists because SUM(balance) conservation cannot see an atomicity break whose
        // leaked writes cancel each other out. It needs a starting balance and version for every row, so
        // it is built before setup and given its baseline from a scan there. Only the transfer shapes
        // keep a journal to compare against, so only they can run it.
        Metrics.RowAttribution? attribution = null;
        RowAttributionResult? attributionSkip = null;
        if (transfers && o.NoRowAttribution)
        {
            attributionSkip = RowAttributionResult.Disabled("turned off by --no-row-attribution.");
        }
        else if (transfers)
        {
            attribution = Metrics.RowAttribution.TryCreate(dataset, o.Seed, out string? why);
            if (attribution is null)
                attributionSkip = RowAttributionResult.Unavailable(why!);
        }

        // Setup (never measured). Capture the SUM(version) baseline here so reconciliation measures only
        // this run's increments, even when the dataset was already written by a previous run.
        long baselineVersionSum;
        long baselineBalanceSum = 0;
        if (o.InitIfMissing)
            await ConnectionSet.EnsureDatabaseAsync(o.Endpoint, o.Database, SetupSettings(o), ct).ConfigureAwait(false);
        await using (DbConnection setup = await OpenSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false))
        {
            if (o.InitIfMissing)
            {
                await dataset.EnsureSchemaAsync(setup, ct).ConfigureAwait(false);
                await dataset.SeedAsync(setup, 500, ct).ConfigureAwait(false);
            }
            else if (!await dataset.IsSeededAsync(setup, ct).ConfigureAwait(false))
            {
                Console.Error.WriteLine("Dataset is not seeded. Run `init` first or pass --init-if-missing.");
                return RunOutcome.Rejected;
            }

            // One baseline scan serves both purposes when the per-row check is on: it yields the same two
            // aggregate totals the bands need, so the run pays for a scan instead of a scan plus two
            // aggregate queries. A scan that fails costs the sharper check, never the run — the aggregate
            // baselines are read the old way and the verdict says which check went missing.
            RowScanTotals? baseline = null;
            if (attribution is not null)
            {
                try
                {
                    baseline = await attribution.CaptureBaselineAsync(setup, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    Console.Error.WriteLine(
                        $"Per-row baseline scan failed ({ex.GetType().Name}: {ex.Message}); " +
                        "continuing with the aggregate invariants only.");
                    attribution = null;
                    attributionSkip = RowAttributionResult.Unavailable(
                        $"the per-row baseline scan did not complete: {ex.GetType().Name}: {ex.Message}");
                }
            }

            if (baseline is not null)
            {
                baselineVersionSum = baseline.VersionSum;
                baselineBalanceSum = baseline.BalanceSum;
            }
            else
            {
                baselineVersionSum = await Reconciliation.ReadVersionSumAsync(setup, dataset, ct).ConfigureAwait(false);
                if (transfers)
                    baselineBalanceSum = await Reconciliation.ReadBalanceSumAsync(setup, dataset, ct).ConfigureAwait(false);
            }
        }

        ConnectionSettings settings = new(
            locking, isolation, o.NoAutoPrepare, o.RequestTimeout, o.RoutingMode, o.RoutingNodes, o.ConnectionOptions, backend);
        await using ConnectionSet connections =
            await ConnectionSet.OpenAsync(o.Endpoint, o.Database, o.Protocol, clientConnections, settings, ct).ConfigureAwait(false);

        if (backend == DatabaseBackend.Postgres)
        {
            // CockroachDB runs READ COMMITTED as SERIALIZABLE unless a cluster setting allows it, and says
            // so only in a notice. Measuring the wrong level would compare different isolation levels.
            string wanted = PostgresConnections.IsolationName(isolation);
            string effective;
            await using (DbLease probe = await connections.LeaseWriteAsync(ct).ConfigureAwait(false))
                effective = await PostgresConnections.EffectiveIsolationAsync(probe.Connection, isolation, ct).ConfigureAwait(false);
            if (effective != wanted)
            {
                Console.Error.WriteLine(
                    $"--isolation {o.Isolation}: the server runs a transaction that asks for {wanted} as {effective}. " +
                    "On CockroachDB, enable read committed with " +
                    "SET CLUSTER SETTING sql.txn.read_committed_isolation.enabled = true, or run with --isolation serializable.");
                return RunOutcome.Rejected;
            }
        }

        // The transfer shapes contend across the whole keyspace and conserve SUM(balance); the accounts
        // write stays shard-disjoint and conflict-free. Both report as writes, so scheduling and metrics
        // are identical either way. Fanout differs from bank only in where the second leg lands: always
        // in another table, so every transaction spans two key spaces and the load reaches every
        // partition instead of the one that owns a single table.
        // The transfer ledger journals every terminal transfer attempt so a conservation deficit can be
        // attributed to exact rows and moments; see TransferLedger. Only a transfer workload keeps one.
        Metrics.TransferLedger? transferLedger = transfers ? new Metrics.TransferLedger(attribution) : null;

        // The token shape seeds its own table here, before the scan probe starts: the probe counts it, and
        // it must hold exactly --tokens rows from the first probe on. Like the append table, it is part of
        // this run's setup, so a dataset seeded by an older init is still usable.
        bool tokens = o.Workload == "tokens";
        Metrics.TokenLedger? tokenLedger = null;
        if (tokens)
        {
            await using (CamusConnection tokenSetup = await OpenCamusSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false))
            {
                Console.WriteLine($"Seeding {o.Tokens:N0} token(s) into {TokenOperation.TableName}...");
                await TokenOperation.EnsureSeededAsync(tokenSetup, connections, o.Tokens, 500, TimeSpan.FromMinutes(5), ct).ConfigureAwait(false);
            }
            tokenLedger = new Metrics.TokenLedger(o.Tokens);
        }

        // The TPC-H shape checks the load against what the generator recorded and takes the reference
        // answer of every query here, on a quiet cluster and before warm-up. Everything the measured
        // window executes is compared with these answers.
        TpchOperation? tpchOperation = null;
        List<TpchReference> tpchReferences = [];
        if (tpch)
        {
            string seedText = o.Seed.ToString(System.Globalization.CultureInfo.InvariantCulture);
            string scaleText = TpchGenerator.ScaleText(o.TpchScale);
            try
            {
                await using DbConnection tpchSetup = await OpenSingleAsync(
                    o, ct, Math.Max(o.ReconcileRequestTimeout, o.RequestTimeout ?? 0)).ConfigureAwait(false);

                TpchMeta? meta = await TpchLoader.ReadMetaAsync(tpchSetup, ct).ConfigureAwait(false);
                if (meta is null)
                {
                    Console.Error.WriteLine("The TPC-H tables are not loaded. Run `init --workload tpch` first.");
                    return RunOutcome.Rejected;
                }
                if (meta.Seed != seedText || meta.Scale != scaleText)
                {
                    Console.Error.WriteLine(
                        $"The database holds TPC-H data for seed {meta.Seed} and scale {meta.Scale}, " +
                        $"the run asked for seed {seedText} and scale {scaleText}.");
                    return RunOutcome.Rejected;
                }

                Console.WriteLine($"TPC-H reference pass: {tpchQueries.Count} query(ies) at scale {scaleText}...");
                tpchReferences = await TpchOperation
                    .CaptureReferencesAsync(tpchSetup, tpchQueries, Console.WriteLine, ct).ConfigureAwait(false);

                List<string> loadFailures = await TpchOperation
                    .VerifyLoadAsync(tpchSetup, meta.Facts, tpchReferences, ct).ConfigureAwait(false);
                if (loadFailures.Count > 0)
                {
                    Console.Error.WriteLine("The TPC-H data does not match what the load recorded:");
                    foreach (string failure in loadFailures)
                        Console.Error.WriteLine($"  ✗ {failure}");
                    return new RunOutcome(1, null, false);
                }
            }
            catch (InvalidOperationException ex) when (!ct.IsCancellationRequested)
            {
                Console.Error.WriteLine($"TPC-H setup failed: {ex.Message}");
                return new RunOutcome(1, null, false);
            }

            Directory.CreateDirectory(o.Output);
            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "tpch-reference.json"),
                System.Text.Json.JsonSerializer.Serialize(
                    tpchReferences.Select(r => new
                    {
                        query = r.Query.Name,
                        rows = r.Result.Rows.Count,
                        digest = r.Result.Digest,
                        milliseconds = Math.Round(r.Milliseconds, 3),
                        firstRows = r.Result.Rows.Take(5).Select(TpchResultComparer.Render).ToList(),
                    }),
                    new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
                ct).ConfigureAwait(false);

            tpchOperation = new TpchOperation(connections, tpchReferences);
        }

        // The TPC-C shape evaluates the consistency conditions here, before warm-up. A database that breaks
        // one already cannot say anything about this run, and the figures it reads are what the final
        // check measures the run's commits from.
        TpccOperation? tpccOperation = null;
        TpccLedger? tpccLedger = null;
        TpccScale? tpccScale = null;
        IReadOnlyDictionary<long, TpccBaseline> tpccBaselines = new Dictionary<long, TpccBaseline>();
        if (tpcc)
        {
            tpccScale = new TpccScale(o.TpccWarehouses, o.TpccScale);
            string seedText = o.Seed.ToString(System.Globalization.CultureInfo.InvariantCulture);
            try
            {
                await using DbConnection tpccSetup = await OpenSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false);

                TpccMeta? meta = await TpccLoader.ReadMetaAsync(tpccSetup, ct).ConfigureAwait(false);
                if (meta is null)
                {
                    Console.Error.WriteLine("The TPC-C tables are not loaded. Run `init --workload tpcc` first.");
                    return RunOutcome.Rejected;
                }
                if (meta.Seed != seedText || meta.Warehouses != tpccScale.Warehouses || meta.Scale != tpccScale.FractionText)
                {
                    Console.Error.WriteLine(
                        $"The database holds TPC-C data for seed {meta.Seed}, {meta.Warehouses} warehouse(s) and scale {meta.Scale}; " +
                        $"the run asked for seed {seedText}, {tpccScale.Warehouses} warehouse(s) and scale {tpccScale.FractionText}.");
                    return RunOutcome.Rejected;
                }

                Console.WriteLine($"TPC-C consistency check before the run: {tpccScale.Warehouses:N0} warehouse(s)...");
                System.Diagnostics.Stopwatch checkTime = System.Diagnostics.Stopwatch.StartNew();
                TpccCheck before = await TpccCheck
                    .RunAsync(tpccSetup, tpccScale, null, null, TimeSpan.FromMinutes(2), ct).ConfigureAwait(false);
                if (before.Consistency.Violations > 0)
                {
                    Console.Error.WriteLine("The TPC-C data breaks a consistency condition before the run:");
                    foreach (TpccConditionSummary c in before.Summaries(withLedger: false).Where(c => c.Violations > 0))
                        Console.Error.WriteLine($"  ✗ {c.Name} ({c.Rule}): {c.Violations:N0} of {c.Checked:N0}; first: {c.Examples.FirstOrDefault()}");
                    return new RunOutcome(1, null, false);
                }
                tpccBaselines = before.Baselines;
                Console.WriteLine(
                    $"  {before.Summaries(withLedger: false).Sum(c => c.Checked):N0} case(s) of {before.Consistency.Conditions.Count} " +
                    $"condition(s) hold ({checkTime.Elapsed.TotalSeconds:F1}s).");
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                Console.Error.WriteLine($"TPC-C setup failed: {ex.GetType().Name}: {ex.Message}");
                return new RunOutcome(1, null, false);
            }

            tpccLedger = new TpccLedger(tpccScale.Warehouses);
            tpccOperation = new TpccOperation(connections, tpccScale, tpccLedger, o.Seed, locking, isolation,
                beginWithFirstStatement: o.BeginWithFirstStatement);
        }

        // The in-window scan-visibility probe (see ScanProbe). Started here, before warm-up, and stopped
        // after drain: a short count during warm-up is exactly as wrong as one inside the window. Its
        // connections are its own — one per gateway, routing off, on the probe's deadline.
        IReadOnlyList<string> probeGateways = ScanProbe.EndpointsOf(o.Endpoint);
        ScanProbe? scanProbe = null;
        if (scanProbeEvery is TimeSpan probeEvery)
        {
            Directory.CreateDirectory(o.Output);
            scanProbe = new ScanProbe(
                probeGateways, o.Database, o.Protocol,
                new ConnectionSettings(NoAutoPrepare: o.NoAutoPrepare, RequestTimeoutSeconds: o.ScanProbeTimeout, ConnectionOptions: o.ConnectionOptions),
                dataset, probeEvery, Path.Combine(o.Output, "scan-probe.csv"),
                tokens ? [(TokenOperation.TableName, o.Tokens)] : null);
            scanProbe.Start();
            Console.WriteLine($"Scan probe: COUNT(*) on {probeGateways.Count} gateway(s) every " +
                              $"{Math.Max(probeEvery.TotalSeconds, ScanProbe.MinInterval.TotalSeconds):F0}s for the whole run.");
        }
        await using ScanProbe? scanProbeLifetime = scanProbe;

        // The Elle shapes record every attempt, reads included, to history.edn for Elle, and every write
        // to a ledger for the end-of-run check of their own table. Their tables are created here rather
        // than by init, because they are part of this run's setup and a dataset seeded by an older init
        // must still be usable. The run tag (string keys) and the run key base (integer keys) keep an
        // earlier run's rows out of this run's history when the database is reused.
        bool append = o.Workload == "append";
        bool rw = o.Workload == "rw";
        bool predicate = o.Workload == "predicate";
        ElleHistory? elleHistory = null;
        ElleWriteLedger? elleLedger = null;
        AppendKeySpace? appendKeys = null;
        RegisterKeySpace? registerKeys = null;
        PredicateKeySpace? predicateKeys = null;
        AppendOperation? appendOperation = null;
        RegisterOperation? registerOperation = null;
        PredicateOperation? predicateOperation = null;
        string elleRunTag = "";
        long elleKeyBase = 0;
        if (elleShape)
        {
            Directory.CreateDirectory(o.Output);
            elleHistory = new ElleHistory(Path.Combine(o.Output, "history.edn"));
            elleLedger = new ElleWriteLedger(append ? ElleModel.ListAppend : ElleModel.RwRegister);
            DateTimeOffset startedAt = DateTimeOffset.UtcNow;
            elleRunTag = $"{startedAt:yyyyMMddHHmmss}-{Guid.NewGuid().ToString("N")[..12]}";
            elleKeyBase = RegisterOperation.KeyBaseFor(startedAt);

            // Without a BEGIN every statement is its own transaction, so an autocommit Elle transaction
            // is one step long whatever the shape's own length setting says.
            int txnLengthCap = txnMode == ElleTxnMode.Autocommit ? 1 : int.MaxValue;

            await using (CamusConnection elleSetup = await OpenCamusSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false))
            {
                if (append)
                {
                    await AppendOperation.EnsureTableAsync(elleSetup, connections, TimeSpan.FromSeconds(120), ct).ConfigureAwait(false);
                    appendKeys = new AppendKeySpace(
                        o.Seed, o.AppendKeys, o.AppendMaxWritesPerKey, Math.Min(o.AppendMaxTxnLength, txnLengthCap),
                        keyDistribution ?? KeyDistribution.Uniform);
                    appendOperation = new AppendOperation(
                        connections, appendKeys, elleHistory, elleRunTag, locking, isolation, ledger: elleLedger, mode: txnMode);
                }
                else if (rw)
                {
                    registerKeys = new RegisterKeySpace(
                        o.Seed, o.RwKeys, o.RwMaxWritesPerKey, Math.Min(o.RwMaxTxnLength, txnLengthCap),
                        keyDistribution ?? KeyDistribution.Exponential);
                    registerOperation = new RegisterOperation(
                        connections, registerKeys, elleHistory, elleLedger, rwKeyType, rwAccess, txnMode, elleKeyBase, elleRunTag,
                        locking, isolation);
                    await registerOperation.EnsureTablesAsync(elleSetup, TimeSpan.FromSeconds(120), ct).ConfigureAwait(false);
                }
                else
                {
                    predicateKeys = new PredicateKeySpace(
                        o.Seed, o.PredicateGroups, o.PredicateGroupSize, o.PredicateMaxWritesPerGroup,
                        Math.Min(o.PredicateMaxTxnLength, txnLengthCap), keyDistribution ?? KeyDistribution.Exponential);
                    predicateOperation = new PredicateOperation(
                        connections, predicateKeys, elleHistory, elleLedger, predicateRead, txnMode, elleKeyBase, locking, isolation);
                    await predicateOperation.EnsureTableAsync(elleSetup, TimeSpan.FromSeconds(120), ct).ConfigureAwait(false);
                }
            }
        }
        using ElleHistory? elleHistoryLifetime = elleHistory;

        TokenOperation? tokenOperation = tokens
            ? new TokenOperation(connections, tokenLedger!, locking, isolation)
            : null;
        IWriteOperation writeOperation;
        if (tpccOperation is not null)
            writeOperation = tpccOperation;
        else if (appendOperation is not null)
            writeOperation = appendOperation;
        else if (registerOperation is not null)
            writeOperation = registerOperation;
        else if (predicateOperation is not null)
            writeOperation = predicateOperation;
        else if (tokenOperation is not null)
            writeOperation = tokenOperation;
        else if (transfers)
            writeOperation = new TransferOperation(
                connections, dataset, o.Rows, locking, isolation, ledger: transferLedger, crossTable: crossTable, pipeline: o.Pipeline,
                beginWithFirstStatement: o.BeginWithFirstStatement);
        else
            writeOperation = new WriteOperation(connections, dataset, o.WritesPerTransaction, locking, isolation, pipeline: o.Pipeline,
                beginWithFirstStatement: o.BeginWithFirstStatement);

        IReadOperation readOperation = tpchOperation as IReadOperation
            ?? appendOperation as IReadOperation
            ?? registerOperation as IReadOperation
            ?? predicateOperation as IReadOperation
            ?? tokenOperation as IReadOperation
            ?? new ReadOperation(connections, dataset);
        OperationDispatcher dispatcher = new(readOperation, writeOperation);

        TimeSpan warmup = DurationParser.Parse(o.Warmup);
        TimeSpan measure = DurationParser.Parse(o.Duration);
        TimeSpan drain = DurationParser.Parse(o.Drain);

        Console.WriteLine($"Running {o.Mode}-loop {o.Workload} workload: {o.ReadPercent}/{o.WritePercent} read/write, " +
                          $"{o.Workers} workers over {clientConnections} connections" +
                          (backend == DatabaseBackend.Postgres ? " (postgres backend)" : "") + $", {o.Rows} rows over " +
                          $"{dataset.Tables} table(s), warmup {warmup}, measure {measure}" +
                          (o.StopAfterCompleted > 0 ? $" or until {o.StopAfterCompleted:N0} operations completed" : "") +
                          (elleShape ? $", {ElleTxnModes.Name(txnMode)} transactions" : "") +
                          (o.Pipeline ? ", pipelined writes." : "."));

        RunMetrics metrics;
        IReadOnlyList<IntervalRow> intervals;
        IReadOnlyList<ScanProbeSample> probeSamples = [];

        // The collector covers warm-up, measurement and drain. Warm-up is included on purpose: a
        // backlog that was already climbing before the measured window opened is the difference
        // between a steady-state result and a snapshot of a transient.
        // The generator watches itself for the whole run, always. A client that ran out of CPU, paused
        // for GC, or was never allowed enough in-flight work produces a flat curve that is easy to
        // read as a saturated server.
        ClientResourceSampler clientResources = new();
        clientResources.Start();

        ClientRoundTripSampler? roundTrip = null;
        if (o.ClientRoundTripProfile)
        {
            Directory.CreateDirectory(o.Output);
            roundTrip = new ClientRoundTripSampler(o.Output, metricsInterval);
            roundTrip.Start();
            Console.WriteLine($"Collecting the driver's round-trip profile into {ClientRoundTripSampler.FileName}");
        }

        Reporting.MetricsSampler? sampler = null;
        Reporting.MetricsSamplerResult? samplerResult = null;
        if (metricsTargets.Count > 0)
        {
            Directory.CreateDirectory(o.Output);
            sampler = new Reporting.MetricsSampler(metricsTargets, metricsInterval, Path.Combine(o.Output, "node-metrics.csv"));
            sampler.Start();
            Console.WriteLine($"Collecting metrics from {metricsTargets.Count} node(s) every " +
                              $"{Math.Max(metricsInterval.TotalSeconds, Reporting.MetricsSampler.MinInterval.TotalSeconds):F0}s: " +
                              string.Join(", ", metricsTargets.Select(t => t.Name)));
        }

        try
        {
            if (o.Mode == "closed")
            {
                ClosedLoopScheduler scheduler = new(dispatcher, o.WritesPerTransaction);
                WorkerState[] workers = WorkerState.Build(o.Seed, o.Workers, o.ReadPercent, o.Rows);
                (metrics, intervals) = await scheduler.RunAsync(workers, warmup, measure, ct, o.StopAfterCompleted).ConfigureAwait(false);
            }
            else
            {
                OpenLoopScheduler scheduler = new(dispatcher, o.WritesPerTransaction, o.Seed);
                WorkerState[] workers = WorkerState.Build(o.Seed, o.Workers, o.ReadPercent, o.Rows);
                (metrics, intervals) = await scheduler
                    .RunAsync(workers, o.TargetOps, o.MaxInFlight, warmup, measure, drain, ct, o.StopAfterCompleted).ConfigureAwait(false);
            }
        }
        finally
        {
            await clientResources.StopAsync().ConfigureAwait(false);
            if (roundTrip is not null)
                await roundTrip.StopAsync().ConfigureAwait(false);
            if (sampler is not null)
                samplerResult = await sampler.StopAsync().ConfigureAwait(false);
            if (scanProbe is not null)
                probeSamples = await scanProbe.StopAsync().ConfigureAwait(false);
        }

        // The window the scheduler actually measured: the requested duration, or less when the run
        // reached its completed-operation target first. Every rate below is over this.
        double measuredSeconds = metrics.MeasuredSeconds > 0 ? metrics.MeasuredSeconds : measure.TotalSeconds;
        TimeSpan measured = TimeSpan.FromSeconds(measuredSeconds);

        // Closed after the scheduler has drained, so the only attempts still open are the ones the drain
        // gave up on. They end as :info, which admits both outcomes. elle.json describes the history for
        // the checker; it does not judge it — the Elle check runs outside this process.
        if (elleHistory is not null)
        {
            ElleHistoryStats stats = elleHistory.Close();
            Dictionary<string, object?> elleFacts = new()
            {
                ["model"] = append ? "list-append" : "rw-register",
                ["shape"] = o.Workload,
                ["history"] = "history.edn",
                ["isolation"] = isolation.ToString(),
                ["locking"] = locking.ToString(),
                ["txnMode"] = ElleTxnModes.Name(txnMode),
                ["runTag"] = elleRunTag,
                ["keyBase"] = elleKeyBase,
                ["measuredSeconds"] = measuredSeconds,
                ["invocations"] = stats.Invocations,
                ["ok"] = stats.Ok,
                ["fail"] = stats.Fail,
                ["info"] = stats.Info,
                ["openAtClose"] = stats.OpenAtClose,
                ["processes"] = stats.Processes,
                ["okPerSecond"] = measuredSeconds > 0 ? stats.Ok / measuredSeconds : 0,
                ["acknowledgedWrites"] = elleLedger!.OkWrites,
                ["unresolvedWrites"] = elleLedger.InfoWrites,
                ["failedWrites"] = elleLedger.FailWrites,
            };
            long objectsUsed;
            if (appendKeys is not null)
            {
                objectsUsed = appendKeys.KeysUsed;
                elleFacts["keyDistribution"] = appendKeys.Distribution.ToString().ToLowerInvariant();
                elleFacts["activeKeys"] = appendKeys.ActiveKeys;
                elleFacts["maxWritesPerKey"] = appendKeys.MaxWritesPerKey;
                elleFacts["maxTxnLength"] = appendKeys.MaxTxnLength;
                elleFacts["keysUsed"] = objectsUsed;
            }
            else if (registerKeys is not null)
            {
                objectsUsed = registerKeys.KeysUsed;
                elleFacts["keyDistribution"] = registerKeys.Distribution.ToString().ToLowerInvariant();
                elleFacts["keyType"] = o.RwKeyType.ToLowerInvariant();
                elleFacts["access"] = o.RwAccess.ToLowerInvariant();
                elleFacts["activeKeys"] = registerKeys.ActiveKeys;
                elleFacts["maxWritesPerKey"] = registerKeys.MaxWritesPerKey;
                elleFacts["maxTxnLength"] = registerKeys.MaxTxnLength;
                elleFacts["keysUsed"] = objectsUsed;
            }
            else
            {
                objectsUsed = predicateKeys!.GroupsUsed;
                elleFacts["keyDistribution"] = predicateKeys.Distribution.ToString().ToLowerInvariant();
                elleFacts["predicateRead"] = o.PredicateRead.ToLowerInvariant();
                elleFacts["activeGroups"] = predicateKeys.ActiveGroups;
                elleFacts["groupSize"] = predicateKeys.GroupSize;
                elleFacts["maxWritesPerGroup"] = predicateKeys.MaxWritesPerGroup;
                elleFacts["maxTxnLength"] = predicateKeys.MaxTxnLength;
                elleFacts["groupsUsed"] = objectsUsed;
                elleFacts["keysUsed"] = objectsUsed * predicateKeys.GroupSize;
                elleFacts["groupReadsWithCount"] = predicateOperation!.GroupReadsWithCount;
                elleFacts["countMismatches"] = predicateOperation.CountMismatches;
            }

            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "elle.json"),
                System.Text.Json.JsonSerializer.Serialize(elleFacts, new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
                ct).ConfigureAwait(false);

            Console.WriteLine(
                $"Elle history ({elleFacts["model"]}, {ElleTxnModes.Name(txnMode)}): {stats.Invocations:N0} attempts " +
                $"({stats.Ok:N0} ok, {stats.Fail:N0} fail, {stats.Info:N0} info, {stats.OpenAtClose:N0} open at close) " +
                $"over {objectsUsed:N0} {(predicateKeys is not null ? "groups" : "keys")} in {measuredSeconds:N0}s, " +
                $"{stats.Processes:N0} processes -> history.edn");
        }

        // The probe's verdict is computed once the window is known; it joins reconciliation below.
        ScanProbeResult? scanProbeResult = scanProbe is null
            ? null
            : ScanProbe.Summarize(
                probeSamples, metrics.MeasureStartUtc, measuredSeconds, probeGateways.Count,
                scanProbe.Interval, o.ExpectFaults, scanProbe.LoopFailure);

        // Write the measured artifacts FIRST, before reconciliation. The summary/intervals/errors are
        // the run's actual results and are always valid; reconciliation is a separate post-run check
        // that queries a cluster which may still be recovering from a fault. Writing the measured data
        // first means a reconciliation that cannot complete downgrades the verdict to "could not
        // verify" — it never discards a run that produced perfectly good data.
        RunSummary summary = RunSummary.Build(
            metrics, o.Mode, o.TargetOps, measuredSeconds, o.ExpectFaults,
            writeOperation.RetryAttempts, writeOperation.RetriedTxns, writeOperation.MaxAttemptsUsed);
        RunManifest manifest = BuildManifest(o, dataset, locking, isolation, backend, clientConnections);

        ResultWriter writer = new(o.Output);
        await writer.WriteAsync(manifest, summary, intervals, metrics.Errors, ct).ConfigureAwait(false);

        if (transferLedger is not null)
            await transferLedger.WriteAsync(o.Output, dataset, o.Rows, ct).ConfigureAwait(false);

        // The per-query figures and the TPC-H verdict come from the operation's own journal, cut to the
        // measured window. Like the measured artifacts above they are written before reconciliation.
        TpchResult? tpchResult = null;
        if (tpchOperation is not null)
        {
            (TpchRunReport tpchReport, tpchResult) = TpchReport.Build(
                TpchGenerator.ScaleText(o.TpchScale), o.Seed.ToString(System.Globalization.CultureInfo.InvariantCulture),
                tpchReferences, tpchOperation.Executions, tpchOperation.MismatchCount, metrics.MeasureStartUtc, measuredSeconds);

            System.Text.Json.JsonSerializerOptions indented = new() { WriteIndented = true };
            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "tpch.json"), System.Text.Json.JsonSerializer.Serialize(tpchReport, indented), ct)
                .ConfigureAwait(false);
            if (tpchOperation.MismatchCount > 0)
                await File.WriteAllLinesAsync(
                    Path.Combine(o.Output, "tpch-mismatches.jsonl"),
                    tpchOperation.Mismatches.Select(m => System.Text.Json.JsonSerializer.Serialize(m)), ct).ConfigureAwait(false);

            Console.WriteLine(
                $"TPC-H: {(tpchResult.Passed ? "PASS" : "FAIL")} — {tpchResult.QueriesChecked} of {tpchResult.QueriesEnabled} " +
                $"query(ies) verified in the window, {tpchResult.Verified:N0} verified execution(s) " +
                $"({tpchReport.QueriesPerHour:N0} per hour), {tpchResult.Errors:N0} error(s), " +
                $"{tpchResult.Mismatches:N0} mismatch(es) -> tpch.json");
            foreach (TpchQueryStats q in tpchReport.Queries)
                Console.WriteLine(
                    $"  {q.Query}: {q.Verified,6:N0} ok  p50 {q.P50Ms,10:N1} ms  p99 {q.P99Ms,10:N1} ms  max {q.MaxMs,10:N1} ms" +
                    (q.Errors + q.Mismatches > 0 ? $"  ({q.Errors} error(s), {q.Mismatches} mismatch(es))" : ""));
        }

        // Time anchor for aligning intervals.csv (second 0 == MeasureStartUtc) with wall-clock event
        // streams. Kept as a small standalone artifact so it can be added without disturbing the
        // established summary.json / manifest.json shapes their own consumers depend on.
        await File.WriteAllTextAsync(
            Path.Combine(o.Output, "run-meta.json"),
            System.Text.Json.JsonSerializer.Serialize(
                new
                {
                    measureStartUtc = metrics.MeasureStartUtc.ToString("O"),
                    warmupSeconds = warmup.TotalSeconds,
                    measureSeconds = measuredSeconds,
                    requestedMeasureSeconds = measure.TotalSeconds,
                    stopAfterCompleted = o.StopAfterCompleted,
                    drainSeconds = drain.TotalSeconds,
                },
                new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
            ct).ConfigureAwait(false);

        // The generator's own resource use over the measured window, and whether it was the limiter.
        ClientResources? clientResourceSummary = clientResources.Summarize(
            metrics.MeasureStartUtc, summary.MeasuredSeconds, o.Mode, o.Workers, clientConnections,
            o.MaxInFlight, summary.AchievedOpsPerSec, MeanOperationLatencyMs(summary));

        if (clientResourceSummary is not null)
        {
            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "client-resources.json"),
                System.Text.Json.JsonSerializer.Serialize(
                    clientResourceSummary, new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
                ct).ConfigureAwait(false);
        }

        // What the cluster says it is. Captured after the measured window so the recorded placement is
        // the one the run left behind, and never allowed to fail the run: this is provenance for a
        // measurement that already happened. It comes before the bottleneck report because that report
        // attributes each partition's work to the node leading it, and the placement is where
        // leadership is known.
        Cluster.ClusterFacts? clusterFacts = null;
        if (nodeEndpoints.Count > 0)
        {
            try
            {
                Cluster.ClusterProbe probe = new(nodeEndpoints, o.Database);
                await using CamusConnection rangeReader = await OpenCamusSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false);
                Cluster.ClusterFacts facts = await probe.CaptureAsync(rangeReader, dataset.TableNames, ct).ConfigureAwait(false);
                clusterFacts = facts;

                await File.WriteAllTextAsync(
                    Path.Combine(o.Output, "cluster-facts.json"), Cluster.ClusterProbe.Serialize(facts), ct).ConfigureAwait(false);

                Console.WriteLine($"  Cluster fingerprint : {facts.DurabilityFingerprint}");
                foreach (Cluster.NodeFacts node in facts.Nodes)
                {
                    foreach (string error in node.Errors)
                        Console.Error.WriteLine($"  ⚠ node '{node.Node}' could not answer {error}");
                }
                foreach (string error in facts.Errors)
                    Console.Error.WriteLine($"  ⚠ {error}");
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                Console.Error.WriteLine($"  ⚠ could not capture cluster facts: {ex.GetType().Name}: {ex.Message}");
            }
        }

        // Server-side evidence, when the run collected it. Written before reconciliation for the same
        // reason the measured artifacts are: a cluster that is still settling must not cost the run the
        // metrics it already gathered.
        if (sampler is not null && samplerResult is not null)
        {
            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "node-metrics-meta.json"),
                System.Text.Json.JsonSerializer.Serialize(
                    samplerResult, new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
                ct).ConfigureAwait(false);

            await sampler.WriteLastScrapesAsync(o.Output, ct).ConfigureAwait(false);

            foreach (Reporting.NodeSampleStats node in samplerResult.Nodes)
            {
                if (node.Failed > 0)
                    Console.Error.WriteLine(
                        $"  ⚠ metrics scrape for '{node.Node}' failed {node.Failed} of " +
                        $"{node.Failed + node.Succeeded} time(s); last error: {node.LastError}");
            }

            await WriteBottleneckReportAsync(
                o.Output, manifest, summary, sampler, metrics, measured, clientResourceSummary, clusterFacts, ct)
                .ConfigureAwait(false);
        }

        // Reconciliation (outside the measured window). Never crashes the run: neither a query that
        // cannot complete nor a connection that cannot even open discards the artifacts above — both
        // downgrade the verdict to "could not verify".
        // An Elle shape's unknown commits wrote only to its own table, so they cannot widen the band
        // for the seeded rows. The seeded rows must be exactly as they were.
        long datasetIndeterminate = elleShape || tokens || tpcc ? 0 : writeOperation.IndeterminateTxns;

        ReconciliationResult reconciliation;
        try
        {
            // The verification connection carries its own, long per-request deadline: an aggregate over a
            // hot table takes seconds, and on the load deadline every attempt timed out and the verdict
            // read "unavailable" for a cluster that was answering point reads the whole time.
            await using DbConnection verify = await OpenSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false);
            reconciliation = await Reconciliation
                .VerifyOrInconclusiveAsync(
                    verify, dataset, metrics, baselineVersionSum, writeOperation.CommittedRows,
                    datasetIndeterminate, writeOperation.RowsPerTransaction, o.ExpectFaults, o.Rows, ct,
                    bankMode: transfers, baselineBalanceSum: baselineBalanceSum,
                    retryBudget: TimeSpan.FromSeconds(Math.Max(1, o.ReconcileTimeout)),
                    rowAttribution: attribution, rowAttributionSkip: attributionSkip,
                    scanProbe: scanProbeResult)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            reconciliation = Reconciliation.Inconclusive(
                $"the reconciliation connection could not be opened — {ex.GetType().Name}: {ex.Message}",
                datasetIndeterminate, metrics.Conflicts,
                baselineBalanceSum, rowAttributionExpected: attribution is not null, scanProbe: scanProbeResult);
        }

        // The token verdict joins reconciliation like the scan probe: its own reads of its own table, judged
        // against the journal, and a failure that fails the run.
        if (tokenLedger is not null)
        {
            Metrics.TokenResult tokenResult;
            try
            {
                await using CamusConnection tokenVerify = await OpenCamusSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false);
                (IReadOnlyList<Metrics.TokenRow> rows, IReadOnlyList<string> indexIds) = await TokenOperation
                    .ReadFinalAsync(tokenVerify, TimeSpan.FromSeconds(Math.Max(1, o.ReconcileTimeout)), ct).ConfigureAwait(false);
                tokenResult = tokenLedger.Judge(rows, indexIds);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                tokenResult = Metrics.TokenResult.Unavailable($"{ex.GetType().Name}: {ex.Message}", tokenLedger, o.Tokens);
            }

            reconciliation = reconciliation with
            {
                Tokens = tokenResult,
                Failures = reconciliation.Failures.Concat(tokenResult.Failures).ToList(),
            };
            await tokenLedger.WriteAsync(o.Output, ct).ConfigureAwait(false);
            Console.WriteLine(
                $"Tokens: {(tokenResult.Passed ? "PASS" : "FAIL")} — {tokenResult.Rows:N0} row(s) for {tokenResult.Tokens:N0} token(s), " +
                $"{tokenResult.Committed:N0} move(s) committed, {tokenResult.Indeterminate:N0} indeterminate, " +
                $"{tokenResult.Reads:N0} lookup(s) with {tokenResult.ReadViolations:N0} violation(s) -> token-ledger.csv");
        }

        // The Elle shapes' final-state verdict joins reconciliation the same way: the run's own reads of
        // its own table, judged against the ledger of every write it attempted. Read after the drain, so
        // the only writes that may still land are the unresolved ones, which the judge admits either way.
        if (elleLedger is not null)
        {
            TimeSpan finalBudget = TimeSpan.FromSeconds(Math.Max(1, o.ReconcileTimeout));
            Elle.QuiescentResult? finalState = null;
            try
            {
                // The final read has connections of its own, on the reconciliation deadline. The
                // predicate shape scans its table for the first groups and every shape counts a key
                // range. On the load connections the scans hit the point-operation deadline, and the
                // weekly volume run of 2026-11-22 reported six final states as unavailable.
                ConnectionSettings finalSettings = settings with
                {
                    RequestTimeoutSeconds = Math.Max(o.ReconcileRequestTimeout, o.RequestTimeout ?? 0),
                };
                await using ConnectionSet finalConnections = await ConnectionSet
                    .OpenAsync(o.Endpoint, o.Database, o.Protocol, o.Connections, finalSettings, ct).ConfigureAwait(false);
                finalState = appendOperation is not null
                    ? await appendOperation.ReadFinalAsync(finalConnections, finalBudget, ct).ConfigureAwait(false)
                    : registerOperation is not null
                        ? await registerOperation.ReadFinalAsync(finalConnections, finalBudget, ct).ConfigureAwait(false)
                        : await predicateOperation!.ReadFinalAsync(finalConnections, finalBudget, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                // The read itself never throws, so this is the open or the close of the connections.
                // A failed close after a completed read keeps the result of that read.
                finalState ??= Elle.QuiescentResult.Unavailable(
                    $"the final-read connections could not be opened — {ex.GetType().Name}: {ex.Message}",
                    appendOperation is not null ? ElleModel.ListAppend : ElleModel.RwRegister, elleLedger);
            }
            Elle.QuiescentResult quiescent = finalState;

            reconciliation = reconciliation with
            {
                Elle = quiescent,
                Failures = reconciliation.Failures.Concat(quiescent.Failures).ToList(),
            };
            Console.WriteLine(
                $"Elle final state: {(quiescent.Passed ? "PASS" : "FAIL")} — {quiescent.KeysRead:N0} key(s) read back ({quiescent.Keys:N0} with writes), " +
                $"{quiescent.RowsPresent:N0} present, {quiescent.OkWrites:N0} acknowledged / {quiescent.InfoWrites:N0} unresolved / " +
                $"{quiescent.FailWrites:N0} refused write(s); {quiescent.LostWrites:N0} lost, {quiescent.AbortedVisible:N0} refused-but-visible, " +
                $"{quiescent.GarbageValues:N0} garbage, {quiescent.DuplicateRows:N0} duplicate row(s), {quiescent.PathMismatches:N0} path mismatch(es), " +
                $"{quiescent.RealtimeStaleFinals:N0} real-time stale final(s)" +
                (quiescent.CountMismatches > 0 ? $", {quiescent.CountMismatches:N0} COUNT(*) disagreement(s)" : "") +
                (quiescent.Status == "verified" ? "" : $" — {quiescent.Status}"));
        }

        if (tpchResult is not null)
        {
            reconciliation = reconciliation with
            {
                Tpch = tpchResult,
                Failures = reconciliation.Failures.Concat(tpchResult.Failures).ToList(),
            };
        }

        // The TPC-C verdict: the consistency conditions of the final state, the ledger bands, and what the
        // transactions saw while they ran. Read after the drain, like the other shapes' final checks.
        if (tpccOperation is not null)
        {
            TpccCheck? after = null;
            string? checkError = null;
            try
            {
                await using DbConnection tpccVerify = await OpenSingleAsync(o, ct, o.ReconcileRequestTimeout).ConfigureAwait(false);
                after = await TpccCheck
                    .RunAsync(tpccVerify, tpccScale!, tpccBaselines, tpccLedger, TimeSpan.FromSeconds(Math.Max(1, o.ReconcileTimeout)), ct)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                checkError = $"{ex.GetType().Name}: {ex.Message}";
            }

            (TpccRunReport tpccReport, TpccResult tpccResult) = TpccReport.Build(
                tpccScale!, o.Seed.ToString(System.Globalization.CultureInfo.InvariantCulture), tpccOperation.Executions,
                tpccOperation.AnomalyCount, after, checkError, metrics.MeasureStartUtc, measuredSeconds);

            System.Text.Json.JsonSerializerOptions indented = new() { WriteIndented = true };
            await File.WriteAllTextAsync(
                Path.Combine(o.Output, "tpcc.json"), System.Text.Json.JsonSerializer.Serialize(tpccReport, indented), ct)
                .ConfigureAwait(false);
            if (tpccOperation.AnomalyCount > 0)
                await File.WriteAllLinesAsync(
                    Path.Combine(o.Output, "tpcc-anomalies.jsonl"),
                    tpccOperation.Anomalies.Select(a => System.Text.Json.JsonSerializer.Serialize(a)), ct).ConfigureAwait(false);

            reconciliation = reconciliation with
            {
                Tpcc = tpccResult,
                Failures = reconciliation.Failures.Concat(tpccResult.Failures).ToList(),
            };

            Console.WriteLine(
                $"TPC-C: {(tpccResult.Passed ? "PASS" : "FAIL")} — {tpccResult.Committed:N0} commit(s) in the window " +
                $"({tpccReport.NewOrdersPerMinute:N0} New-Orders per minute, {tpccReport.TransactionsPerSecond:N1} transactions/s), " +
                $"{tpccResult.Undecided:N0} undecided, {tpccResult.Conflicts:N0} conflict(s) past the retries, {tpccResult.Errors:N0} error(s), " +
                $"{tpccResult.Anomalies:N0} anomaly(ies); {tpccResult.ConditionViolations:N0} violation(s) in " +
                $"{tpccResult.ConditionsChecked:N0} consistency case(s)" +
                (tpccResult.Status == "verified" ? "" : $" — {tpccResult.Status}") + " -> tpcc.json");
            foreach (TpccTransactionStats t in tpccReport.Transactions)
                Console.WriteLine(
                    $"  {t.Transaction,-12}: {t.Committed,8:N0} ok  p50 {t.P50Ms,8:N1} ms  p99 {t.P99Ms,8:N1} ms  max {t.MaxMs,8:N1} ms  " +
                    $"{t.Retries:N0} retry(ies)" + (t.RolledBack > 0 ? $"  {t.RolledBack:N0} rolled back" : ""));
        }

        if (reconciliation.RowAttribution is RowAttributionResult rowResult)
            await Metrics.RowAttribution.WriteViolationsAsync(o.Output, rowResult, ct).ConfigureAwait(false);

        await File.WriteAllTextAsync(
            Path.Combine(o.Output, "reconciliation.json"),
            System.Text.Json.JsonSerializer.Serialize(reconciliation, new System.Text.Json.JsonSerializerOptions { WriteIndented = true }),
            ct).ConfigureAwait(false);

        PrintConsole(summary, reconciliation, o.Output, clientResourceSummary);
        return new RunOutcome(summary.Valid && reconciliation.Passed ? 0 : 1, summary, reconciliation.Passed);
    }

    /// <summary>
    /// Writes <c>bottleneck-report.md</c> from the run's own artifacts plus the metrics it collected,
    /// so a cluster run needs no second command to produce its evidence. The window handed to the
    /// report is the measured one, which is what makes the server figures comparable between runs —
    /// the collector also covered warm-up and drain, and those must not enter the numbers.
    ///
    /// <para>Failure here is reported and swallowed. The report is a convenience over data already on
    /// disk; the <c>report</c> verb can rebuild it later, and losing it must not fail a valid run.</para>
    /// </summary>
    private static async Task WriteBottleneckReportAsync(
        string output, RunManifest manifest, RunSummary summary, Reporting.MetricsSampler sampler,
        RunMetrics metrics, TimeSpan measure, ClientResources? clientResources,
        Cluster.ClusterFacts? facts, CancellationToken ct)
    {
        try
        {
            string csvPath = Path.Combine(output, "node-metrics.csv");
            if (!File.Exists(csvPath))
                return;

            Reporting.NodeMetricsSeries series = Reporting.NodeMetricsSeries.Load(csvPath);

            // Histogram means still come from a raw scrape: the series keeps every _sum and _count but
            // drops the buckets, and one node's stage means are worth more than none.
            Reporting.PrometheusScrape? scrape = sampler.LastScrapes.Count > 0
                ? Reporting.PrometheusScrape.Parse(sampler.LastScrapes.Values.First())
                : null;

            string report = Reporting.BottleneckReport.Build(
                manifest, summary, scrape, series,
                Reporting.MetricsWindow.Measured(metrics.MeasureStartUtc, measure.TotalSeconds),
                clientResources, facts);

            await File.WriteAllTextAsync(Path.Combine(output, "bottleneck-report.md"), report, ct).ConfigureAwait(false);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            Console.Error.WriteLine($"  ⚠ could not build bottleneck-report.md: {ex.GetType().Name}: {ex.Message}");
        }
    }

    /// <summary>
    /// Compares two run directories. Exit code 3 means the pair is not comparable — deliberately
    /// distinct from 1, a gate failure: "these runs cannot be compared" and "this run missed its
    /// target" call for different actions, and a script that conflates them will re-run the wrong
    /// thing.
    /// </summary>
    private static async Task<int> RunCompareAsync(CompareOptions o, CancellationToken ct)
    {
        RunBundle baseline;
        RunBundle candidate;
        try
        {
            baseline = RunBundle.Load(o.Baseline);
            candidate = RunBundle.Load(o.Candidate);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"Could not load a run directory: {ex.Message}");
            return 2;
        }

        ComparisonResult result = RunComparison.Compare(
            baseline, candidate, o.Allow.ToList(), o.RequireRatio, o.RequireOps, o.P99BudgetMs);

        string report = RunComparison.Render(baseline, candidate, result);
        Console.Write(report);

        if (!string.IsNullOrWhiteSpace(o.Output))
        {
            Directory.CreateDirectory(o.Output);
            await File.WriteAllTextAsync(Path.Combine(o.Output, "comparison.md"), report, ct).ConfigureAwait(false);
            Console.WriteLine($"Wrote {Path.Combine(o.Output, "comparison.md")}");
        }

        if (!result.Comparable)
            return 3;
        return result.GatesPassed ? 0 : 1;
    }

    /// <summary>
    /// Aggregates repeated runs into a baseline. Exit code 3 means the runs are not one baseline —
    /// the same distinction the comparison draws, because averaging different experiments is a
    /// different mistake from failing to reach a bar.
    /// </summary>
    private static async Task<int> RunBaselineAsync(BaselineOptions o, CancellationToken ct)
    {
        List<RunBundle> bundles = new();
        foreach (string directory in o.Runs)
        {
            try
            {
                bundles.Add(RunBundle.Load(directory));
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"Could not load '{directory}': {ex.Message}");
                return 2;
            }
        }

        if (bundles.Count == 0)
        {
            Console.Error.WriteLine("--runs named no run directories.");
            return 2;
        }

        BaselineResult result = BaselineSummary.Build(bundles);
        string report = BaselineSummary.Render(result);
        Console.Write(report);

        if (!string.IsNullOrWhiteSpace(o.Output))
        {
            Directory.CreateDirectory(o.Output);
            await File.WriteAllTextAsync(Path.Combine(o.Output, "baseline.md"), report, ct).ConfigureAwait(false);
            Console.WriteLine($"Wrote {Path.Combine(o.Output, "baseline.md")}");
        }

        if (!result.Comparable)
            return 3;
        return result.Established ? 0 : 1;
    }

    private static async Task<int> RunCleanupAsync(CleanupOptions o, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(o.Database) ||
            o.Database is "default" or "system" ||
            !string.Equals(o.Confirm, o.Database, StringComparison.Ordinal))
        {
            Console.Error.WriteLine("cleanup refused: --confirm must equal a non-empty, non-default --database.");
            return 2;
        }
        if ((BackendSupport.Parse(o, out DatabaseBackend backend) ?? BackendSupport.CommonError(o, backend)) is string backendError)
        {
            Console.Error.WriteLine(backendError);
            return 2;
        }
        if (backend == DatabaseBackend.Postgres && o.Database == PostgresConnections.AdminDatabase)
        {
            Console.Error.WriteLine($"cleanup refused: '{o.Database}' is the database the postgres backend administers from.");
            return 2;
        }

        Console.WriteLine($"Dropping workload database '{o.Database}'...");
        await ConnectionSet.DropDatabaseAsync(o.Endpoint, o.Database, o.Protocol, SetupSettings(o), ct).ConfigureAwait(false);
        Console.WriteLine("Cleanup complete.");
        return 0;
    }

    private static async Task<int> RunReportAsync(ReportOptions o, CancellationToken ct)
    {
        string manifestPath = Path.Combine(o.Output, "manifest.json");
        string summaryPath = Path.Combine(o.Output, "summary.json");
        if (!File.Exists(manifestPath) || !File.Exists(summaryPath))
        {
            Console.Error.WriteLine($"Run artifacts not found in {o.Output} (need manifest.json and summary.json).");
            return 2;
        }
        if (string.IsNullOrWhiteSpace(o.Metrics) && string.IsNullOrWhiteSpace(o.NodeMetrics))
        {
            Console.Error.WriteLine("Pass --metrics (a single /metrics scrape), --node-metrics (a collected node-metrics.csv), or both.");
            return 2;
        }
        if (!string.IsNullOrWhiteSpace(o.Metrics) && !File.Exists(o.Metrics))
        {
            Console.Error.WriteLine($"Metrics scrape file not found: {o.Metrics}");
            return 2;
        }
        if (!string.IsNullOrWhiteSpace(o.NodeMetrics) && !File.Exists(o.NodeMetrics))
        {
            Console.Error.WriteLine($"Node metrics file not found: {o.NodeMetrics}");
            return 2;
        }

        var json = new System.Text.Json.JsonSerializerOptions(System.Text.Json.JsonSerializerDefaults.Web);
        RunManifest manifest = System.Text.Json.JsonSerializer.Deserialize<RunManifest>(
            await File.ReadAllTextAsync(manifestPath, ct).ConfigureAwait(false), json)!;
        RunSummary summary = System.Text.Json.JsonSerializer.Deserialize<RunSummary>(
            await File.ReadAllTextAsync(summaryPath, ct).ConfigureAwait(false), json)!;
        Reporting.PrometheusScrape? scrape = string.IsNullOrWhiteSpace(o.Metrics)
            ? null
            : Reporting.PrometheusScrape.Parse(await File.ReadAllTextAsync(o.Metrics, ct).ConfigureAwait(false));

        Reporting.NodeMetricsSeries? series = string.IsNullOrWhiteSpace(o.NodeMetrics)
            ? null
            : Reporting.NodeMetricsSeries.Load(o.NodeMetrics);

        // The measured window comes from the run's own anchor when it wrote one. Without it the report
        // covers every sample collected, which includes warm-up and drain — so it says which it used.
        Reporting.MetricsWindow window = ReadMeasuredWindow(o.Output) ?? Reporting.MetricsWindow.All;

        // Placement comes from the run's own capture. Rebuilding a report without it still works; the
        // partitions simply carry no leader and no tables, which the section says out loud.
        string factsPath = Path.Combine(o.Output, "cluster-facts.json");
        Cluster.ClusterFacts? facts = File.Exists(factsPath)
            ? Cluster.ClusterProbe.Deserialize(await File.ReadAllTextAsync(factsPath, ct).ConfigureAwait(false))
            : null;

        string report = Reporting.BottleneckReport.Build(
            manifest, summary, scrape, series, window, clientResources: null, facts: facts);
        string reportPath = Path.Combine(o.Output, "bottleneck-report.md");
        await File.WriteAllTextAsync(reportPath, report, ct).ConfigureAwait(false);
        Console.WriteLine($"Wrote {reportPath}");
        return 0;
    }

    /// <summary>
    /// The measured window recorded by the run, or null when <c>run-meta.json</c> is absent or
    /// unreadable. A report built without it still works; it just covers warm-up and drain too, which
    /// is why the caller must not silently substitute one for the other.
    /// </summary>
    private static Reporting.MetricsWindow? ReadMeasuredWindow(string outputDir)
    {
        try
        {
            string path = Path.Combine(outputDir, "run-meta.json");
            if (!File.Exists(path))
                return null;

            using System.Text.Json.JsonDocument doc = System.Text.Json.JsonDocument.Parse(File.ReadAllText(path));
            if (!doc.RootElement.TryGetProperty("measureStartUtc", out System.Text.Json.JsonElement startElement) ||
                !doc.RootElement.TryGetProperty("measureSeconds", out System.Text.Json.JsonElement secondsElement))
                return null;

            if (!DateTime.TryParse(startElement.GetString(), null,
                    System.Globalization.DateTimeStyles.RoundtripKind, out DateTime start))
                return null;

            return Reporting.MetricsWindow.Measured(start.ToUniversalTime(), secondsElement.GetDouble());
        }
        catch (Exception)
        {
            // A malformed anchor is not worth failing a report over; the full-range window is correct,
            // just wider than the measured one.
            return null;
        }
    }

    /// <summary>
    /// One connection for setup, verification or maintenance work. <paramref name="requestTimeout"/>
    /// overrides the per-request deadline: the <c>run</c> verb passes its reconciliation deadline for
    /// the connections that read aggregates and scan rows, which the load deadline is too short for.
    /// </summary>
    private static Task<DbConnection> OpenSingleAsync(CommonOptions o, CancellationToken ct, int? requestTimeout = null)
        => ConnectionSet.OpenSingleAsync(o.Endpoint, o.Database, o.Protocol, SetupSettings(o, requestTimeout), ct);

    /// <summary>
    /// One CamusDB connection, for the setup and verification of the shapes that run on CamusDB only
    /// (tokens, the Elle shapes, the cluster probe). <see cref="BackendSupport.RunError"/> refuses those
    /// on the postgres backend before this is reached.
    /// </summary>
    private static Task<CamusConnection> OpenCamusSingleAsync(CommonOptions o, CancellationToken ct, int? requestTimeout = null)
        => ConnectionSet.OpenCamusSingleAsync(o.Endpoint, o.Database, o.Protocol, SetupSettings(o, requestTimeout), ct);

    /// <summary>
    /// The settings of a setup, verification or maintenance connection. On CamusDB they keep the client
    /// defaults apart from auto-prepare and the deadline. On the postgres backend they also carry
    /// <c>--connection-options</c>, because that is where the user name, password and TLS settings of a
    /// PostgreSQL connection go, and every connection needs them.
    /// </summary>
    private static ConnectionSettings SetupSettings(CommonOptions o, int? requestTimeout = null)
    {
        DatabaseBackend backend = DatabaseBackends.TryParse(o.Backend, out DatabaseBackend parsed) ? parsed : DatabaseBackend.Camus;
        return new ConnectionSettings(
            NoAutoPrepare: o.NoAutoPrepare,
            RequestTimeoutSeconds: requestTimeout is > 0 ? requestTimeout : o.RequestTimeout,
            ConnectionOptions: backend == DatabaseBackend.Postgres ? o.ConnectionOptions : null,
            Backend: backend);
    }

    /// <summary>Accepts the CLI spelling (snake_case, case-insensitive) for concurrency-control knobs.</summary>
    private static bool TryParseLocking(string value, out CamusLocking locking)
    {
        switch (value.Trim().ToLowerInvariant())
        {
            case "optimistic": locking = CamusLocking.Optimistic; return true;
            case "pessimistic": locking = CamusLocking.Pessimistic; return true;
            default: locking = CamusLocking.Optimistic; return false;
        }
    }

    private static bool TryParseIsolation(string value, out CamusIsolationLevel isolation)
    {
        switch (value.Trim().ToLowerInvariant())
        {
            case "read_committed": isolation = CamusIsolationLevel.ReadCommitted; return true;
            case "serializable": isolation = CamusIsolationLevel.Serializable; return true;
            default: isolation = CamusIsolationLevel.ReadCommitted; return false;
        }
    }

    private static RunManifest BuildManifest(
        RunOptions o, Dataset dataset, CamusLocking locking, CamusIsolationLevel isolation,
        DatabaseBackend backend, int clientConnections) => new(
        ToolVersion: Assembly.GetExecutingAssembly().GetName().Version?.ToString() ?? "0.0.0",
        GitCommit: Environment.GetEnvironmentVariable("CAMUS_GIT_COMMIT"),
        Endpoint: o.Endpoint,
        Database: o.Database,
        // The postgres backend refuses --protocol rest, and its wire protocol is PostgreSQL's whatever
        // the option says.
        Protocol: backend == DatabaseBackend.Postgres ? "pgwire" : o.Protocol,
        Mode: o.Mode,
        Seed: o.Seed,
        Rows: o.Rows,
        PayloadBytes: o.PayloadBytes,
        Tables: dataset.Tables,
        WorkloadKind: o.Workload,
        Workers: o.Workers,
        Connections: clientConnections,
        TargetOps: o.TargetOps,
        ReadPercent: o.ReadPercent,
        WritePercent: o.WritePercent,
        WritesPerTransaction: o.WritesPerTransaction,
        Locking: locking.ToString(),
        Isolation: isolation.ToString(),
        NoAutoPrepare: o.NoAutoPrepare,
        RequestTimeoutSeconds: o.RequestTimeout,
        RoutingMode: o.RoutingMode,
        RoutingNodes: o.RoutingNodes,
        ConnectionOptions: o.ConnectionOptions,
        Pipeline: o.Pipeline,
        TxnMode: o.TxnMode.Trim().ToLowerInvariant(),
        ExpectFaults: o.ExpectFaults,
        SchemaFingerprint: dataset.Fingerprint(),
        StartedAtUtc: DateTime.UtcNow.ToString("O"),
        Runtime: Environment.Version.ToString(),
        Os: Environment.OSVersion.ToString(),
        ProcessorCount: Environment.ProcessorCount,
        ClientPackageVersion: backend == DatabaseBackend.Postgres ? PostgresConnections.DriverVersion() : ClientPackageVersion(),
        TpchScale: o.Workload == "tpch" ? TpchGenerator.ScaleText(o.TpchScale) : null,
        TpchQueries: o.Workload == "tpch"
            ? (TpchQueries.TryParseSelection(o.TpchQueries, out IReadOnlyList<TpchQuery> selected, out _)
                ? string.Join(",", selected.Select(q => q.Number))
                : o.TpchQueries)
            : null,
        TpccWarehouses: o.Workload == "tpcc" ? o.TpccWarehouses.ToString(System.Globalization.CultureInfo.InvariantCulture) : null,
        TpccScale: o.Workload == "tpcc" ? o.TpccScale.ToString("0.####", System.Globalization.CultureInfo.InvariantCulture) : null,
        Backend: DatabaseBackends.Name(backend),
        BeginWithFirstStatement: backend == DatabaseBackend.Postgres || o.BeginWithFirstStatement);

    /// <summary>
    /// The client library version actually loaded, read from the assembly rather than written down.
    /// A hand-maintained string silently keeps naming an old version after a package bump, and a
    /// comparison that trusts it then compares two different clients as if they were one.
    /// </summary>
    private static string ClientPackageVersion()
    {
        Assembly assembly = typeof(CamusConnection).Assembly;
        string version = assembly.GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion
            ?? assembly.GetName().Version?.ToString()
            ?? "unknown";
        return $"{assembly.GetName().Name} {version}";
    }

    /// <summary>
    /// The mean whole-operation latency the run saw, weighted by how many of each kind completed. It
    /// feeds the Little's Law check, which needs the average time an operation occupied a worker.
    /// </summary>
    private static double MeanOperationLatencyMs(RunSummary s)
    {
        long total = s.CompletedRead + s.CompletedWrite;
        if (total == 0)
            return 0;

        // p50 stands in for the mean here: the summary keeps percentiles, not a sum, and the check
        // only needs the order of magnitude of in-flight work.
        return ((s.ReadLatency.P50 * s.CompletedRead) + (s.WriteLatency.P50 * s.CompletedWrite)) / total;
    }

    private static void PrintConsole(RunSummary s, ReconciliationResult r, string output, ClientResources? client)
    {
        Console.WriteLine();
        Console.WriteLine($"  Completed ops/s     : {s.AchievedOpsPerSec:F1}");
        Console.WriteLine($"  Read ops/s          : {s.ReadOpsPerSec:F1}");
        Console.WriteLine($"  Write txns/s        : {s.WriteTxnsPerSec:F1}");
        Console.WriteLine($"  Mix reads/writes    : {s.ReadPercentActual:F1}% / {s.WritePercentActual:F1}%");
        Console.WriteLine($"  Read p50/p99 (ms)   : {s.ReadLatency.P50:F2} / {s.ReadLatency.P99:F2}");
        Console.WriteLine($"  Write p50/p99 (ms)  : {s.WriteLatency.P50:F2} / {s.WriteLatency.P99:F2}");
        Console.WriteLine($"  Commit p50/p99 (ms) : {s.WriteCommit.P50:F2} / {s.WriteCommit.P99:F2}");
        Console.WriteLine($"  Conflicts           : {s.Conflicts}");
        Console.WriteLine($"  Conflict retries    : {s.RetryAttempts} over {s.RetriedTxns} txn(s)");
        Console.WriteLine($"  Retries per write   : {s.RetriesPerWriteTxn:F3}");
        Console.WriteLine($"  Max attempts used   : {s.MaxAttemptsUsed}");
        Console.WriteLine($"  Indeterminate       : {s.Indeterminate}");
        Console.WriteLine($"  Reconciliation      : {(r.Passed ? "PASS" : "FAIL")}");
        Console.WriteLine($"  Row attribution     : {DescribeRowAttribution(r.RowAttribution)}");
        Console.WriteLine($"  Scan probe          : {DescribeScanProbe(r.ScanProbe)}");
        if (r.Aggregates is { Count: > 0 } reads)
            Console.WriteLine($"  Aggregates          : " + string.Join("; ", reads.Select(a => $"{a.Sql} {a.ElapsedMs:F0} ms×{a.Attempts}")));
        foreach (string f in r.Failures)
            Console.WriteLine($"    ✗ {f}");
        Console.WriteLine($"  Run validity        : {(s.Valid ? "VALID" : "INVALID")}" +
                          (s.ExpectFaults ? " (expect-faults waivers active)" : ""));
        foreach (string w in s.ValidityWarnings)
            Console.WriteLine($"    ⚠ {w}");
        if (client is not null)
        {
            Console.WriteLine($"  Client headroom     : {(client.HeadroomAvailable ? "OK" : "SUSPECT")} " +
                              $"(CPU {client.CpuUtilization:P0} of {client.ProcessorCount} core(s), " +
                              $"alloc {client.AllocatedMbPerSecond:F0} MB/s, pool queue peak {client.PeakThreadPoolQueue} " +
                              $"p95 {client.ThreadPoolQueueP95:F0} longest backlog {client.ThreadPoolBacklogSeconds:F0} s)");
            foreach (string warning in client.Warnings)
                Console.WriteLine($"    ⚠ {warning}");
        }
        Console.WriteLine();
        Console.WriteLine($"  Artifacts written to: {output}");
    }

    /// <summary>One line for the in-window scan probe, present or not.</summary>
    private static string DescribeScanProbe(ScanProbeResult? p) => p switch
    {
        null => "OFF (pass --scan-probe-interval to count rows on every gateway during the run)",
        { Passed: true } =>
            $"PASS ({p.Probes} COUNT(*) probe(s) on {p.Gateways} gateway(s), {p.InWindowProbes} in the window, " +
            $"all exact; {p.MeanElapsedMs:F0} ms mean / {p.MaxElapsedMs:F0} ms max)",
        _ =>
            $"FAIL ({p.Short} short, {p.Errors} failed of {p.Probes} probe(s) on {p.Gateways} gateway(s); " +
            $"lowest count {p.MinRows})",
    };

    /// <summary>
    /// One line for the per-row verdict. It always prints for a transfer run, including when the check
    /// did not run: a reader who sees only "Reconciliation: PASS" cannot tell whether the strongest
    /// check ran, and that is precisely how a leak that cancels in the totals has passed before.
    /// </summary>
    private static string DescribeRowAttribution(RowAttributionResult? r) => r switch
    {
        null => "n/a (only the transfer workloads keep a per-row journal)",
        { Status: RowAttributionStatus.Disabled } =>
            $"OFF — {r.Reason} SUM(balance) alone cannot see leaked writes that cancel out.",
        { Status: RowAttributionStatus.Unavailable } => $"NOT VERIFIED — {r.Reason}",
        { TotalViolations: 0 } =>
            $"PASS ({r.RowsScanned} row(s) scanned, {r.RowsInAmbiguityBand} inside the indeterminate band)",
        _ =>
            $"FAIL ({r.TotalViolations} violating row(s) of {r.RowsScanned} scanned; " +
            $"{r.RowsInAmbiguityBand} inside the indeterminate band)",
    };
}
