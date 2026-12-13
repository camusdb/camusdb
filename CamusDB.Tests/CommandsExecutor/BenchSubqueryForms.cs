/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

using NUnit.Framework;

using CamusDB.Core;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Transactions;

namespace CamusDB.Tests.CommandsExecutor;

/// <summary>
/// Measures the four subquery membership forms over the shape of a well-known PostgreSQL comparison:
/// <c>customers(id)</c> and <c>orders(customer_id)</c>, with 20 % of the customers without an order.
///
/// <list type="bullet">
/// <item><c>id IN (SELECT customer_id FROM orders)</c></item>
/// <item><c>id NOT IN (SELECT customer_id FROM orders)</c></item>
/// <item><c>EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = cu.id)</c></item>
/// <item><c>NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = cu.id)</c></item>
/// </list>
///
/// <para>Each form runs against an inner column with and without a single-column index, and in three
/// states of the inner column: <c>NOT NULL</c>, nullable with no NULL row, and nullable with one NULL
/// row. Each statement runs in two transaction kinds: the read-only snapshot that an autocommit
/// <c>SELECT</c> gets from the server, and a Serializable read-write transaction, which takes the
/// predicate locks of its reads.</para>
///
/// <para>The data has an exact answer. Order <c>g</c> belongs to customer <c>(g * 7919) % c</c>, where
/// <c>c</c> is 80 % of the customers. 7919 is a prime that does not divide <c>c</c>, and there are more
/// orders than <c>c</c>, so each customer below <c>c</c> has at least one order and no customer at or
/// above <c>c</c> has one. A count that differs from the answer fails the test after the whole matrix
/// has run.</para>
///
/// <para>For each cell the fixture records the time, the rows the statement probe counted, the KV range
/// scan entries by family, the bytes allocated, the peak GC heap, and the <c>EXPLAIN (ANALYZE)</c> plan.
/// A cell that passes the time limit is cancelled and recorded as "did not end". A cell that did not
/// end, or that took more than <see cref="AnalyzeRunLimit"/>, gets the plain <c>EXPLAIN</c>, because
/// <c>EXPLAIN (ANALYZE)</c> runs the statement again. The statement probe counts the rows of the query
/// scanners and the inner rows a semi or anti join reads. The per-row <c>EXISTS</c> executor reads
/// through the table store, and only its range scans show, in the KV scan counts. Point reads of a row
/// by its id show in neither count.</para>
///
/// <para>The query result cache is off, so the second run of a statement does the work again.</para>
///
/// <para>Explicit: it loads up to 1.1 million rows and is run by hand, one scale for each run:</para>
/// <code>
/// CAMUS_BENCH_OUT=/tmp/bench CAMUS_BENCH_CELL_LIMIT_S=330 dotnet test CamusDB.Tests/CamusDB.Tests.csproj \
///   --filter FullyQualifiedName~BenchSubqueryForms.Customers10K_ --logger "console;verbosity=normal"
/// </code>
/// <para><c>CAMUS_BENCH_CELL_LIMIT_S</c> is the time limit of one cell in seconds (default 60).
/// <c>CAMUS_BENCH_OUT</c> is the directory of the Markdown report (default: the test work directory).
/// The console shows one line for each cell.</para>
/// </summary>
[TestFixture]
[Explicit("benchmark: run by hand")]
[NonParallelizable]
public sealed class BenchSubqueryForms : BaseTest
{
    private const int CustomerStride = 7919;

    private const int LoadChunkRows = 2_500;

    private const int LoadChunkAttempts = 5;

    /// <summary>A cell slower than this gets the plain EXPLAIN, because EXPLAIN (ANALYZE) runs the statement again.</summary>
    private static readonly TimeSpan AnalyzeRunLimit = TimeSpan.FromSeconds(10);

    private enum Form { In, NotIn, Exists, NotExists }

    private enum InnerState { NotNull, NullableNoNull, NullableOneNull }

    /// <summary>One transaction kind of the matrix.</summary>
    private sealed record TransactionKind(string Name, bool Snapshot);

    private static readonly TransactionKind[] TransactionKinds =
    [
        new("autocommit-snapshot", Snapshot: true),
        new("serializable-rw", Snapshot: false),
    ];

    private static readonly Form[] Forms = [Form.In, Form.NotIn, Form.Exists, Form.NotExists];

    private sealed class CellResult
    {
        public required string Kind { get; init; }

        public required bool Index { get; init; }

        public required InnerState Inner { get; init; }

        public required Form Form { get; init; }

        public required long Expected { get; init; }

        public long? Count { get; set; }

        public bool Ended { get; set; }

        public string? Error { get; set; }

        public long ElapsedMs { get; set; }

        public long ProbeRowsRead { get; set; }

        public long KvRowEntries { get; set; }

        public long KvIndexEntries { get; set; }

        public long AllocatedBytes { get; set; }

        public long PeakHeapDeltaBytes { get; set; }

        public List<string> Plan { get; } = [];

        public string PlanKind { get; set; } = "";
    }

    /// <summary>
    /// Turns the query result cache off: the matrix runs each statement more than one time, and a
    /// cached answer would measure the cache.
    /// </summary>
    protected override CamusDBOptions ConfigureOptions(CamusDBOptions defaults) =>
        defaults with { QueryResultCacheEnabled = false };

    private static TimeSpan CellLimit()
    {
        string? text = Environment.GetEnvironmentVariable("CAMUS_BENCH_CELL_LIMIT_S");
        return int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out int seconds) && seconds > 0
            ? TimeSpan.FromSeconds(seconds)
            : TimeSpan.FromSeconds(60);
    }

    private static string OutputDirectory()
    {
        string? text = Environment.GetEnvironmentVariable("CAMUS_BENCH_OUT");
        return string.IsNullOrWhiteSpace(text) ? TestContext.CurrentContext.WorkDirectory : text;
    }

    private static string InnerTable(InnerState inner) => inner == InnerState.NotNull ? "orders_nn" : "orders_null";

    private static string Sql(Form form, string orders) => form switch
    {
        Form.In => $"SELECT count(*) AS n FROM customers WHERE id IN (SELECT customer_id FROM {orders})",
        Form.NotIn => $"SELECT count(*) AS n FROM customers WHERE id NOT IN (SELECT customer_id FROM {orders})",
        Form.Exists => $"SELECT count(*) AS n FROM customers cu WHERE EXISTS (SELECT 1 FROM {orders} o WHERE o.customer_id = cu.id)",
        Form.NotExists => $"SELECT count(*) AS n FROM customers cu WHERE NOT EXISTS (SELECT 1 FROM {orders} o WHERE o.customer_id = cu.id)",
        _ => throw new ArgumentOutOfRangeException(nameof(form)),
    };

    /// <summary>
    /// The exact count of a cell. One NULL in the inner column makes <c>NOT IN</c> UNKNOWN for each
    /// customer without a match, and FALSE for each customer with a match, so it returns no row.
    /// The other forms do not see the NULL row.
    /// </summary>
    private static long Expected(Form form, InnerState inner, long customers, long withOrders) => form switch
    {
        Form.In => withOrders,
        Form.NotIn => inner == InnerState.NullableOneNull ? 0 : customers - withOrders,
        Form.Exists => withOrders,
        Form.NotExists => customers - withOrders,
        _ => throw new ArgumentOutOfRangeException(nameof(form)),
    };

    private static async Task Ddl(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            await executor.ExecuteDDLSQL(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    private static async Task NonQuery(CommandExecutor executor, DatabaseDescriptor database, string dbname, string sql)
    {
        KvTransaction tx = await database.Transactions.BeginAsync();
        try
        {
            _ = await executor.ExecuteNonSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null));
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>Runs ANALYZE in a Read Committed transaction, so it takes no lock of its own.</summary>
    private static async Task Analyze(CommandExecutor executor, DatabaseDescriptor database, string dbname, string table)
    {
        KvTransaction tx = await database.Transactions.BeginAsync(CamusIsolationLevel.ReadCommitted);
        try
        {
            (_, IAsyncEnumerable<QueryResultRow> cursor) =
                await executor.ExecuteSQLQuery(new ExecuteSQLTicket(txnState: tx, database: dbname, sql: $"ANALYZE {table}", parameters: null));
            _ = await cursor.ToListAsync();
            await database.Transactions.CommitAsync(tx);
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(tx);
        }
    }

    /// <summary>
    /// Loads the rows in chunks of <see cref="LoadChunkRows"/>, one transaction for each chunk. A chunk
    /// whose commit the coordinator aborts (<see cref="CamusDBErrorCodes.TransactionConflict"/>, for
    /// example when its decision deadline passes on a busy node) committed nothing, so the chunk runs
    /// again, at most <see cref="LoadChunkAttempts"/> times. The load is setup, not a measured cell.
    /// </summary>
    private static async Task LoadSeries(
        CommandExecutor executor, DatabaseDescriptor database, string dbname, int rows, Func<int, int, string> insert)
    {
        for (int low = 0; low < rows; low += LoadChunkRows)
        {
            string sql = insert(low, Math.Min(low + LoadChunkRows, rows) - 1);

            for (int attempt = 1; ; attempt++)
            {
                try
                {
                    await NonQuery(executor, database, dbname, sql);
                    break;
                }
                catch (CamusDBException e) when (e.Code == CamusDBErrorCodes.TransactionConflict && attempt < LoadChunkAttempts)
                {
                    TestContext.Progress.WriteLine($"[subquery-forms] load chunk at {low} aborted, attempt {attempt}: {e.Message}");
                }
            }
        }
    }

    /// <summary>
    /// Samples the GC heap every few milliseconds while a statement runs, and keeps the highest value.
    /// The heap includes garbage that the GC did not collect yet, so the peak is the heap size the
    /// process needed, not the live data alone.
    /// </summary>
    private sealed class HeapSampler : IAsyncDisposable
    {
        private readonly CancellationTokenSource stop = new();

        private readonly Task loop;

        private long peak;

        public HeapSampler()
        {
            peak = GC.GetTotalMemory(forceFullCollection: false);
            loop = Task.Run(SampleAsync);
        }

        public long Peak => Interlocked.Read(ref peak);

        private async Task SampleAsync()
        {
            while (!stop.IsCancellationRequested)
            {
                long now = GC.GetTotalMemory(forceFullCollection: false);
                if (now > Interlocked.Read(ref peak))
                    Interlocked.Exchange(ref peak, now);

                try
                {
                    await Task.Delay(5, stop.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            stop.Cancel();
            await loop.ConfigureAwait(false);
            stop.Dispose();
        }
    }

    private static async Task<KvTransaction> BeginAsync(DatabaseDescriptor database, TransactionKind kind) =>
        kind.Snapshot ? database.Transactions.BeginReadOnly() : await database.Transactions.BeginAsync();

    private static string Text(ColumnValue value) => value.Type switch
    {
        ColumnType.Integer64 => value.LongValue.ToString(CultureInfo.InvariantCulture),
        ColumnType.Float64 => value.FloatValue.ToString("0.###", CultureInfo.InvariantCulture),
        ColumnType.String => value.StrValue ?? "",
        _ => value.ToString(),
    };

    private static string RenderPlanRow(QueryResultRow row) =>
        string.Join(" | ", row.Row
            .Where(pair => pair.Value.Type != ColumnType.Null && !(pair.Value.Type == ColumnType.String && string.IsNullOrEmpty(pair.Value.StrValue)))
            .Select(pair => $"{pair.Key}={Text(pair.Value)}"));

    private async Task<CellResult> RunCell(
        CommandExecutor executor, DatabaseDescriptor database, string dbname,
        TransactionKind kind, bool index, InnerState inner, Form form, long expected, TimeSpan limit)
    {
        CellResult result = new() { Kind = kind.Name, Index = index, Inner = inner, Form = form, Expected = expected };
        string sql = Sql(form, InnerTable(inner));

        // A full collection before the cell, outside the statement, so the heap peak starts from the
        // live data. A forced collection inside the scan can stall the node's background threads.
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true);

        long heapBefore = GC.GetTotalMemory(forceFullCollection: false);
        long allocatedBefore = GC.GetTotalAllocatedBytes(precise: true);

        StatementProbe probe = new();
        KvTransaction tx = await BeginAsync(database, kind);
        using CancellationTokenSource deadline = new(limit);

        await using (HeapSampler sampler = new())
        {
            using KvScanEntryCounter scans = KvScanEntryCounter.Start();
            Stopwatch watch = Stopwatch.StartNew();

            try
            {
                ExecuteSQLTicket ticket = new ExecuteSQLTicket(txnState: tx, database: dbname, sql: sql, parameters: null)
                    .WithProbe(probe)
                    .WithCancellationToken(deadline.Token);

                (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
                List<QueryResultRow> rows = await cursor.ToListAsync(deadline.Token);
                watch.Stop();

                await database.Transactions.CommitAsync(tx);

                result.Ended = true;
                result.Count = rows.Count == 1 ? rows[0].Row["n"].LongValue : -rows.Count;
            }
            catch (Exception) when (deadline.IsCancellationRequested)
            {
                watch.Stop();
                result.Ended = false;
            }
            catch (Exception e)
            {
                watch.Stop();
                result.Ended = true;
                result.Error = e is CamusDBException db ? $"{db.Code}: {db.Message}" : $"{e.GetType().Name}: {e.Message}";
            }
            finally
            {
                await database.Transactions.RollbackIfNotCompletedAsync(tx);
            }

            result.ElapsedMs = watch.ElapsedMilliseconds;
            result.KvRowEntries = scans.Count("row");
            result.KvIndexEntries = scans.Count("index");
            result.AllocatedBytes = GC.GetTotalAllocatedBytes(precise: true) - allocatedBefore;
            result.PeakHeapDeltaBytes = Math.Max(0, sampler.Peak - heapBefore);
        }

        result.ProbeRowsRead = probe.RowsRead;

        // The plan: EXPLAIN (ANALYZE) runs the statement again, so only a cell that ended in less than
        // AnalyzeRunLimit gets it. A slower cell gets the plain EXPLAIN, which does not run it.
        result.PlanKind = result.Ended && result.Error is null && result.ElapsedMs < AnalyzeRunLimit.TotalMilliseconds
            ? "EXPLAIN (ANALYZE)"
            : "EXPLAIN";
        string explain = (result.PlanKind == "EXPLAIN" ? "EXPLAIN " : "EXPLAIN (ANALYZE) ") + sql;

        KvTransaction planTx = await BeginAsync(database, kind);
        using CancellationTokenSource planDeadline = new(limit);
        try
        {
            ExecuteSQLTicket ticket = new ExecuteSQLTicket(txnState: planTx, database: dbname, sql: explain, parameters: null)
                .WithCancellationToken(planDeadline.Token);

            (_, IAsyncEnumerable<QueryResultRow> cursor) = await executor.ExecuteSQLQuery(ticket);
            foreach (QueryResultRow row in await cursor.ToListAsync(planDeadline.Token))
                result.Plan.Add(RenderPlanRow(row));

            await database.Transactions.CommitAsync(planTx);
        }
        catch (Exception) when (planDeadline.IsCancellationRequested)
        {
            result.Plan.Add($"(the plan statement did not end in {limit.TotalSeconds:0} s)");
        }
        catch (Exception e)
        {
            result.Plan.Add($"(the plan statement failed: {e.Message})");
        }
        finally
        {
            await database.Transactions.RollbackIfNotCompletedAsync(planTx);
        }

        return result;
    }

    private static string Line(int customers, int orders, CellResult r)
    {
        string outcome = r.Error is not null ? "error"
            : !r.Ended ? "did-not-end"
            : r.Count == r.Expected ? "ok"
            : "WRONG";

        return string.Create(CultureInfo.InvariantCulture,
            $"[subquery-forms] customers={customers} orders={orders} txn={r.Kind} index={(r.Index ? "yes" : "no")} " +
            $"inner={r.Inner} form={r.Form} outcome={outcome} count={r.Count?.ToString(CultureInfo.InvariantCulture) ?? "-"} " +
            $"expected={r.Expected} elapsed_ms={r.ElapsedMs} probe_rows_read={r.ProbeRowsRead} " +
            $"kv_row_entries={r.KvRowEntries} kv_index_entries={r.KvIndexEntries} " +
            $"alloc_mb={r.AllocatedBytes / 1048576.0:F1} peak_heap_mb={r.PeakHeapDeltaBytes / 1048576.0:F1}");
    }

    /// <summary>The value of one <c>key=value</c> field of a rendered plan row, or null.</summary>
    private static string? Field(string planRow, string key)
    {
        foreach (string part in planRow.Split(" | "))
        {
            if (part.StartsWith(key + "=", StringComparison.Ordinal))
                return part[(key.Length + 1)..];
        }

        return null;
    }

    private static readonly string[] MembershipNodes =
    [
        "hash-semi-join", "index-semi-join", "hash-anti-join", "index-anti-join",
        "hash-null-aware-anti-join", "index-null-aware-anti-join",
        "semi-join", "anti-join", "null-aware-anti-join", "index-in-list", "filter",
    ];

    /// <summary>
    /// The plan node that tests membership: the semi-join or anti-join node with its method (or with no
    /// method, as builds before the method choice name it), the index lookup of a materialized list, or
    /// the filter that holds the subquery.
    /// </summary>
    private static string TopOperator(CellResult r)
    {
        foreach (string node in MembershipNodes)
        {
            string? row = r.Plan.FirstOrDefault(p => Field(p, "node") == node);
            if (row is not null)
                return Field(row, "detail") is { } detail ? $"{node} ({detail})" : node;
        }

        return "";
    }

    /// <summary>The planning time that plan-info reports, or "-".</summary>
    private static string PlanningMs(CellResult r)
    {
        string? info = r.Plan.FirstOrDefault(p => Field(p, "node") == "plan-info");
        string? detail = info is null ? null : Field(info, "detail");
        if (detail is null)
            return "-";

        int at = detail.IndexOf("planning-ms=", StringComparison.Ordinal);
        return at < 0 ? "-" : detail[(at + "planning-ms=".Length)..].Split(',')[0].Trim();
    }

    /// <summary>
    /// The KV row entries that an <c>EXISTS</c> or <c>NOT EXISTS</c> cell without an index reads to
    /// its end, or null for another cell. Each customer scans the orders in key order until the first
    /// match. Customer <c>k</c> below <c>c</c> first matches at the order <c>g</c> with
    /// <c>g * 7919 % c = k</c>, and these positions are a permutation of <c>0 .. c - 1</c>, so the
    /// customers with orders read <c>c (c + 1) / 2</c> rows in total. Each other customer reads every
    /// order, and the NULL row when it is present. The outer scan adds one entry for each customer.
    /// </summary>
    private static long? FullScanRowEntries(CellResult r, long customers, long orders, long withOrders)
    {
        if (r.Index || r.Form is not (Form.Exists or Form.NotExists))
            return null;

        long innerRows = orders + (r.Inner == InnerState.NullableOneNull ? 1 : 0);
        return withOrders * (withOrders + 1) / 2 + (customers - withOrders) * innerRows + customers;
    }

    /// <summary>
    /// For a cell that did not end: the time to read every KV row entry that the cell needs, at the
    /// rate the cell had. Only the per-row scans of <c>EXISTS</c> and <c>NOT EXISTS</c> have an exact
    /// count of entries (see <see cref="FullScanRowEntries"/>).
    /// </summary>
    private static string Projected(CellResult r, long customers, long orders, long withOrders) =>
        r.Ended || r.KvRowEntries == 0 || FullScanRowEntries(r, customers, orders, withOrders) is not { } total
            ? "-"
            : string.Create(CultureInfo.InvariantCulture, $"~{r.ElapsedMs / 1000.0 * total / r.KvRowEntries:N0} s");

    private static void WriteReport(string path, int customers, int orders, TimeSpan limit, IReadOnlyList<CellResult> results)
    {
        StringBuilder text = new();
        text.AppendLine(CultureInfo.InvariantCulture, $"# Subquery forms: {customers:N0} customers, {orders:N0} orders");
        text.AppendLine();
        text.AppendLine(CultureInfo.InvariantCulture, $"Time limit of one cell: {limit.TotalSeconds:0} s. Engine: in-process, in-memory Kahuna node, one partition, query result cache off.");
        text.AppendLine();
        text.AppendLine("`ms` is the time of the whole statement, planning included. `planning ms` comes from the plan-info row of the plan statement. " +
            "`projected` is, for an EXISTS or NOT EXISTS cell without an index that did not end, the time to read every KV row entry it needs at the rate it had.");
        text.AppendLine();
        text.AppendLine("| txn | index | inner | form | outcome | count | ms | projected | planning ms | probe rows | kv row entries | kv index entries | alloc MB | peak heap MB | membership node |");
        text.AppendLine("|---|---|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|");

        foreach (CellResult r in results)
        {
            string outcome = r.Error is not null ? "error"
                : !r.Ended ? "did not end"
                : r.Count == r.Expected ? "ok"
                : $"WRONG (expected {r.Expected})";

            text.AppendLine(CultureInfo.InvariantCulture,
                $"| {r.Kind} | {(r.Index ? "yes" : "no")} | {r.Inner} | {r.Form} | {outcome} | {r.Count?.ToString(CultureInfo.InvariantCulture) ?? "-"} | " +
                $"{(r.Ended ? r.ElapsedMs.ToString(CultureInfo.InvariantCulture) : "> " + r.ElapsedMs.ToString(CultureInfo.InvariantCulture))} | " +
                $"{Projected(r, customers, orders, customers * 8 / 10)} | {PlanningMs(r)} | " +
                $"{r.ProbeRowsRead} | {r.KvRowEntries} | {r.KvIndexEntries} | {r.AllocatedBytes / 1048576.0:F1} | {r.PeakHeapDeltaBytes / 1048576.0:F1} | " +
                $"{TopOperator(r).Replace("|", "\\|", StringComparison.Ordinal)} |");
        }

        text.AppendLine();
        text.AppendLine("## Plans");

        foreach (CellResult r in results)
        {
            text.AppendLine();
            text.AppendLine(CultureInfo.InvariantCulture, $"### {r.Kind}, index={(r.Index ? "yes" : "no")}, {r.Inner}, {r.Form} ({r.PlanKind})");
            if (r.Error is not null)
                text.AppendLine(CultureInfo.InvariantCulture, $"Error: {r.Error}");
            text.AppendLine();
            text.AppendLine("```");
            foreach (string row in r.Plan)
                text.AppendLine(row);
            text.AppendLine("```");
        }

        File.WriteAllText(path, text.ToString());
    }

    // One method for each scale, so that a name filter selects one scale. The NUnit adapter cannot
    // parse a filter that holds the parenthesis of a test-case name.

    [Test]
    public Task Customers1K_Orders5K() => MeasureSubqueryForms(1_000, 5_000);

    [Test]
    public Task Customers10K_Orders50K() => MeasureSubqueryForms(10_000, 50_000);

    [Test]
    public Task Customers100K_Orders500K() => MeasureSubqueryForms(100_000, 500_000);

    private async Task MeasureSubqueryForms(int customers, int orders)
    {
        TimeSpan limit = CellLimit();
        int withOrders = customers * 8 / 10;
        Assert.That(orders, Is.GreaterThanOrEqualTo(withOrders), "each customer below the cut needs an order");

        (string dbname, DatabaseDescriptor database, CommandExecutor executor) = await CreateDatabase();

        Stopwatch load = Stopwatch.StartNew();

        await Ddl(executor, database, dbname, "CREATE TABLE customers (id int64 PRIMARY KEY, name string(32))");
        await Ddl(executor, database, dbname, "CREATE TABLE orders_nn (id int64 PRIMARY KEY, customer_id int64 NOT NULL, amount int64)");
        await Ddl(executor, database, dbname, "CREATE TABLE orders_null (id int64 PRIMARY KEY, customer_id int64, amount int64)");

        await LoadSeries(executor, database, dbname, customers, (low, high) =>
            $"INSERT INTO customers (id, name) SELECT g, 'customer' FROM generate_series({low}, {high}) g");

        foreach (string table in new[] { "orders_nn", "orders_null" })
        {
            await LoadSeries(executor, database, dbname, orders, (low, high) =>
                $"INSERT INTO {table} (id, customer_id, amount) " +
                $"SELECT g, (g * {CustomerStride}) % {withOrders}, g % 1000 FROM generate_series({low}, {high}) g");
        }

        foreach (string table in new[] { "customers", "orders_nn", "orders_null" })
            await Analyze(executor, database, dbname, table);

        load.Stop();
        TestContext.Progress.WriteLine($"[subquery-forms] customers={customers} orders={orders} load_ms={load.ElapsedMilliseconds}");

        List<CellResult> results = [];

        async Task RunPhase(bool index)
        {
            foreach (InnerState inner in new[] { InnerState.NotNull, InnerState.NullableNoNull, InnerState.NullableOneNull })
            {
                if (inner == InnerState.NullableOneNull)
                    await NonQuery(executor, database, dbname, $"INSERT INTO orders_null (id, customer_id, amount) VALUES ({orders}, NULL, 0)");

                foreach (Form form in Forms)
                {
                    foreach (TransactionKind kind in TransactionKinds)
                    {
                        CellResult r = await RunCell(executor, database, dbname, kind, index, inner, form,
                            Expected(form, inner, customers, withOrders), limit);

                        results.Add(r);
                        TestContext.Progress.WriteLine(Line(customers, orders, r) + " plan=" + TopOperator(r));
                    }
                }

                if (inner == InnerState.NullableOneNull)
                    await NonQuery(executor, database, dbname, $"DELETE FROM orders_null WHERE id = {orders}");
            }
        }

        await RunPhase(index: false);

        await Ddl(executor, database, dbname, "CREATE INDEX orders_nn_customer ON orders_nn (customer_id)");
        await Ddl(executor, database, dbname, "CREATE INDEX orders_null_customer ON orders_null (customer_id)");
        await Analyze(executor, database, dbname, "orders_nn");
        await Analyze(executor, database, dbname, "orders_null");

        await RunPhase(index: true);

        string path = Path.Combine(OutputDirectory(), $"subquery-forms-{customers}-{orders}.md");
        WriteReport(path, customers, orders, limit, results);
        TestContext.Progress.WriteLine($"[subquery-forms] report={path}");

        List<string> wrong = results
            .Where(r => r.Error is not null || (r.Ended && r.Count != r.Expected))
            .Select(r => Line(customers, orders, r) + (r.Error is null ? "" : " error=" + r.Error))
            .ToList();

        Assert.That(wrong, Is.Empty, "cells with a wrong count or an error:\n" + string.Join("\n", wrong));
    }
}
