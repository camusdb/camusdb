
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Threading.Channels;
using CamusDB.Core.Cache;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Util.ObjectIds;
using Kommander.Time;
using Microsoft.Extensions.Logging;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

internal sealed class QueryScanner
{
    private readonly ILogger<ICamusDB> logger;

    /// <summary>
    /// Node-to-node fragment channel; null in standalone mode or until the host wires one.
    /// When present, gather spans whose leader is another node and whose residual filter is
    /// shippable execute remotely (filter runs at the data); everything else scans locally.
    /// </summary>
    private readonly IQueryFragmentTransport? fragmentTransport;

    /// <summary>Coordinator-side distributed counters; null only in tests that build the scanner bare.</summary>
    private readonly DistributedQueryMetrics? distributedMetrics;

    public QueryScanner(ILogger<ICamusDB> logger, IQueryFragmentTransport? fragmentTransport = null, DistributedQueryMetrics? distributedMetrics = null)
    {
        this.logger = logger;
        this.fragmentTransport = fragmentTransport;
        this.distributedMetrics = distributedMetrics;
    }

    /// <summary>
    /// Decides whether a scan should decode rows with the borrowed (zero-copy <see cref="RowView"/>)
    /// backing. Benchmarks show borrowed decode is a broad win for scans that reject or project
    /// (−28% to −78% allocations, up to 2.7× faster), driven hardest by the byte-native string-equality
    /// filter path — but it is enabled only when <b>both</b> hold: a residual filter exists (an unfiltered
    /// <c>SELECT *</c> reads every cell and regresses slightly, so it stays eager), and no downstream
    /// operator <b>retains</b> rows across scan iterations. A borrowed row holds its <i>full</i> KV bytes
    /// for its lifetime, so retaining it (ORDER BY / GROUP BY / DISTINCT / semi-join) would hold more live
    /// memory than the projected-only slot path; those shapes keep the existing decode. The global
    /// <see cref="CamusDBOptions.BorrowedDecode"/> override still forces it on everywhere for A/B runs.
    /// <para>
    /// The DML locate buffers (DELETE and UPDATE) are deliberately absent from the retaining-step
    /// list: they buffer row-id-only records — the mutation phase locks every row, reads it again and
    /// evaluates the SET expressions against that read — so a borrowed row never outlives the locate
    /// scan there, and the reject-side win of borrowed decode is kept for DML scans.
    /// </para>
    /// </summary>
    internal static bool ShouldUseBorrowedDecode(QueryPlan plan)
    {
        switch (plan.Database.Options.BorrowedDecode)
        {
            case BorrowedDecodePolicy.ForceBorrowed:
                return true;
            case BorrowedDecodePolicy.ForceEager:
                return false;
        }

        // Adaptive: only the strict-win, memory-safe case — a residual filter, and no downstream operator
        // that retains rows across scan iterations (a borrowed row holds its full KV bytes for its life).
        if (plan.ExecutionFilter is null)
            return false;

        foreach (QueryPlanStep step in plan.Steps)
        {
            if (step.Type is QueryPlanStepType.SortBy
                          or QueryPlanStepType.Aggregate
                          or QueryPlanStepType.Distinct
                          or QueryPlanStepType.SemiJoinProbe)
                return false;
        }

        return true;
    }

    internal async IAsyncEnumerable<QueryResultRow> ScanUsingTableIndex(
        QueryPlan plan,
        QueryFilterer queryFilterer
    )
    {
        TableDescriptor table = plan.Table;
        HLCTimestamp txId = plan.Ticket.TxnState.TransactionId;
        int visibilityVersion = plan.TableSchemaVersion;
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        QueryDependencyCollector? deps = plan.DepCollector;

        // The client's disconnect signal, carried on the ticket rather than on this iterator's
        // enumerator, because the intermediate stages between here and the transport do not all
        // forward an enumerator token.
        CancellationToken cancellationToken = plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        // Acquire a phantom-protection range lock on the row key space before the scan.
        // Shared for SELECT; Exclusive for UPDATE/DELETE (blocks concurrent readers from
        // seeing the range while the mutation is in flight). Same-tx re-acquisition is
        // idempotent. Read-only transactions skip this. The wait is interruptible: a lock held by a
        // long-running writer, and the storage read below, are where a cancelled query blocks.
        await table.Store.AcquireRowRangeLockAsync(plan.Ticket.TxnState,
            exclusive: plan.Ticket.ExclusivePredicateLocks, cancellationToken: cancellationToken).ConfigureAwait(false);

        // Full table scan: the entire row-bucket range is a dependency (catches phantom inserts).
        deps?.RecordRange(table.Store.RowKeySpace);
        deps?.RecordRange(table.Store.LargeValueKeySpace);
        deps?.RecordSchema(table.Id, table.Schema.Version, table.Schema.ContentsGeneration);

        // One RowLayout per stored schema version. Most scans touch only one version so this
        // holds one entry; mixed-version scans hold a handful. The layout is identical for all
        // rows at the same stored version (requiredColumns and visibilityVersion are constant
        // for the life of a scan), so building it once and reusing it is safe.
        // Slot-backed decode is the default (the response sinks serialize straight from ValueSlots, so
        // even an unfiltered SELECT * no longer materializes ColumnValues — see
        // CamusDBOptions.SlotBackedDecode). With the flag off (eager A/B baseline), a scan with a
        // residual filter still opts in adaptively: a rejected row decodes to slots but never
        // materializes its projection cells.
        RowEncoder.RowDecodeState decodeState =
            new()
            {
                SlotBackedDecode = plan.Database.Options.SlotBackedDecode || plan.ExecutionFilter is not null,
                BorrowedDecode = ShouldUseBorrowedDecode(plan),
            };

        // Focused scan instrumentation: a full primary-table scan is the "storage-heavy read" shape.
        // Counters track rows scanned vs returned; the span+duration isolate storage read time from the
        // downstream CPU stages. Recorded on completion of the iterator (including early break) via finally.
        using System.Diagnostics.Activity? storageSpan =
            Diagnostics.ServerDiagnostics.StartSpan(Diagnostics.ServerDiagnostics.Spans.StorageRead);
        storageSpan?.SetTag("scan", Diagnostics.ServerDiagnostics.Tags.Scan.Full);
        long scanStart = System.Diagnostics.Stopwatch.GetTimestamp();
        long rowsScanned = 0, rowsReturned = 0;

        int parallelism = plan.Database.Options.MaxQueryParallelism;

        try
        {
            if (DeferredLargeValueSurvivalColumns(plan, table) is { } survivalColumns)
            {
                // A large value only the projection reads is fetched for the rows the filter keeps,
                // not for every scanned row (see DeferredLargeValueSurvivalColumns).
                RowEncoder.RowDecodeState survivalDecode = new() { SlotBackedDecode = true, BorrowedDecode = false };
                LargeValueFetch? projectionFetch = LargeValueFetch.Columns(table.Schema, plan.ScanRequiredColumns);
                List<ObjectIdValue> windowIds = new(DeferredWindowInitial);
                List<ReadOnlyMemory<byte>?> windowRows = new(DeferredWindowInitial);
                int window = DeferredWindowInitial;
                long budget = plan.Database.Options.LargeValueResolveBatchBytes;
                long windowBytes = 0;

                await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
                    plan.Ticket.TxnState, maxRows: plan.ScanRowLimit, cancellationToken: cancellationToken,
                    largeValues: LargeValueFetch.Columns(table.Schema, survivalColumns)))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    statementDeadline?.ThrowIfExpired();

                    if (data.Length == 0)
                        continue;

                    rowsScanned++;
                    if (scanStats is not null)
                        scanStats.KvScanEntries++;

                    deps?.RecordPoint(table.Store.RowPointKey(rowId));

                    // Decode only the columns the filter reads: the projection-only cells may still
                    // be pointers, and a decoder that read one would throw.
                    QueryRow survivalRow = await RowEncoder.DecodeToQueryRowAsync(
                        table.Schema, txId, rowId, data, plan.Database.Options,
                        survivalColumns, visibilityVersion, survivalDecode).ConfigureAwait(false);

                    probe?.AddRowRead();
                    if (scanStats is not null)
                        scanStats.RowsRead++;

                    if (!await queryFilterer.MeetPlanFilterAsync(plan, survivalRow).ConfigureAwait(false))
                        continue;

                    // Survivors wait in a window so their deferred values cost one fetch; the window
                    // keeps scan order, and it doubles like the scan's own window, so a LIMIT that
                    // stops early holds few extra rows. Like the scan's window it also closes before a
                    // row that would take the values it will expand past LargeValueResolveBatchBytes.
                    long rowBytes = RowStorageForms.MarkedRawBytes(data.Span);

                    if (budget > 0 && windowIds.Count > 0 && windowBytes + rowBytes > budget)
                    {
                        await foreach (QueryResultRow row in DecodeDeferredWindowAsync(plan, table, queryFilterer, windowIds, windowRows, projectionFetch, decodeState, cancellationToken).ConfigureAwait(false))
                        {
                            rowsReturned++;
                            yield return row;
                        }

                        windowBytes = 0;
                    }

                    windowIds.Add(rowId);
                    windowRows.Add(data);
                    windowBytes += rowBytes;

                    if (windowIds.Count < window)
                        continue;

                    window = Math.Min(window * 2, DeferredWindowMax);
                    windowBytes = 0;

                    await foreach (QueryResultRow row in DecodeDeferredWindowAsync(plan, table, queryFilterer, windowIds, windowRows, projectionFetch, decodeState, cancellationToken).ConfigureAwait(false))
                    {
                        rowsReturned++;
                        yield return row;
                    }
                }

                await foreach (QueryResultRow row in DecodeDeferredWindowAsync(plan, table, queryFilterer, windowIds, windowRows, projectionFetch, decodeState, cancellationToken).ConfigureAwait(false))
                {
                    rowsReturned++;
                    yield return row;
                }

                yield break;
            }

            if (parallelism > 1)
            {
                // Parallel decode pipeline: one producer streams the scan (identical fetch to the
                // sequential path below), fixed-size chunks decode concurrently, and chunks are
                // consumed in dispatch order — so rows arrive here in exactly the sequential
                // scan's order. Filtering and all bookkeeping stay on this single consumer
                // thread: expression evaluation and the dependency collector are not thread-safe.
                await foreach ((ObjectIdValue rowId, QueryRow queryRow) in ScanAndDecodeInParallel(plan, parallelism).ConfigureAwait(false))
                {
                    // A KV read served from an already-fetched batch never observes the token, so
                    // the loop checks for itself. Without this the scan stops per batch, not per row.
                    cancellationToken.ThrowIfCancellationRequested();
                    statementDeadline?.ThrowIfExpired();

                    rowsScanned++;
                    probe?.AddRowRead();
                    if (scanStats is not null)
                    {
                        scanStats.KvScanEntries++;
                        scanStats.RowsRead++;
                    }

                    // Record the point dep for every fetched row — catches updates to non-indexed columns.
                    deps?.RecordPoint(table.Store.RowPointKey(rowId));

                    if (await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                    {
                        rowsReturned++;
                        yield return new QueryResultRow(rowId, queryRow);
                    }
                }

                yield break;
            }

            // Read-set folding follows the transaction (KvTransaction.FoldReads), not the plan shape:
            // an optimistic transaction folds this scan's rows so its commit validates them, exactly
            // as a point read would — isolation must not depend on which plan answered the predicate.
            // Only the cells the decode below reads are resolved: a large column the query does not
            // name is never fetched. ScanRequiredColumns == null means every column, and so every cell.
            await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
                plan.Ticket.TxnState, maxRows: plan.ScanRowLimit, cancellationToken: cancellationToken,
                largeValues: LargeValueFetch.Columns(table.Schema, plan.ScanRequiredColumns)))
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                if (data.Length == 0)
                    continue;

                rowsScanned++;
                if (scanStats is not null)
                    scanStats.KvScanEntries++;

                // Record the point dep for every fetched row — catches updates to non-indexed columns.
                deps?.RecordPoint(table.Store.RowPointKey(rowId));

                QueryRow queryRow = await RowEncoder.DecodeToQueryRowAsync(
                    table.Schema,
                    txId,
                    rowId,
                    data,
            plan.Database.Options,
                    plan.ScanRequiredColumns,
                    visibilityVersion,
                    decodeState).ConfigureAwait(false);

                probe?.AddRowRead();
                if (scanStats is not null)
                    scanStats.RowsRead++;

                if (await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                {
                    rowsReturned++;
                    yield return new QueryResultRow(rowId, queryRow);
                }
            }
        }
        finally
        {
            Diagnostics.ServerDiagnostics.RecordScanDuration(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full,
                System.Diagnostics.Stopwatch.GetElapsedTime(scanStart).TotalMilliseconds);
            Diagnostics.ServerDiagnostics.RecordQueryRows(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full, Diagnostics.ServerDiagnostics.Tags.Stage.Scanned, rowsScanned);
            Diagnostics.ServerDiagnostics.RecordQueryRows(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full, Diagnostics.ServerDiagnostics.Tags.Stage.Returned, rowsReturned);
        }
    }

    /// <summary>First window of filter survivors whose deferred large values are fetched together.</summary>
    private const int DeferredWindowInitial = 16;

    /// <summary>Largest survivor window: one Kahuna scan page, as for the scan's own large-value window.</summary>
    private const int DeferredWindowMax = KvStoreConstants.DefaultPageSize;

    /// <summary>
    /// The columns a full scan must resolve before its residual filter, when the scan can fetch the
    /// other large values for the surviving rows only; null when it cannot, and the scan resolves every
    /// required cell up front as before.
    ///
    /// <para><b>Why.</b> A <c>string</c>, <c>bytes</c> or array cell can be stored out of line (a pointer
    /// to its own KV key). The scan fetches those values in windows before it decodes, so for
    /// <c>SELECT payload FROM events WHERE score &gt; ?</c> a row the filter rejects still fetched its
    /// payload. With deferral the scan fetches only what the filter reads, filters, and then fetches the
    /// rest for the survivors.</para>
    ///
    /// <para><b>When.</b> Every condition is required:</para>
    /// <list type="bullet">
    ///   <item>There is a residual filter; without one every row survives and nothing is saved.</item>
    ///   <item>The row a survivor returns must be the row its filter decision was made on. At a fixed
    ///   snapshot both fetches see one version (a value that does not match its row is a corruption
    ///   error). Under read committed the second fetch can find the row changed and re-read it
    ///   (<c>KvLargeValueReader</c>), so the filter runs again on the final row there, and a row that
    ///   no longer passes is dropped; read committed lets each read see any committed version, and
    ///   this way the version returned is the version filtered.</item>
    ///   <item>The filter has no subquery and no volatile call, and every identifier in it is a column
    ///   of the table, so the first pass resolves every cell the filter can read, and a second run of
    ///   the filter gives the same answer.</item>
    ///   <item>Some column the query needs, outside the filter, can be stored out of line.</item>
    /// </list>
    /// </summary>
    internal static IReadOnlySet<string>? DeferredLargeValueSurvivalColumns(QueryPlan plan, TableDescriptor table)
    {
        if (plan.ExecutionFilter is not { } filter)
            return null;

        // Without a fixed snapshot the filter can run twice on a survivor; a volatile call could then
        // give two answers for one row.
        if (Functions.ScalarFunctionEvaluator.ContainsVolatileFunction(filter))
            return null;

        if (!TryCollectFilterColumns(filter, out List<string>? identifiers))
            return null;

        List<TableColumnSchema> columns = table.Schema.Columns ?? [];
        HashSet<string> survival = new(StringComparer.Ordinal);

        foreach (string identifier in identifiers)
        {
            int dot = identifier.LastIndexOf('.');
            string bare = dot >= 0 && dot < identifier.Length - 1 ? identifier[(dot + 1)..] : identifier;

            TableColumnSchema? column = columns.Find(c => string.Equals(c.Name, bare, StringComparison.OrdinalIgnoreCase));
            if (column is null)
                return null;

            survival.Add(column.Name);
        }

        foreach (TableColumnSchema column in columns)
        {
            if (TableColumnSchema.SupportsStorageStrategy(column.Type)
                && !survival.Contains(column.Name)
                && (plan.ScanRequiredColumns is null || plan.ScanRequiredColumns.Contains(column.Name)))
                return survival;
        }

        return null;
    }

    /// <summary>
    /// Every identifier <paramref name="filter"/> references, walked iteratively (a long expression
    /// is deep). A function name and a cast target type are identifiers in the tree but not column
    /// references, so they are skipped. Returns false when the filter has a subquery: its identifiers
    /// may name outer columns this walk cannot see.
    /// </summary>
    private static bool TryCollectFilterColumns(NodeAst filter, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out List<string>? identifiers)
    {
        identifiers = [];
        Stack<NodeAst> pending = new();
        pending.Push(filter);

        while (pending.Count > 0)
        {
            NodeAst node = pending.Pop();

            switch (node.nodeType)
            {
                case NodeType.Identifier:
                    if (node.yytext is { } text)
                        identifiers.Add(text);
                    continue;

                case NodeType.ExprScalarSubquery:
                case NodeType.ExprExistsSubquery:
                case NodeType.ExprExistsCorrelated:
                case NodeType.ExprInSubquery:
                case NodeType.ExprNotInSubquery:
                case NodeType.Select:
                    identifiers = null;
                    return false;

                case NodeType.ExprFuncCall:
                    // leftAst is the function name.
                    PushChildren(node, pending, skipLeft: true);
                    continue;

                case NodeType.ExprCast:
                    // rightAst is the target type, which can be an identifier.
                    if (node.leftAst is not null)
                        pending.Push(node.leftAst);
                    continue;

                default:
                    PushChildren(node, pending, skipLeft: false);
                    continue;
            }
        }

        return true;

        static void PushChildren(NodeAst node, Stack<NodeAst> pending, bool skipLeft)
        {
            if (!skipLeft && node.leftAst is not null) pending.Push(node.leftAst);
            if (node.rightAst is not null) pending.Push(node.rightAst);
            if (node.extendedOne is not null) pending.Push(node.extendedOne);
            if (node.extendedTwo is not null) pending.Push(node.extendedTwo);
            if (node.extendedThree is not null) pending.Push(node.extendedThree);
            if (node.extendedFour is not null) pending.Push(node.extendedFour);
            if (node.extendedFive is not null) pending.Push(node.extendedFive);
            if (node.extendedSix is not null) pending.Push(node.extendedSix);
            if (node.extendedSeven is not null) pending.Push(node.extendedSeven);
        }
    }

    /// <summary>
    /// Fetches the deferred large values of a window of filter survivors in one call, decodes each
    /// row with every column the query needs, and yields them in window order; then empties the
    /// window. Without a fixed snapshot the fetch may have re-read a changed row, so the filter runs
    /// again on the decoded row and a row that no longer passes is not returned (see
    /// <see cref="DeferredLargeValueSurvivalColumns"/>).
    /// </summary>
    private static async IAsyncEnumerable<QueryResultRow> DecodeDeferredWindowAsync(
        QueryPlan plan,
        TableDescriptor table,
        QueryFilterer queryFilterer,
        List<ObjectIdValue> windowIds,
        List<ReadOnlyMemory<byte>?> windowRows,
        LargeValueFetch? projectionFetch,
        RowEncoder.RowDecodeState decodeState,
        [System.Runtime.CompilerServices.EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (windowIds.Count == 0)
            yield break;

        ReadOnlyMemory<byte>?[] resolved = [.. windowRows];
        ObjectIdValue[] ids = [.. windowIds];
        windowIds.Clear();
        windowRows.Clear();

        await table.Store.ResolveLargeValuesAsync(plan.Ticket.TxnState, ids, resolved, projectionFetch, cancellationToken).ConfigureAwait(false);

        bool refilter = plan.Ticket.TxnState.ReadTimestamp.IsNull();

        for (int i = 0; i < ids.Length; i++)
        {
            if (resolved[i] is not { } data)
                continue;

            QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                table.Schema, plan.Ticket.TxnState.TransactionId, ids[i], data, plan.Database.Options,
                plan.ScanRequiredColumns, plan.TableSchemaVersion, decodeState).ConfigureAwait(false);

            if (refilter && !await queryFilterer.MeetPlanFilterAsync(plan, row).ConfigureAwait(false))
                continue;

            yield return new QueryResultRow(ids[i], row);
        }
    }

    /// <summary>
    /// Rows per decode chunk in the parallel scan pipeline. Large enough to amortize task
    /// dispatch and per-chunk decode-plan construction, small enough that read-ahead memory
    /// (at most ~3× parallelism chunks in flight) stays modest.
    /// </summary>
    private const int ParallelDecodeChunkSize = 64;

    /// <summary>
    /// Fetch-and-decode pipeline for a full primary-row scan when
    /// <see cref="CamusDBOptions.MaxQueryParallelism"/> &gt; 1. One producer enumerates
    /// <c>ScanRows</c> exactly like the sequential path (single transaction use, identical
    /// bounds and row limit), groups rows into chunks, and dispatches each chunk to the thread
    /// pool for decoding; the consumer awaits chunk tasks in dispatch order, so the emitted row
    /// order is byte-identical to the sequential scan for every plan shape. Parallelism is
    /// capped by a semaphore; the bounded channel caps read-ahead so a stalled consumer stalls
    /// the producer instead of buffering the table.
    ///
    /// Two deliberate constraints: each chunk decodes with its own
    /// <see cref="RowEncoder.RowDecodeState"/> (the per-scan decode-plan cache is not
    /// thread-safe), and borrowed (KV-byte-pinning) decode is never used because rows outlive
    /// the scan iteration inside chunk buffers — the same reason retaining operators disable it
    /// in <see cref="ShouldUseBorrowedDecode"/>. Residual-filter evaluation stays on the
    /// consumer thread; expression evaluation is not thread-safe.
    /// </summary>
    private static async IAsyncEnumerable<(ObjectIdValue rowId, QueryRow row)> ScanAndDecodeInParallel(
        QueryPlan plan,
        int parallelism)
    {
        TableDescriptor table = plan.Table;
        HLCTimestamp txId = plan.Ticket.TxnState.TransactionId;
        int visibilityVersion = plan.TableSchemaVersion;
        CamusDBOptions options = plan.Database.Options;
        IReadOnlySet<string>? requiredColumns = plan.ScanRequiredColumns;
        bool slotBackedDecode = options.SlotBackedDecode || plan.ExecutionFilter is not null;

        // Linked, not standalone: the finally below cancels this source to stop straggler decode
        // tasks on an early break, and the link adds the client's disconnect as a second reason to
        // stop. Both reach the producer's scan through the one token.
        using CancellationTokenSource cts =
            CancellationTokenSource.CreateLinkedTokenSource(plan.Ticket.CancellationToken);

        // Deliberately not disposed with `using`: a straggler decode task releases its slot in
        // a finally that can run after this iterator has exited on an early break.
        SemaphoreSlim decodeSlots = new(parallelism, parallelism);

        // In-order queue of chunk decode tasks. Order of insertion is scan order, and the
        // consumer awaits strictly in that order — this is what preserves sequential output
        // order without a reorder buffer.
        Channel<Task<(ObjectIdValue rowId, QueryRow row)[]>> chunks =
            Channel.CreateBounded<Task<(ObjectIdValue rowId, QueryRow row)[]>>(
                new BoundedChannelOptions(parallelism * 2) { SingleReader = true, SingleWriter = true });

        Task producer = ProduceAsync();

        try
        {
            await foreach (Task<(ObjectIdValue rowId, QueryRow row)[]> chunkTask in
                chunks.Reader.ReadAllAsync(plan.Ticket.CancellationToken).ConfigureAwait(false))
            {
                (ObjectIdValue rowId, QueryRow row)[] decoded = await chunkTask.ConfigureAwait(false);

                foreach ((ObjectIdValue rowId, QueryRow row) item in decoded)
                    yield return item;
            }

            // The channel completing with an exception already rethrows above; this await
            // surfaces a producer fault that raced channel completion.
            await producer.ConfigureAwait(false);
        }
        finally
        {
            cts.Cancel();

            // Early exit: observe abandoned chunk tasks so a decode fault after the consumer
            // stopped never surfaces as an unobserved task exception.
            while (chunks.Reader.TryRead(out Task<(ObjectIdValue rowId, QueryRow row)[]>? pending))
                _ = pending.ContinueWith(static t => _ = t.Exception, TaskScheduler.Default);

            try
            {
                await producer.ConfigureAwait(false);
            }
            catch
            {
                // The consumer is exiting; the fault (if any) was already thrown from the
                // channel read or is being discarded with the abandoned scan.
            }
        }

        async Task ProduceAsync()
        {
            try
            {
                List<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> chunk = new(ParallelDecodeChunkSize);

                await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
                    plan.Ticket.TxnState, maxRows: plan.ScanRowLimit, cancellationToken: cts.Token,
                    largeValues: LargeValueFetch.Columns(table.Schema, requiredColumns)).ConfigureAwait(false))
                {
                    if (data.Length == 0)
                        continue;

                    chunk.Add((rowId, data));

                    if (chunk.Count >= ParallelDecodeChunkSize)
                    {
                        await DispatchAsync(chunk).ConfigureAwait(false);
                        chunk = new(ParallelDecodeChunkSize);
                    }
                }

                if (chunk.Count > 0)
                    await DispatchAsync(chunk).ConfigureAwait(false);

                chunks.Writer.Complete();
            }
            catch (OperationCanceledException)
            {
                chunks.Writer.TryComplete();
            }
            catch (Exception ex)
            {
                chunks.Writer.TryComplete(ex);
            }
        }

        async Task DispatchAsync(List<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> chunk)
        {
            // The slot is released by the decode task itself, so at most `parallelism` chunks
            // decode concurrently while the producer keeps fetching the next page.
            await decodeSlots.WaitAsync(cts.Token).ConfigureAwait(false);

            // No cancellation token on purpose: once dispatched, the task always runs and always
            // releases its slot; cancellation is handled by the producer stopping dispatch.
            Task<(ObjectIdValue rowId, QueryRow row)[]> task = Task.Run(() => DecodeChunkAsync(chunk));

            await chunks.Writer.WriteAsync(task, cts.Token).ConfigureAwait(false);
        }

        async Task<(ObjectIdValue rowId, QueryRow row)[]> DecodeChunkAsync(
            List<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> chunk)
        {
            try
            {
                RowEncoder.RowDecodeState decodeState = new()
                {
                    SlotBackedDecode = slotBackedDecode,
                    BorrowedDecode = false,
                };

                var decoded = new (ObjectIdValue rowId, QueryRow row)[chunk.Count];

                for (int i = 0; i < chunk.Count; i++)
                {
                    (ObjectIdValue rowId, ReadOnlyMemory<byte> data) = chunk[i];

                    QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                        table.Schema,
                        txId,
                        rowId,
                        data,
                        options,
                        requiredColumns,
                        visibilityVersion,
                        decodeState).ConfigureAwait(false);

                    decoded[i] = (rowId, row);
                }

                return decoded;
            }
            finally
            {
                decodeSlots.Release();
            }
        }
    }

    /// <summary>Rows buffered per span channel before its fetch worker stalls (backpressure).</summary>
    private const int GatherSpanChannelCapacity = 256;

    /// <summary>
    /// Span-fragmented full primary-row scan for a plan whose scan leaf sits under a
    /// <see cref="GatherNode"/>: one fetch-and-decode worker per placement span, each bounded
    /// to its span's row-id range, drained strictly in span order. Because the spans partition
    /// the keyspace contiguously and ascending, the concatenated stream is byte-identical to
    /// the sequential unbounded scan; later spans fetch and decode while earlier spans are
    /// being consumed. A remote leader can evaluate a shippable residual filter and send only
    /// survivors; unfiltered or ineligible spans use Kahuna locator routing.
    ///
    /// The phantom-protection range lock covers the whole row keyspace and is acquired once
    /// here, before any worker starts. Local filtering, stats, and dependency bookkeeping stay
    /// on the consumer thread (they are not thread-safe); a remotely filtered row is marked so
    /// its filter is not re-evaluated. Workers never use borrowed decode because rows cross
    /// channels and outlive the scan iteration.
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanTableSpansGather(
        QueryPlan plan,
        QueryFilterer queryFilterer,
        GatherNode gather)
    {
        TableDescriptor table = plan.Table;
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        QueryDependencyCollector? deps = plan.DepCollector;
        CancellationToken cancellationToken = plan.Ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        await table.Store.AcquireRowRangeLockAsync(plan.Ticket.TxnState,
            exclusive: plan.Ticket.ExclusivePredicateLocks, cancellationToken: cancellationToken).ConfigureAwait(false);

        deps?.RecordRange(table.Store.RowKeySpace);
        deps?.RecordRange(table.Store.LargeValueKeySpace);
        deps?.RecordSchema(table.Id, table.Schema.Version, table.Schema.ContentsGeneration);

        using System.Diagnostics.Activity? storageSpan =
            Diagnostics.ServerDiagnostics.StartSpan(Diagnostics.ServerDiagnostics.Spans.StorageRead);
        storageSpan?.SetTag("scan", Diagnostics.ServerDiagnostics.Tags.Scan.Full);
        storageSpan?.SetTag("gather_spans", gather.Placement.Spans.Count);
        long scanStart = System.Diagnostics.Stopwatch.GetTimestamp();
        long rowsScanned = 0, rowsReturned = 0;

        try
        {
            await foreach ((ObjectIdValue rowId, QueryRow queryRow, bool preFiltered) in GatherSpansAsync(plan, gather).ConfigureAwait(false))
            {
                // Rows arrive from worker channels, so a cancel that stops the workers still
                // leaves buffered rows here. Check per row, not per channel read.
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                rowsScanned++;
                probe?.AddRowRead();
                if (scanStats is not null)
                {
                    scanStats.KvScanEntries++;
                    scanStats.RowsRead++;
                }

                deps?.RecordPoint(table.Store.RowPointKey(rowId));

                // A remotely executed span already applied the residual filter at the data;
                // re-evaluating would double-run the predicate (wrong for anything stateful
                // and wasted work for everything else).
                if (preFiltered || await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                {
                    rowsReturned++;
                    yield return new QueryResultRow(rowId, queryRow);
                }
            }
        }
        finally
        {
            Diagnostics.ServerDiagnostics.RecordScanDuration(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full,
                System.Diagnostics.Stopwatch.GetElapsedTime(scanStart).TotalMilliseconds);
            Diagnostics.ServerDiagnostics.RecordQueryRows(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full, Diagnostics.ServerDiagnostics.Tags.Stage.Scanned, rowsScanned);
            Diagnostics.ServerDiagnostics.RecordQueryRows(
                Diagnostics.ServerDiagnostics.Tags.Scan.Full, Diagnostics.ServerDiagnostics.Tags.Stage.Returned, rowsReturned);
        }
    }

    private async IAsyncEnumerable<(ObjectIdValue rowId, QueryRow row, bool preFiltered)> GatherSpansAsync(
        QueryPlan plan,
        GatherNode gather)
    {
        TableDescriptor table = plan.Table;
        // The timestamp of the statement, so a remote span reads the view a local span reads.
        HLCTimestamp readTs = plan.Ticket.TxnState.RemoteReadTimestamp;
        int visibilityVersion = plan.TableSchemaVersion;
        CamusDBOptions options = plan.Database.Options;
        IReadOnlySet<string>? requiredColumns = plan.ScanRequiredColumns;
        bool slotBackedDecode = options.SlotBackedDecode || plan.ExecutionFilter is not null;
        long? maxRows = plan.ScanRowLimit;
        IReadOnlyList<PlacementSpan> spans = gather.Placement.Spans;

        // One serialized filter shared by every remote span. Remote dispatch requires a
        // shippable residual filter: an unfiltered span gains nothing from a fragment (the
        // locator already streams its pages), and non-pure filters must evaluate exactly once
        // on the coordinator. A dependency-collecting scan (result-cache candidate) must also
        // stay local: point deps are recorded per scanned row on the consumer, and remote
        // filtering would drop the deps of filtered-out rows — an update to one of them would
        // then fail to invalidate the cached result.
        string? shippableFilterJson = null;
        string? shippedZoneDataVersion = null;
        // A statement that reads the view of a schema edition stays local too: the node of a remote span
        // reads its shared schema, where a column of the view can have another name or be another column.
        if (fragmentTransport is not null
            && plan.DepCollector is null
            && Catalogs.Editions.EditionScope.ViewFor(plan.Database) is null
            && plan.ExecutionFilter is { } filterAst
            && FragmentFilterShippability.IsShippable(filterAst))
        {
            shippableFilterJson = NodeAstWireCodec.Serialize(filterAst);
            shippedZoneDataVersion = Functions.TimeZoneRules.DataVersionIfUsedBy([filterAst]);
        }

        // The session must exist before workers read tx.TransactionId concurrently; a no-op
        // for eager, read-only, and already-started transactions.
        await plan.Ticket.TxnState.EnsureSessionStartedAsync(CancellationToken.None, table.Store.PlacementGroup).ConfigureAwait(false);

        // Read after the session start: the identity of a deferred transaction is Zero before it.
        HLCTimestamp txId = plan.Ticket.TxnState.TransactionId;

        // Linked to the request: every worker already reads and writes through this token, so one
        // link stops the local scans, the remote fragments and the channel writes together.
        using CancellationTokenSource cts =
            CancellationTokenSource.CreateLinkedTokenSource(plan.Ticket.CancellationToken);

        var channels = new Channel<(ObjectIdValue rowId, QueryRow row, bool preFiltered)>[spans.Count];
        var workers = new Task[spans.Count];

        // Per-span actuals for EXPLAIN (ANALYZE) only: each entry is written solely by its
        // span's worker (RowsDelivered solely by this consumer thread) and read after the
        // cursor drains, so no synchronization is needed.
        GatherSpanExecution[]? spanExecutions = null;
        if (plan.CollectRuntimeStats)
        {
            spanExecutions = new GatherSpanExecution[spans.Count];
            for (int i = 0; i < spans.Count; i++)
                spanExecutions[i] = new GatherSpanExecution { PartitionId = spans[i].PartitionId };
            gather.SpanExecutions = spanExecutions;
        }

        for (int i = 0; i < spans.Count; i++)
        {
            channels[i] = Channel.CreateBounded<(ObjectIdValue rowId, QueryRow row, bool preFiltered)>(
                new BoundedChannelOptions(GatherSpanChannelCapacity) { SingleReader = true, SingleWriter = true });

            PlacementSpan span = spans[i];

            if (!GatherNode.TryParseRowIdBound(span.StartKey, out ObjectIdValue? fromRowId)
                || !GatherNode.TryParseRowIdBound(span.EndKey, out ObjectIdValue? untilRowId))
            {
                // The planner validated the bounds; a malformed one here means the snapshot
                // changed shape in a way parsing rejects. Fail closed — the consumer surfaces it.
                channels[i].Writer.TryComplete(new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    "Placement span boundary is not a row-id key: " + (span.StartKey ?? span.EndKey)));
                workers[i] = Task.CompletedTask;
                continue;
            }

            bool remote = shippableFilterJson is not null
                && !span.LeaderIsLocal
                && span.LeaderEndpoint is not null;

            workers[i] = remote
                ? RunRemoteSpanAsync(channels[i].Writer, span, fromRowId, untilRowId, shippableFilterJson!, spanExecutions?[i])
                : RunLocalSpanAsync(channels[i].Writer, fromRowId, untilRowId, afterRowId: null);
        }

        try
        {
            long emitted = 0;

            for (int i = 0; i < spans.Count; i++)
            {
                await foreach ((ObjectIdValue rowId, QueryRow row, bool preFiltered) item in
                    channels[i].Reader.ReadAllAsync(plan.Ticket.CancellationToken).ConfigureAwait(false))
                {
                    yield return item;
                    emitted++;

                    if (spanExecutions is not null)
                        spanExecutions[i].RowsDelivered++;

                    if (maxRows is not null && emitted >= maxRows.Value)
                        yield break;
                }

                await workers[i].ConfigureAwait(false);
            }
        }
        finally
        {
            cts.Cancel();

            foreach (Channel<(ObjectIdValue rowId, QueryRow row, bool preFiltered)> channel in channels)
            {
                while (channel.Reader.TryRead(out _)) { }
            }

            foreach (Task worker in workers)
            {
                try
                {
                    await worker.ConfigureAwait(false);
                }
                catch
                {
                    // Consumer is exiting; a worker fault was either already thrown from its
                    // channel or belongs to an abandoned span.
                }
            }
        }

        async Task RunRemoteSpanAsync(
            ChannelWriter<(ObjectIdValue rowId, QueryRow row, bool preFiltered)> writer,
            PlacementSpan span,
            ObjectIdValue? fromRowId,
            ObjectIdValue? untilRowId,
            string filterJson,
            GatherSpanExecution? spanExecution)
        {
            // Rows already delivered to the channel from this span; a mid-stream failure
            // resumes locally AFTER this row, so nothing is duplicated or lost.
            ObjectIdValue? lastEmitted = null;
            long shippedThisSpan = 0;

            if (distributedMetrics is not null)
                Interlocked.Increment(ref distributedMetrics.FragmentsDispatched);

            if (spanExecution is not null)
            {
                spanExecution.DispatchedRemotely = true;
                spanExecution.RemoteEndpoint = span.LeaderEndpoint;
            }

            try
            {
                QueryFragmentRequest request = new()
                {
                    FragmentId = Guid.NewGuid().ToString("n"),
                    DatabaseName = plan.Database.Name,
                    DatabaseId = plan.Database.Id,
                    TableName = table.Name,
                    TableId = table.Id,
                    SchemaVersion = visibilityVersion,
                    FromRowIdHex = fromRowId?.ToString(),
                    UntilRowIdHex = untilRowId?.ToString(),
                    ReadTsNode = readTs.N,
                    ReadTsPhysical = readTs.L,
                    ReadTsCounter = readTs.C,
                    MaxRows = maxRows,
                    MaxSurvivors = gather.MaxSurvivors,
                    FilterJson = filterJson,
                    RequiredColumns = requiredColumns?.ToArray(),
                    WantStats = spanExecution is not null,
                    StatementTimeoutRemainingMs = StatementDeadline.Current?.RemainingMs,
                    TimeZoneDataVersion = shippedZoneDataVersion,
                };

                RowEncoder.RowDecodeState decodeState = new()
                {
                    SlotBackedDecode = slotBackedDecode,
                    BorrowedDecode = false,
                };

                await foreach (QueryFragmentRow fragmentRow in fragmentTransport!
                    .ExecuteFragmentAsync(span.LeaderEndpoint!, request, cts.Token).ConfigureAwait(false))
                {
                    // Terminal stats frame (sent only when WantStats was requested): actuals
                    // for EXPLAIN (ANALYZE), never row data.
                    if (fragmentRow.Stats is { } fragmentStats)
                    {
                        if (spanExecution is not null)
                            spanExecution.RemoteRowsScanned = fragmentStats.RowsScanned;
                        continue;
                    }

                    if (fragmentRow.RowIdHex is null)
                        throw new CamusDBException(
                            CamusDBErrorCodes.InvalidInternalOperation,
                            "Scan fragment returned a row frame without a row id");

                    ObjectIdValue rowId = ObjectId.ToValue(fragmentRow.RowIdHex);

                    QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                        table.Schema,
                        txId,
                        rowId,
                        fragmentRow.Data,
                        options,
                        requiredColumns,
                        visibilityVersion,
                        decodeState).ConfigureAwait(false);

                    await writer.WriteAsync((rowId, row, true), cts.Token).ConfigureAwait(false);
                    lastEmitted = rowId;
                    shippedThisSpan++;

                    if (spanExecution is not null)
                        spanExecution.RemoteRowsShipped = shippedThisSpan;
                }

                writer.Complete();
            }
            catch (OperationCanceledException)
            {
                writer.TryComplete();
            }
            catch (Exception ex)
            {
                // Remote fragment failed (peer down, schema/id mismatch, stale placement).
                // The span's data is still fully reachable through locator-routed reads, so
                // resume the remainder locally — always correct, never duplicated (resume is
                // exclusive of the last delivered row). Refresh placement for the next query.
                Log.LogRemoteFragmentFellBackToLocal(logger, span.LeaderEndpoint!, ex.Message);
                plan.Database.Kahuna.InvalidatePlacement(table.Store.RowKeySpace);

                if (distributedMetrics is not null)
                    Interlocked.Increment(ref distributedMetrics.FragmentFallbacks);

                if (spanExecution is not null)
                    spanExecution.FellBackToLocal = true;

                await RunLocalSpanAsync(writer, fromRowId, untilRowId, afterRowId: lastEmitted).ConfigureAwait(false);
            }
            finally
            {
                if (distributedMetrics is not null && shippedThisSpan > 0)
                    Interlocked.Add(ref distributedMetrics.RowsShippedIn, shippedThisSpan);
            }
        }

        async Task RunLocalSpanAsync(
            ChannelWriter<(ObjectIdValue rowId, QueryRow row, bool preFiltered)> writer,
            ObjectIdValue? fromRowId,
            ObjectIdValue? untilRowId,
            ObjectIdValue? afterRowId)
        {
            try
            {
                // Private decode-plan cache per worker; borrowed decode never crosses a channel.
                RowEncoder.RowDecodeState decodeState = new()
                {
                    SlotBackedDecode = slotBackedDecode,
                    BorrowedDecode = false,
                };

                await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in table.Store.ScanRows(
                    plan.Ticket.TxnState,
                    maxRows: maxRows,
                    afterRowId: afterRowId,
                    cancellationToken: cts.Token,
                    untilRowId: untilRowId,
                    fromRowId: fromRowId,
                    largeValues: LargeValueFetch.Columns(table.Schema, requiredColumns)).ConfigureAwait(false))
                {
                    if (data.Length == 0)
                        continue;

                    QueryRow row = await RowEncoder.DecodeToQueryRowAsync(
                        table.Schema,
                        txId,
                        rowId,
                        data,
                        options,
                        requiredColumns,
                        visibilityVersion,
                        decodeState).ConfigureAwait(false);

                    await writer.WriteAsync((rowId, row, false), cts.Token).ConfigureAwait(false);
                }

                writer.Complete();
            }
            catch (OperationCanceledException)
            {
                writer.TryComplete();
            }
            catch (Exception ex)
            {
                writer.TryComplete(ex);
            }
        }
    }

    internal async IAsyncEnumerable<QueryResultRow> ScanUsingIndex(
        QueryPlan plan,
        QueryFilterer queryFilterer,
        TableIndexSchema? stepIndex = null
    )
    {
        TableDescriptor table = plan.Table;
        QueryTicket ticket = plan.Ticket;
        int visibilityVersion = plan.TableSchemaVersion;

        // Prefer the step's index (used by planner-forced scans for streaming DISTINCT/GROUP BY)
        // over ticket.IndexName (set only by the SQL FORCE_INDEX hint).
        TableIndexSchema? index = stepIndex;
        if (index is null && !table.Indexes.TryGetValue(ticket.IndexName!, out index))
        {
            throw new CamusDBException(
                CamusDBErrorCodes.UnknownKey,
                $"Key '{ticket.IndexName!}' doesn't exist in table '{table.Name}'"
            );
        }

        if (!SchemaElementStateRules.IsReadableIndex(table.Schema, index))
        {
            throw new CamusDBException(
                CamusDBErrorCodes.UnknownKey,
                $"Key '{index!.Name}' doesn't exist in table '{table.Name}'"
            );
        }

        HLCTimestamp txId = ticket.TxnState.TransactionId;
        ColumnType[] keyTypes = GetIndexColumnTypes(table, index);
        bool unique = index.Type == IndexType.Unique;
        PlanNodeStats? scanStats = plan.CollectRuntimeStats && plan.StepNodes.Count > 0 ? plan.StepNodes[0].Stats : null;
        CamusDB.Core.Diagnostics.StatementProbe? probe = plan.Ticket.Probe;
        QueryDependencyCollector? deps = plan.DepCollector;
        CancellationToken cancellationToken = ticket.CancellationToken;
        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? statementDeadline = StatementDeadline.Current;

        // Phantom-protection range lock on the index key space (mirrors ScanUsingTableIndex).
        // Interruptible for the same reason: a contended lock is a place a cancelled query blocks.
        await table.Store.AcquireIndexRangeLockAsync(ticket.TxnState, index.KvId,
            exclusive: plan.Ticket.ExclusivePredicateLocks, cancellationToken: cancellationToken).ConfigureAwait(false);

        // Full index scan: record the index bucket range and the schema version.
        deps?.RecordRange(table.Store.IndexKeySpace(index.KvId));
        deps?.RecordSchema(table.Id, table.Schema.Version, table.Schema.ContentsGeneration);

        // Focused scan instrumentation for the index-driven scan shape. Recorded once on completion
        // (covering path's yield break and the paged path both flow through finally).
        using System.Diagnostics.Activity? storageSpan =
            Diagnostics.ServerDiagnostics.StartSpan(Diagnostics.ServerDiagnostics.Spans.StorageRead);
        storageSpan?.SetTag("scan", Diagnostics.ServerDiagnostics.Tags.Scan.IndexRange);
        long scanStart = System.Diagnostics.Stopwatch.GetTimestamp();
        long rowsScanned = 0;

        try
        {
        if (plan.IndexOnly)
        {
            // Covering (index-only) path: every needed column is already in the decoded index
            // key or is the primary-key (row-id) column. Synthesize the QueryRow directly from
            // the scan entry — no GetRow call and no RowEncoder.DecodeAsync call.
            // No per-row point dep is recorded because no primary row was read; the range dep
            // above and the schema dep cover snapshot correctness for the index scan.
            IndexOnlyLayout covered = BuildIndexOnlyLayout(table, plan.ScanRequiredColumns, index);

            await foreach ((CompositeColumnValue decodedKey, ObjectIdValue rowId, ReadOnlyMemory<byte> includeTuple) in Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, index.KvId, table.Store.ScanIndex(
                ticket.TxnState,
                index.KvId,
                keyTypes,
                null,
                null,
                unique,
                fromInclusive: true,
                toInclusive: true,
                maxRows: plan.ScanRowLimit,
                cancellationToken: cancellationToken)))
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                rowsScanned++;
                if (scanStats is not null)
                    scanStats.KvScanEntries++;

                ColumnValue[] values = SynthesizeCoveredValues(covered, decodedKey, includeTuple.Span);
                QueryRow queryRow = new(rowId, covered.Layout, values);

                if (await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                    yield return new QueryResultRow(rowId, queryRow);
            }
            yield break;
        }

        // Non-covering path: collect row ids in pages and fetch each page in one batch call.
        // Index order is preserved: the page is filled in scan order and batch results are
        // indexed positionally, so rows are decoded and yielded in scan order. Missing rows
        // (null bytes from the batch) preserve the warn-and-skip contract of the per-entry path.
        // Slot-backed decode is the default (the response sinks serialize straight from ValueSlots, so
        // even an unfiltered SELECT * no longer materializes ColumnValues — see
        // CamusDBOptions.SlotBackedDecode). With the flag off (eager A/B baseline), a scan with a
        // residual filter still opts in adaptively: a rejected row decodes to slots but never
        // materializes its projection cells.
        RowEncoder.RowDecodeState decodeState =
            new()
            {
                SlotBackedDecode = plan.Database.Options.SlotBackedDecode || plan.ExecutionFilter is not null,
                BorrowedDecode = ShouldUseBorrowedDecode(plan),
            };
        int batchSize = plan.Database.Options.IndexScanFetchBatchSize;
        List<ObjectIdValue> pageBuf = new(batchSize);
        // The entry keys of the page, positionally, so each fetched row is checked against its entry.
        List<CompositeColumnValue> pageKeys = new(batchSize);
        IReadOnlySet<string>? requiredColumns = IndexEntryCheck.RequiredColumns(plan.ScanRequiredColumns, index);
        LargeValueFetch? largeValues = LargeValueFetch.Columns(table.Schema, requiredColumns);

        // Fetch and decode one buffered page; yields rows in the order they appear in the page.
        async IAsyncEnumerable<QueryResultRow> flushPageAsync(List<ObjectIdValue> page, List<CompositeColumnValue> keys)
        {
            ReadOnlyMemory<byte>?[] batchResult = await table.Store.GetRowsBatchForRead(
                ticket.TxnState, page, cancellationToken, largeValues).ConfigureAwait(false);
            for (int i = 0; i < page.Count; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();
                statementDeadline?.ThrowIfExpired();

                ObjectIdValue batchRowId = page[i];
                ReadOnlyMemory<byte>? data = batchResult[i];
                if (data is null || data.Value.Length == 0)
                {
                    logger.LogWarning("Row {RowId} found in index {IndexName} but data is missing in table {TableName}", batchRowId, index.Name, table.Name);
                    continue;
                }
                deps?.RecordPoint(table.Store.RowPointKey(batchRowId));
                probe?.AddRowRead();
                if (scanStats is not null) scanStats.RowsRead++;
                QueryRow queryRow = await RowEncoder.DecodeToQueryRowAsync(
                    table.Schema, txId, batchRowId, data.Value,
            plan.Database.Options,
                    requiredColumns, visibilityVersion, decodeState).ConfigureAwait(false);
                if (IndexEntryCheck.Confirms(table, index, keys[i], queryRow, logger)
                    && await queryFilterer.MeetPlanFilterAsync(plan, queryRow).ConfigureAwait(false))
                    yield return new QueryResultRow(batchRowId, queryRow);
            }
        }

        await foreach ((CompositeColumnValue entryKey, ObjectIdValue rowId, ReadOnlyMemory<byte> _) in Diagnostics.TableIndexUsage.Count(table.Store.IndexUsage, index.KvId, table.Store.ScanIndex(
            ticket.TxnState,
            index.KvId,
            keyTypes,
            null,
            null,
            unique,
            fromInclusive: true,
            toInclusive: true,
            maxRows: plan.ScanRowLimit,
            cancellationToken: cancellationToken)))
        {
            cancellationToken.ThrowIfCancellationRequested();
            statementDeadline?.ThrowIfExpired();

            rowsScanned++;
            if (scanStats is not null)
                scanStats.KvScanEntries++;

            pageBuf.Add(rowId);
            pageKeys.Add(entryKey);

            if (pageBuf.Count < batchSize)
                continue;

            // Page full — flush, then reset for the next page.
            await foreach (QueryResultRow r in flushPageAsync(pageBuf, pageKeys))
                yield return r;
            pageBuf.Clear();
            pageKeys.Clear();
        }

        // Flush the remaining partial page (skipped when the scan yielded a full multiple of batchSize).
        if (pageBuf.Count > 0)
            await foreach (QueryResultRow r in flushPageAsync(pageBuf, pageKeys))
                yield return r;
        }
        finally
        {
            Diagnostics.ServerDiagnostics.RecordScanDuration(
                Diagnostics.ServerDiagnostics.Tags.Scan.IndexRange,
                System.Diagnostics.Stopwatch.GetElapsedTime(scanStart).TotalMilliseconds);
            Diagnostics.ServerDiagnostics.RecordQueryRows(
                Diagnostics.ServerDiagnostics.Tags.Scan.IndexRange,
                Diagnostics.ServerDiagnostics.Tags.Stage.Scanned, rowsScanned);
        }
    }

    /// <summary>
    /// Layout for an index-only (covering) scan, precomputed once per scan.
    /// <list type="bullet">
    ///   <item><see cref="SlotMap"/> — per output column, where its value comes from: a value
    ///     <c>&gt;= 0</c> is a position into the decoded index <b>key</b>; a value <c>&lt; 0</c> is an
    ///     INCLUDE column (its value comes from the entry-value tuple, filled by the include decode
    ///     plan below).</item>
    ///   <item><see cref="IncludeTypes"/> / <see cref="IncludeOutputByPosition"/> — the include decode
    ///     plan, truncated to the last <i>projected</i> include position. For include position <c>p</c>,
    ///     <c>IncludeOutputByPosition[p]</c> is the output index to write, or <c>-1</c> to skip that
    ///     column entirely (it is not projected). This lets a scan decode only the included columns a
    ///     query actually uses instead of the whole tuple.</item>
    ///   <item><see cref="HasIncludeSlots"/> — true iff at least one output column is sourced from the
    ///     tuple; when false the scan never touches the include payload even if the index has INCLUDE
    ///     columns.</item>
    /// </list>
    /// </summary>
    internal readonly record struct IndexOnlyLayout(
        RowLayout Layout,
        int[] SlotMap,
        ColumnType[] IncludeTypes,
        int[] IncludeOutputByPosition,
        bool HasIncludeSlots);

    private static int EncodeIncludeSlot(int includePosition) => -(includePosition + 1);

    private static bool IsIncludeSlot(int slot) => slot < 0;

    private static int DecodeIncludeSlot(int slot) => -slot - 1;

    /// <summary>
    /// Builds the <see cref="IndexOnlyLayout"/> for a covering scan, including the include decode plan.
    /// Column names are ordered by their position in the table schema (matching
    /// <see cref="RowEncoder.DecodeToQueryRowAsync"/> output order) and filtered to those in
    /// <paramref name="required"/>. Each required column resolves to a key slot or an INCLUDE slot; a
    /// covering scan is only planned when every required column is a key or included column
    /// (<c>TryMarkIndexOnly</c>), so an unresolved column is an invariant violation and throws. The KV
    /// row id is never used as a value source — the logical <c>id</c> column is user-supplied and need
    /// not equal the KV row key. Called from <see cref="QueryExecutor"/> for the range-scan and
    /// unique-lookup paths.
    /// </summary>
    internal static IndexOnlyLayout BuildIndexOnlyLayout(
        TableDescriptor table,
        IReadOnlySet<string>? required,
        TableIndexSchema index)
    {
        List<string> names = [];
        List<int> slots = [];

        // Include decode plan over ALL the index's include positions; entries default to -1 (skip).
        int[] includeOutputByPosition = new int[index.IncludeColumns.Length];
        Array.Fill(includeOutputByPosition, -1);
        int maxProjectedIncludePos = -1;

        if (table.Schema.Columns is not null)
        {
            foreach (TableColumnSchema col in table.Schema.Columns)
            {
                if (required is not null && !required.Contains(col.Name))
                    continue;

                int outputIndex = names.Count;
                names.Add(col.Name);

                int keyPos = Array.IndexOf(index.Columns, col.Name);
                if (keyPos >= 0)
                {
                    slots.Add(keyPos);
                    continue;
                }

                int includePos = Array.IndexOf(index.IncludeColumns, col.Name);
                if (includePos >= 0)
                {
                    slots.Add(EncodeIncludeSlot(includePos));
                    includeOutputByPosition[includePos] = outputIndex;
                    if (includePos > maxProjectedIncludePos)
                        maxProjectedIncludePos = includePos;
                    continue;
                }

                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"Covering scan required column '{col.Name}' is not a key or INCLUDE column of index '{index.Name}'");
            }
        }

        // Truncate the include plan to the last projected position: positions beyond it are never
        // read nor skipped (nothing after them is projected), so the tuple pass stops early. When no
        // include column is projected the plan is empty and the tuple is never decoded at all.
        int planLength = maxProjectedIncludePos + 1;
        ColumnType[] includeTypes;
        int[] planOutputs;
        if (planLength == 0)
        {
            includeTypes = [];
            planOutputs = [];
        }
        else
        {
            includeTypes = ResolveIncludeTypes(table, index, planLength);
            planOutputs = includeOutputByPosition[..planLength];
        }

        return new IndexOnlyLayout(
            RowLayout.ForColumns(names),
            slots.ToArray(),
            includeTypes,
            planOutputs,
            HasIncludeSlots: planLength > 0);
    }

    /// <summary>
    /// Resolves the <see cref="ColumnType"/> of the first <paramref name="count"/> INCLUDE columns of
    /// the index, in include order, so the entry-value tuple can be decoded/skipped position-by-position.
    /// </summary>
    private static ColumnType[] ResolveIncludeTypes(TableDescriptor table, TableIndexSchema index, int count)
    {
        ColumnType[] types = new ColumnType[count];
        for (int i = 0; i < count; i++)
        {
            TableColumnSchema? col = table.Schema.Columns?.Find(c => string.Equals(c.Name, index.IncludeColumns[i], StringComparison.OrdinalIgnoreCase));
            if (col is null)
                throw new CamusDBException(
                    CamusDBErrorCodes.InvalidInternalOperation,
                    $"INCLUDE column '{index.IncludeColumns[i]}' of index '{index.Name}' not found in table schema");
            types[i] = col.Type;
        }
        return types;
    }

    /// <summary>
    /// Synthesizes the <see cref="ColumnValue"/> array for one covering-scan row: key-sourced output
    /// columns are read from <paramref name="decodedKey"/>, and — only when the layout has INCLUDE slots
    /// — the projected included columns are decoded straight from <paramref name="includeTuple"/> in a
    /// single pass (see <see cref="IndexIncludeValueCodec.DecodeTupleInto"/>), skipping unprojected
    /// included columns and never materializing an intermediate composite. A short/absent tuple leaves
    /// missing projected columns as <see cref="ColumnValue.Null"/>. The KV row id is never a value source.
    /// </summary>
    internal static ColumnValue[] SynthesizeCoveredValues(
        in IndexOnlyLayout layout,
        CompositeColumnValue decodedKey,
        ReadOnlySpan<byte> includeTuple)
    {
        int[] slotMap = layout.SlotMap;
        ColumnValue[] values = new ColumnValue[slotMap.Length];

        for (int i = 0; i < slotMap.Length; i++)
        {
            int slot = slotMap[i];
            if (!IsIncludeSlot(slot))
                values[i] = decodedKey.Values[slot];
        }

        if (layout.HasIncludeSlots)
            IndexIncludeValueCodec.DecodeTupleInto(layout.IncludeTypes, layout.IncludeOutputByPosition, values, includeTuple);

        return values;
    }

    private static ColumnType[] GetIndexColumnTypes(TableDescriptor table, TableIndexSchema index)
    {
        ColumnType[] types = new ColumnType[index.Columns.Length];

        for (int i = 0; i < index.Columns.Length; i++)
        {
            types[i] = table.IndexKeyType(index, i) ?? ColumnType.String;
        }

        return types;
    }

}
