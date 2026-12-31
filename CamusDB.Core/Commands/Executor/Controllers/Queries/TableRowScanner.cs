/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Reads every row of one table for a single-table query or a join leaf: fetches, decodes and filters the
/// rows and returns the kept ones in row-id order.
///
/// <para><b>Reading ranges at the same time.</b> With <see cref="CamusDBOptions.MaxQueryParallelism"/> above
/// 1, the scan reads up to that many ranges of the table at once, when the store can divide it
/// (<see cref="KvTableStore.TrySplitRowScanAsync"/>). A reader fetches, decodes and filters its range. The
/// consumer takes the ranges one after the other, so the rows, their order and the first error are those of the
/// scan that reads the table from start to end. A limit the planner pushed down keeps the scan whole.</para>
///
/// <para><b>Reading ahead.</b> The scan opens one range, then two, and doubles up to the setting, so a
/// <c>LIMIT</c> above a filter that stops early reads little past the row it stopped at. A reader keeps at most
/// <see cref="BatchesPerRange"/> batches the consumer has not taken, each closed at
/// <see cref="BatchRows"/> rows or <see cref="BatchBytes"/> bytes. An average range fits, so its reader ends
/// without waiting for the consumer.</para>
///
/// <para><b>What runs in a reader.</b> The filter runs there only when it is a function of the row
/// (<see cref="FragmentFilterShippability.IsFunctionOfRow"/>); any other filter runs in the consumer. Counters
/// and cache dependencies are always recorded by the consumer, from the batch, because neither is
/// thread-safe.</para>
///
/// <para>One instance serves all scans of an engine and is thread-safe.</para>
/// </summary>
internal sealed class TableRowScanner(ScanWorkerBudget budget)
{
    /// <summary>Most rows a reader puts in one batch, read or kept.</summary>
    private const int BatchRows = 256;

    /// <summary>Stored bytes, with large values at full size, after which a batch closes early.</summary>
    private const int BatchBytes = 256 * 1024;

    /// <summary>Batches of one range that can wait for the consumer. Together they hold an average range.</summary>
    private const int BatchesPerRange = RowRangeMarks.RowsPerRange / BatchRows;

    /// <summary>Readers started for a range of a divided scan. Lets a test prove that a scan was divided.</summary>
    internal long RangesRead => Interlocked.Read(ref rangesRead);

    /// <summary>The slots all scans share. Exposed so a test can prove that every reader gave its slot back.</summary>
    internal ScanWorkerBudget Budget => budget;

    private long rangesRead;

    /// <summary>
    /// The kept rows of the table, in row-id order.
    ///
    /// <para>Every row passes through this one iterator. Two more iterators around it made a scan of small rows
    /// 5 to 8% slower, so the callers return it as it is, and the lock, the dependencies and the metrics of the
    /// scan are handled here.</para>
    /// </summary>
    internal async IAsyncEnumerable<QueryResultRow> ScanAsync(TableScanSpec spec)
    {
        KvTableStore store = spec.Table.Store;
        KvTransaction tx = spec.Ticket.TxnState;
        QueryDependencyCollector? deps = spec.Dependencies;

        // The client's disconnect signal, carried on the ticket rather than on this iterator's enumerator,
        // because the stages between here and the transport do not all forward an enumerator token.
        CancellationToken cancellationToken = spec.Ticket.CancellationToken;

        // A write never observes the token at its deadline; it stops here instead (statement_timeout_ms).
        StatementDeadline? deadline = StatementDeadline.Current;

        // The phantom fence of a Serializable read-write transaction, over the whole row range: Shared for a
        // SELECT, Exclusive for the locate scan of a write. Every other isolation level and mode takes
        // nothing. The wait can be interrupted: a lock held by a long writer, and the storage reads below,
        // are where a cancelled query blocks.
        await store.AcquireRowRangeLockAsync(tx, exclusive: spec.Ticket.ExclusivePredicateLocks, cancellationToken: cancellationToken).ConfigureAwait(false);

        // The whole row range is a dependency, which catches an insert; each row read is one more, which
        // catches an update of a column no index has.
        deps?.RecordRows(store);
        deps?.RecordSchema(spec.Table, spec.SchemaVersion);

        using Activity? span = spec.ReportsMetrics ? ServerDiagnostics.StartSpan(ServerDiagnostics.Spans.StorageRead) : null;
        span?.SetTag("scan", ServerDiagnostics.Tags.Scan.Full);
        long started = Stopwatch.GetTimestamp();
        long rowsReturned = 0;

        try
        {
            int parallelism = spec.Options.MaxQueryParallelism;

            RowRangeSplit? split = parallelism > 1 && spec.RowLimit is null
                ? await store.TrySplitRowScanAsync(tx, cancellationToken).ConfigureAwait(false)
                : null;

            if (split is null)
            {
                ScanRowStage stage = new(spec);
                List<QueryResultRow> ready = [];

                await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in store.ScanRows(
                    tx, maxRows: spec.RowLimit, cancellationToken: cancellationToken, largeValues: spec.ScanFetch).ConfigureAwait(false))
                {
                    // A read served from a page already fetched never observes the token, so the loop checks it.
                    cancellationToken.ThrowIfCancellationRequested();
                    deadline?.ThrowIfExpired();

                    if (data.Length == 0)
                        continue;

                    spec.CountRows(1);
                    deps?.RecordPoint(store.RowPointKey(rowId));

                    await stage.AddAsync(rowId, data, ready, cancellationToken).ConfigureAwait(false);

                    if (ready.Count == 0)
                        continue;

                    for (int i = 0; i < ready.Count; i++)
                    {
                        rowsReturned++;
                        yield return ready[i];
                    }

                    ready.Clear();
                }

                await stage.FlushAsync(ready, cancellationToken).ConfigureAwait(false);

                for (int i = 0; i < ready.Count; i++)
                {
                    rowsReturned++;
                    yield return ready[i];
                }

                yield break;
            }

            bool readersFilter = spec.Filter is null || FragmentFilterShippability.IsFunctionOfRow(spec.Filter);
            RowRangeMarks marks = new();

            await foreach (RowBatch batch in ReadRangesAsync(spec, split, parallelism, readersFilter, cancellationToken).ConfigureAwait(false))
            {
                deadline?.ThrowIfExpired();

                if (batch.RowsRead > 0)
                {
                    spec.CountRows(batch.RowsRead);
                    marks.Add(batch.FirstRowId, batch.RowsRead);
                }

                if (batch.ReadRowIds is { } readRowIds)
                {
                    foreach (ObjectIdValue rowId in readRowIds)
                        deps!.RecordPoint(store.RowPointKey(rowId));
                }

                foreach (QueryResultRow row in batch.Rows)
                {
                    cancellationToken.ThrowIfCancellationRequested();

                    if (!readersFilter && !await spec.KeepsRow!((QueryRow)row.Row).ConfigureAwait(false))
                        continue;

                    rowsReturned++;
                    yield return row;
                }
            }

            store.PublishRowRanges(marks);
        }
        finally
        {
            if (spec.ReportsMetrics)
            {
                ServerDiagnostics.RecordScanDuration(ServerDiagnostics.Tags.Scan.Full, Stopwatch.GetElapsedTime(started).TotalMilliseconds);
                ServerDiagnostics.RecordQueryRows(ServerDiagnostics.Tags.Scan.Full, ServerDiagnostics.Tags.Stage.Scanned, spec.RowsScanned);
                ServerDiagnostics.RecordQueryRows(ServerDiagnostics.Tags.Scan.Full, ServerDiagnostics.Tags.Stage.Returned, rowsReturned);
            }
        }
    }

    /// <summary>
    /// The batches of every range, range after range, while the readers of the next ranges work ahead. Every
    /// reader has ended when the enumeration ends, also when the consumer leaves it early.
    /// </summary>
    private async IAsyncEnumerable<RowBatch> ReadRangesAsync(
        TableScanSpec spec, RowRangeSplit split, int parallelism, bool readersFilter, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // The readers and the consumer resolve column names at the same time, and the resolver keeps each new
        // name in a plain dictionary until it is frozen.
        spec.Ticket.RowNameResolver?.FreezeForSharedReuse();

        int ranges = split.Cuts.Length + 1;
        int next = 0;
        int width = 1;
        Queue<RangeReader> open = new(Math.Min(parallelism, ranges));

        using CancellationTokenSource stop = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        try
        {
            while (true)
            {
                while (next < ranges && open.Count < width)
                {
                    // The range the consumer reads next always has a reader, with or without a slot.
                    bool holdsSlot = budget.TryAcquire();

                    if (!holdsSlot && open.Count > 0)
                        break;

                    Interlocked.Increment(ref rangesRead);
                    open.Enqueue(new RangeReader(spec, split, next++, readersFilter, holdsSlot ? budget : null, stop.Token));
                }

                if (!open.TryPeek(out RangeReader? range))
                    yield break;

                while (await range.Batches.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    while (range.Batches.TryRead(out RowBatch batch))
                        yield return batch;
                }

                open.Dequeue();
                width = Math.Min(width * 2, parallelism);
            }
        }
        finally
        {
            // Left early, by a limit above the scan, an error or a cancellation. A reader never throws to
            // here: its error went to the channel, and nobody reads the channel now.
            if (open.Count > 0)
            {
                stop.Cancel();

                foreach (RangeReader range in open)
                    await range.Completion.ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Rows of one range the consumer takes together. <paramref name="ReadRowIds"/> has the id of every row
    /// read, kept or not, and is set only when the statement records cache dependencies.
    /// </summary>
    private readonly record struct RowBatch(QueryResultRow[] Rows, int RowsRead, ObjectIdValue FirstRowId, ObjectIdValue[]? ReadRowIds);

    /// <summary>
    /// Reads one range of a divided scan on the thread pool and hands it over in batches. An error ends the
    /// channel after the rows kept before it, so a consumer that stops at one of those rows never sees it, as in
    /// a scan that reads the table from start to end.
    /// </summary>
    private sealed class RangeReader
    {
        private readonly TableScanSpec spec;
        private readonly RowRangeSplit split;
        private readonly int range;
        private readonly bool filters;
        private readonly CancellationToken stop;
        private readonly Channel<RowBatch> channel;

        // The budget this reader holds a slot of now; null without a slot.
        private ScanWorkerBudget? slot;

        internal RangeReader(TableScanSpec spec, RowRangeSplit split, int range, bool filters, ScanWorkerBudget? slot, CancellationToken stop)
        {
            this.spec = spec;
            this.split = split;
            this.range = range;
            this.filters = filters;
            this.slot = slot;
            this.stop = stop;

            channel = Channel.CreateBounded<RowBatch>(new BoundedChannelOptions(BatchesPerRange) { SingleReader = true, SingleWriter = true });

            // No token: a reader that never starts would keep its slot and never end the channel.
            Completion = Task.Run(ReadAsync, CancellationToken.None);
        }

        internal ChannelReader<RowBatch> Batches => channel.Reader;

        /// <summary>Ends when the reader holds no resource. Never fails.</summary>
        internal Task Completion { get; }

        private async Task ReadAsync()
        {
            ScanRowStage stage = new(spec, filters);
            List<QueryResultRow> kept = new(BatchRows);
            List<ObjectIdValue>? readRowIds = spec.Dependencies is null ? null : new(BatchRows);
            ObjectIdValue firstRowId = default;
            int rowsRead = 0;
            long bytes = 0;
            Exception? failure = null;

            try
            {
                ObjectIdValue? from = range == 0 ? null : split.Cuts[range - 1];
                ObjectIdValue? until = range == split.Cuts.Length ? null : split.Cuts[range];

                await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in spec.Table.Store.ScanRows(
                    spec.Ticket.TxnState, cancellationToken: stop, untilRowId: until, fromRowId: from,
                    largeValues: spec.ScanFetch, rangeView: split.View).ConfigureAwait(false))
                {
                    if (data.Length == 0)
                        continue;

                    if (rowsRead++ == 0)
                        firstRowId = rowId;

                    readRowIds?.Add(rowId);
                    bytes += data.Length + RowStorageForms.MarkedRawBytes(data.Span);

                    await stage.AddAsync(rowId, data, kept, stop).ConfigureAwait(false);

                    if (rowsRead < BatchRows && bytes < BatchBytes)
                        continue;

                    await SendAsync().ConfigureAwait(false);
                }

                await stage.FlushAsync(kept, stop).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failure = ex;
            }

            try
            {
                if (rowsRead > 0 || kept.Count > 0)
                    await SendAsync().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                failure ??= ex;
            }
            finally
            {
                slot?.Release();
                channel.Writer.TryComplete(failure);
            }

            async ValueTask SendAsync()
            {
                RowBatch batch = new([.. kept], rowsRead, firstRowId, readRowIds is null ? null : [.. readRowIds]);
                kept.Clear();
                readRowIds?.Clear();
                rowsRead = 0;
                bytes = 0;

                if (channel.Writer.TryWrite(batch))
                    return;

                // A reader that waits for a slow consumer uses no core, so another scan can have its slot.
                ScanWorkerBudget? held = slot;
                slot = null;
                held?.Release();

                await channel.Writer.WriteAsync(batch, stop).ConfigureAwait(false);

                if (held is not null && held.TryAcquire())
                    slot = held;
            }
        }
    }
}
