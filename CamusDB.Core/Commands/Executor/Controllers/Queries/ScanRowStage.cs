/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Util.ObjectIds;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// Decodes and filters the stored rows of one full scan, or of one range of it, and gives the kept rows in
/// the order they came.
///
/// <para><b>Large values.</b> With <see cref="TableScanSpec.FilterColumns"/> set, a kept row can still hold
/// pointers to values the filter did not need. Such rows wait in a window so that their values cost one fetch.
/// The window doubles up to <see cref="WindowMax"/>, so a <c>LIMIT</c> that stops early holds few extra rows,
/// and it closes before a row that takes it past <see cref="CamusDBOptions.LargeValueResolveBatchBytes"/>.
/// While a row waits, the kept rows after it wait too, which keeps the order.</para>
///
/// <para><b>Rows with no large value.</b> Most tables store none, and then nothing is left to fetch after the
/// filter. While at least half of the rows pass, such a row is decoded once with every column. With fewer, the
/// filter columns are decoded first, so a rejected row does not pay for the others.</para>
///
/// <para>Not thread-safe: each range reader has its own.</para>
/// </summary>
internal sealed class ScanRowStage
{
    /// <summary>First window of kept rows whose large values are fetched together.</summary>
    private const int WindowInitial = 16;

    /// <summary>Largest window: one Kahuna scan page, as for the window of the storage scan.</summary>
    private const int WindowMax = KvStoreConstants.DefaultPageSize;

    /// <summary>Rows read before the share of kept rows decides how to decode.</summary>
    private const int RowsBeforeShare = 32;

    private readonly TableScanSpec spec;

    private readonly Func<QueryRow, ValueTask<bool>>? keepsRow;

    private readonly RowEncoder.RowDecodeState fullDecode;

    // Set only when the large values wait for the filter.
    private readonly RowEncoder.RowDecodeState? filterDecode;
    private readonly LargeValueFetch? lateFetch;
    private readonly List<ObjectIdValue> waitingIds = [];
    private readonly List<ReadOnlyMemory<byte>?> waitingData = [];

    // Aligned with waitingIds: the row when it needs no fetch and only waits for its place, else null.
    private readonly List<QueryRow?> waitingRows = [];

    private int window = WindowInitial;
    private long waitingBytes;
    private long rowsRead;
    private long rowsKept;

    /// <param name="spec">The scan this stage works for.</param>
    /// <param name="filters">False when the consumer of the scan runs the filter; every row is then kept.</param>
    internal ScanRowStage(TableScanSpec spec, bool filters = true)
    {
        this.spec = spec;
        keepsRow = filters ? spec.KeepsRow : null;
        fullDecode = new()
        {
            SlotBackedDecode = spec.SlotBackedDecode,
            BorrowedDecode = spec.BorrowedDecode,
            SharesEmptyRow = spec.SharesEmptyRow,
        };

        if (spec.FilterColumns is null)
            return;

        filterDecode = new() { SlotBackedDecode = true, BorrowedDecode = false };
        lateFetch = LargeValueFetch.Columns(spec.Table.Schema, spec.RequiredColumns, spec.SchemaVersion);
    }

    /// <summary>Takes the next stored row and appends the rows that are ready to <paramref name="output"/>.</summary>
    internal async ValueTask AddAsync(ObjectIdValue rowId, ReadOnlyMemory<byte> data, List<QueryResultRow> output, CancellationToken cancellationToken)
    {
        if (filterDecode is null)
        {
            QueryRow only = await DecodeAsync(rowId, data, spec.RequiredColumns, fullDecode).ConfigureAwait(false);

            if (await KeepsAsync(only).ConfigureAwait(false))
                output.Add(new(rowId, only));

            return;
        }

        bool marked = RowStorageForms.HasTrailer(data.Span);
        bool decodesOnce = !marked && (rowsRead < RowsBeforeShare || rowsKept * 2 >= rowsRead);
        rowsRead++;

        // A cell outside the filter columns of a marked row can still be a pointer, and a decoder that reads
        // one throws, so such a row is decoded with the filter columns only until its values are fetched.
        QueryRow row = decodesOnce
            ? await DecodeAsync(rowId, data, spec.RequiredColumns, fullDecode).ConfigureAwait(false)
            : await DecodeAsync(rowId, data, spec.FilterColumns, filterDecode).ConfigureAwait(false);

        if (!await KeepsAsync(row).ConfigureAwait(false))
            return;

        rowsKept++;

        if (!marked)
        {
            if (!decodesOnce)
                row = await DecodeAsync(rowId, data, spec.RequiredColumns, fullDecode).ConfigureAwait(false);

            if (waitingIds.Count == 0)
            {
                output.Add(new(rowId, row));
                return;
            }
        }

        long bytes = marked ? RowStorageForms.MarkedRawBytes(data.Span) : 0;
        long budget = spec.Options.LargeValueResolveBatchBytes;

        if (budget > 0 && waitingIds.Count > 0 && waitingBytes + bytes > budget)
            await FlushAsync(output, cancellationToken).ConfigureAwait(false);

        waitingIds.Add(rowId);
        waitingData.Add(marked ? data : null);
        waitingRows.Add(marked ? null : row);
        waitingBytes += bytes;

        if (waitingIds.Count < window)
            return;

        window = Math.Min(window * 2, WindowMax);
        await FlushAsync(output, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Fetches the values the waiting rows need and appends the rows to <paramref name="output"/>. Call it
    /// after the last row too.
    ///
    /// <para>Without a fixed snapshot the fetch can find a row changed and read it again, so the filter runs
    /// again on that row and a row that no longer passes is dropped.</para>
    /// </summary>
    internal async ValueTask FlushAsync(List<QueryResultRow> output, CancellationToken cancellationToken)
    {
        if (waitingIds.Count == 0)
            return;

        ReadOnlyMemory<byte>?[] resolved = [.. waitingData];
        await spec.Table.Store.ResolveLargeValuesAsync(spec.Ticket.TxnState, waitingIds, resolved, lateFetch, cancellationToken).ConfigureAwait(false);

        bool filtersAgain = spec.Ticket.TxnState.ReadTimestamp.IsNull();

        for (int i = 0; i < resolved.Length; i++)
        {
            QueryRow? row = waitingRows[i];

            if (row is null)
            {
                if (resolved[i] is not { } data)
                    continue;

                row = await DecodeAsync(waitingIds[i], data, spec.RequiredColumns, fullDecode).ConfigureAwait(false);

                if (filtersAgain && !await KeepsAsync(row).ConfigureAwait(false))
                    continue;
            }

            output.Add(new(waitingIds[i], row));
        }

        waitingIds.Clear();
        waitingData.Clear();
        waitingRows.Clear();
        waitingBytes = 0;
    }

    private ValueTask<QueryRow> DecodeAsync(ObjectIdValue rowId, ReadOnlyMemory<byte> data, IReadOnlySet<string>? columns, RowEncoder.RowDecodeState state) =>
        RowEncoder.DecodeToQueryRowAsync(spec.Table.Schema, spec.TxId, rowId, data, spec.Options, columns, spec.SchemaVersion, state);

    private ValueTask<bool> KeepsAsync(QueryRow row) => keepsRow is null ? new(true) : keepsRow(row);
}
