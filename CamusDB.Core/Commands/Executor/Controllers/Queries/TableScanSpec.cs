/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.CommandsExecutor.Models.Plans;
using CamusDB.Core.CommandsExecutor.Models.Queries;
using CamusDB.Core.CommandsExecutor.Models.Tickets;
using CamusDB.Core.SQLParser;
using CamusDB.Core.Storage.Kv;
using Kommander.Time;

namespace CamusDB.Core.CommandsExecutor.Controllers.Queries;

/// <summary>
/// What one full scan of a table reads, how it decodes a row and which rows it keeps. Built by the operator
/// that owns the scan and read by <see cref="TableRowScanner"/>. Several range readers use one instance at the
/// same time, so nothing here changes during the scan except <see cref="RowsScanned"/>, which only the
/// consumer writes.
/// </summary>
internal sealed class TableScanSpec
{
    public required TableDescriptor Table { get; init; }

    public required QueryTicket Ticket { get; init; }

    public required CamusDBOptions Options { get; init; }

    /// <summary>The transaction id the decoder loads an old column layout with.</summary>
    public required HLCTimestamp TxId { get; init; }

    /// <summary>The schema version the statement was bound to.</summary>
    public required int SchemaVersion { get; init; }

    /// <summary>The columns the statement reads; null for every column.</summary>
    public required IReadOnlySet<string>? RequiredColumns { get; init; }

    /// <summary>
    /// The columns the filter reads, when the large values of the other columns are fetched for the kept rows
    /// only; null when the scan resolves every required value first. See
    /// <see cref="QueryScanner.DeferredLargeValueSurvivalColumns"/>.
    /// </summary>
    public IReadOnlySet<string>? FilterColumns { get; init; }

    /// <summary>The predicate <see cref="KeepsRow"/> evaluates; null when the scan keeps every row.</summary>
    public required NodeAst? Filter { get; init; }

    /// <summary>
    /// Evaluates <see cref="Filter"/> for one decoded row; null when there is none. The range readers call it
    /// at the same time when <see cref="FragmentFilterShippability.IsFunctionOfRow"/> accepts the filter.
    /// </summary>
    public required Func<QueryRow, ValueTask<bool>>? KeepsRow { get; init; }

    /// <summary>Most rows the scan returns, when the planner pushed the limit down; null for no limit.</summary>
    public long? RowLimit { get; init; }

    /// <summary>See <see cref="RowEncoder.RowDecodeState.SlotBackedDecode"/>.</summary>
    public bool? SlotBackedDecode { get; init; }

    /// <summary>See <see cref="RowEncoder.RowDecodeState.BorrowedDecode"/>.</summary>
    public bool? BorrowedDecode { get; init; }

    /// <summary>See <see cref="RowEncoder.RowDecodeState.SharesEmptyRow"/>.</summary>
    public bool SharesEmptyRow { get; init; }

    /// <summary>Records each row read, for the result cache; null when the statement is not cached.</summary>
    public QueryDependencyCollector? Dependencies { get; init; }

    /// <summary>
    /// True for the scan of a single-table query, which reports a trace span, its duration and its row counts to
    /// the server metrics. A join leaf reports none.
    /// </summary>
    public bool ReportsMetrics { get; init; }

    /// <summary>The counters of the plan node; null outside EXPLAIN (ANALYZE).</summary>
    public PlanNodeStats? Stats { get; init; }

    /// <summary>Rows read so far, kept or not.</summary>
    public long RowsScanned { get; private set; }

    /// <summary>The cells the storage scan resolves before the filter runs.</summary>
    internal LargeValueFetch? ScanFetch =>
        LargeValueFetch.Columns(Table.Schema, FilterColumns ?? RequiredColumns, SchemaVersion);

    /// <summary>
    /// Adds <paramref name="rows"/> read rows to every counter of the statement. The counters are not
    /// thread-safe, so only the consumer of the scan calls it.
    /// </summary>
    internal void CountRows(int rows)
    {
        RowsScanned += rows;
        Ticket.Probe?.AddRowsRead(rows);

        if (Stats is null)
            return;

        Stats.KvScanEntries += rows;
        Stats.RowsRead += rows;
    }
}
