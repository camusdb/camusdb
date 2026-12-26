
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Collections.Generic;
using System.Runtime.CompilerServices;
using CamusDB.Core.Catalogs.Models;
using CamusDB.Core.CommandsExecutor.Models;
using CamusDB.Core.Diagnostics;
using CamusDB.Core.Statistics;
using CamusDB.Core.Statistics.Models;
using CamusDB.Core.Storage.Kv;
using CamusDB.Core.Transactions;
using CamusDB.Core.Util.ObjectIds;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;

namespace CamusDB.Core.CommandsExecutor.Controllers;

/// <summary>
/// Implements <c>ANALYZE TABLE</c>: statistics collection with one scan of the whole table.
///
/// <para>The scan always reads every row, because row ids ascend with the insert time: the first N
/// rows of a table are its oldest ones. Statistics from them miss the recent values of each column
/// that grows with time, such as a creation date, and the filters on recent rows are the common
/// ones. <see cref="CamusDBOptions.StatsAnalyzeSampleRows"/> bounds the memory and not the scan. Up
/// to that many values per column, the statistics are exact. Past it, the histogram comes from a
/// uniform sample (<see cref="ReservoirSampler{T}"/>) and a distinct count from a sketch
/// (<see cref="DistinctCounter"/>). Row counts, index entry counts and bounds are always exact.</para>
///
/// One pass builds all statistics simultaneously:
///   • row count
///   • per-column min/max, NDV (exact up to the sample limit, then estimated) and equi-depth
///     histograms, for the analyzed columns: the leading column of every readable index, then the
///     other columns in declaration order up to <see cref="CamusDBOptions.StatsAnalyzeMaxColumns"/>
///     (<see cref="GetAnalyzedColumns"/>)
///   • per-composite-index-prefix key-tuple NDV
///   • per-index entry counts
///
/// The scan always runs under ANALYZE's own read-only snapshot rather than the caller's
/// transaction, so published statistics describe committed data only. That is also why a caller
/// with uncommitted writes is rejected up front (<see cref="CamusDBErrorCodes.AnalyzeRequiresNoPendingWrites"/>):
/// the statistics would not include the caller's own uncommitted rows, and nothing would tell the
/// caller. A script that inserts rows, runs ANALYZE and then commits would publish statistics that
/// miss every row it inserted. The refusal makes the caller commit first.
/// </summary>
internal sealed class TableAnalyzer
{
    // Rows between two checks of whether the baseline of a manual scan can settle.
    private const int SettleCheckRows = 1_000;

    private readonly StatisticsManager statistics;

    /// <summary>Configuration for this engine; injected, never ambient.</summary>
    private CamusDBOptions options;

    /// <summary>
    /// Swaps in a newly published configuration snapshot. Reference assignment is atomic and the
    /// record itself stays immutable; readers pin the field once at the top of an operation, so an
    /// in-flight operation keeps the snapshot it started with and a change takes effect at the
    /// next operation boundary.
    /// </summary>
    internal void ApplyOptions(CamusDBOptions next) => options = next;

    public TableAnalyzer(StatisticsManager statistics, CamusDBOptions options)
    {
        this.statistics = statistics;
        this.options = options;
    }

    internal async Task<QueryResultRow> AnalyzeAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        KvTransaction callerTxn,
        CancellationToken cancellationToken)
    {
        // The scan below runs under its own snapshot and reads committed data only, so it cannot see
        // the caller's uncommitted rows. Refuse instead of publishing statistics that silently miss
        // them. The scan does not stall on those writes: a snapshot read steps over the intents of a
        // transaction that has not started its commit, and this caller cannot start it while it is
        // blocked here.
        if (callerTxn.HasPendingWrites)
            throw new CamusDBException(
                CamusDBErrorCodes.AnalyzeRequiresNoPendingWrites,
                $"ANALYZE cannot run on transaction {callerTxn.UniqueId} because it has uncommitted writes; " +
                "commit or roll back before collecting statistics"
            );

        int sampleLimit = options.StatsAnalyzeSampleRows;
        int bucketCount = options.StatsHistogramBuckets;
        if (bucketCount < 1) bucketCount = 1;
        int topValueCount = Math.Max(0, options.StatsTopValues);

        // Capture the live counter baseline BEFORE pinning the scan snapshot (below), mirroring
        // AnalyzeBackgroundAsync. The reverse order has a systematic under-count: a row committed
        // between snapshot-pin and baseline-capture is inside the baseline but invisible to the
        // scan, so PublishAsync's `scanned − baseline` correction subtracts it from the live count.
        StatisticsManager.AnalyzeBaseline baseline =
            await statistics.CaptureAnalyzeBaselineAsync(database, table).ConfigureAwait(false);

        // Collect the analyzed columns and the composite index key-column groups.
        List<string> analyzedColumns = GetAnalyzedColumns(table, options.StatsAnalyzeMaxColumns);
        List<(string indexName, string[] keyColumns)> readableIndexes = GetReadableIndexes(table);

        // Per-column accumulators.
        Dictionary<string, DistinctCounter> distinctCounts = new(StringComparer.Ordinal);
        Dictionary<string, ColumnMinMax> minMax         = new(StringComparer.Ordinal);
        Dictionary<string, ReservoirSampler<ScalarBound>> valueSamples = new(StringComparer.Ordinal);
        
        // Per-index entry counts (non-null rows).
        Dictionary<string, long> indexCounts    = new(StringComparer.Ordinal);
        
        // Distinct counts of the composite key prefixes.
        Dictionary<string, DistinctCounter> keyDistinct    = new(StringComparer.Ordinal);

        // Scan under our own lock-free read-only snapshot (not the caller's transaction), like
        // the background path: statistics must reflect committed data — a scan inside a user
        // transaction would fold that transaction's uncommitted writes into globally published
        // stats — and the snapshot must be pinned AFTER the baseline capture above. The reads
        // are never folded into any validation set, so ANALYZE cannot abort foreground work.
        KvTransaction tx = database.Transactions.BeginReadOnly();
        Kommander.Time.HLCTimestamp analyzedAt = tx.ReadTimestamp;

        // A sample that never fills holds every value in scan order, so a column with no more values
        // than the limit gets the histogram of all its values.
        int sampleCapacity = sampleLimit > 0 ? sampleLimit : int.MaxValue;

        foreach (string col in analyzedColumns)
        {
            distinctCounts[col] = new(sampleLimit);
            // Each column has its own seed, so the columns do not keep the values of the same rows. The
            // seed is fixed, so a second ANALYZE of the same rows gives the same statistics and plans.
            valueSamples[col]   = new(sampleCapacity, seed: (ulong)(valueSamples.Count + 1) * 0x100000001B3UL);
        }

        foreach ((string indexName, string[] keyCols) in readableIndexes)
        {
            // Initialize a distinct-set for every composite prefix of length 2..N.
            // A WHERE col1=… AND col2=… query needs KeyNdv["col1,col2"] even when the index
            // has a third column — ANALYZE must emit all prefix lengths so the optimizer can look them up.
            for (int len = 2; len <= keyCols.Length; len++)
            {
                string sig = StatisticsManager.KeyTupleSignature(keyCols[..len]);
                keyDistinct.TryAdd(sig, new(sampleLimit));
            }

            indexCounts[indexName] = 0;
        }

        long rowCount   = 0;
        Dictionary<string, long> nullCounts = NullCounters(analyzedColumns);

        try
        {
            await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in
                table.Store.ScanRows(tx, cancellationToken: cancellationToken).ConfigureAwait(false))
            {
                cancellationToken.ThrowIfCancellationRequested();

                Dictionary<string, ColumnValue> row = RowEncoder.Decode(table.Schema, rowId, data.Span);
                rowCount++;

                if (rowCount % SettleCheckRows == 0)
                    await statistics.SettleAnalyzeBaselineAsync(database, table, baseline).ConfigureAwait(false);

                foreach (string col in analyzedColumns)
                {
                    if (!row.TryGetValue(col, out ColumnValue? val) || val.Type == ColumnType.Null)
                    {
                        nullCounts[col]++;
                        continue;
                    }

                    if (val.Type == ColumnType.Bool)
                        continue;

                    ScalarBound bound = ScalarBound.FromColumnValue(val);
                    UpdateMinMax(minMax, col, bound);
                    distinctCounts[col].Add(BoundKey(bound));

                    if (HasColumnStatistics(val.Type))
                        valueSamples[col].Add(bound);
                }

                // Index entry counts and composite-key NDV.
                foreach ((string indexName, string[] keyCols) in readableIndexes)
                {
                    // An index entry exists only when the first key column is non-null.
                    if (!row.TryGetValue(keyCols[0], out ColumnValue? firstVal) || firstVal.Type == ColumnType.Null)
                        continue;

                    indexCounts[indexName]++;

                    // Accumulate distinct tuple keys for every prefix length 2..N,
                    // mirroring the initialization above.
                    for (int len = 2; len <= keyCols.Length; len++)
                    {
                        string sig = StatisticsManager.KeyTupleSignature(keyCols[..len]);
                        string tupleKey = BuildTupleKey(row, keyCols[..len]);
                        keyDistinct[sig].Add(tupleKey);
                    }
                }
            }
        }
        finally
        {
            // A read-only snapshot holds no locks; always finalize so nothing leaks.
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }

        // --- Build result dicts ---

        Dictionary<string, long> columnNdv = new(StringComparer.Ordinal);
        foreach ((string col, DistinctCounter counter) in distinctCounts)
            columnNdv[col] = counter.Count;

        Dictionary<string, double> columnNullFraction = NullFractions(nullCounts, rowCount);

        Dictionary<string, long> keyNdv = new(StringComparer.Ordinal);
        foreach ((string sig, DistinctCounter counter) in keyDistinct)
            keyNdv[sig] = counter.Count;

        Dictionary<string, ColumnHistogram> histograms = new(StringComparer.Ordinal);
        bool isSampled = false;
        foreach ((string col, ReservoirSampler<ScalarBound> sample) in valueSamples)
        {
            if (sample.Items.Count == 0) continue;
            isSampled |= sample.Seen > sample.Items.Count;
            // The sample is not read again, so the sort in place is safe.
            histograms[col] = BuildEquiDepthHistogram(sample.Items, bucketCount, topValueCount);
        }

        // --- Persist ---

        // One atomic generation: merges any DML that committed during the scan, resets staleness, and
        // writes the whole blob in a single transaction.
        await statistics.PublishAsync(
            database, table,
            rowCount,
            minMax, indexCounts, histograms, columnNdv, keyNdv.Count > 0 ? keyNdv : null,
            baseline, analyzedAt,
            columnNullFraction: columnNullFraction
        ).ConfigureAwait(false);

        string status = isSampled
            ? $"analyzed {rowCount} rows (histograms from a sample of {sampleLimit} values per column)"
            : $"analyzed {rowCount} rows";

        return new(default, new Dictionary<string, ColumnValue>(StringComparer.OrdinalIgnoreCase)
        {
            { "table",   new(ColumnType.String, table.Name) },
            { "status",  new(ColumnType.String, status) },
            { "rows",    new(ColumnType.Integer64, rowCount) },
            { "columns", new(ColumnType.Integer64, (long)columnNdv.Count) },
        });
    }

    /// <summary>
    /// Bounded, throttled, lock-free background variant of <see cref="AnalyzeAsync"/> used by the
    /// automatic-analyze scheduler. Produces the same <see cref="Statistics.Models.TableStatistics"/>
    /// shape but with three hard guarantees that keep it from spiking resources or interfering with
    /// foreground work:
    ///
    /// <list type="bullet">
    ///   <item><b>Constant peak memory.</b> Histograms are built from a fixed-size
    ///   <see cref="ReservoirSampler{T}"/> and NDV from fixed-size <see cref="HyperLogLog"/> sketches,
    ///   so memory does not scale with table size. The samples are smaller than those of the manual path.
    ///   Row and index-entry counts stay exact (running integers, O(1) memory).</item>
    ///   <item><b>Throttled scan.</b> Rows are paced to <see cref="CamusDBOptions.AutoAnalyzeMaxRowsPerSecond"/>
    ///   with an inter-batch delay and cooperative yield, bounding CPU/IO. Foreground load lowers the rate
    ///   and does not stop the scan (<see cref="AutoAnalyzePacer"/>).</item>
    ///   <item><b>Resumes after a transient read error.</b> A page the store cannot serve for now does not
    ///   cost the rows read before it (<see cref="ResumableRowScan"/>).</item>
    ///   <item><b>Zero lock contention.</b> It opens its <em>own</em> read-only snapshot transaction
    ///   (no range locks, no read-set folding), so it can neither block nor abort a foreground
    ///   query/writer, and is never itself aborted. It must not reuse a caller's ambient transaction —
    ///   that is why this is a separate method, not a flag on <see cref="AnalyzeAsync"/>.</item>
    /// </list>
    ///
    /// <para><b>All-or-nothing.</b> Statistics are accumulated in bounded memory and persisted only
    /// after a complete scan. If <paramref name="cancellationToken"/> fires, the collection is switched
    /// off (<paramref name="stillEnabled"/> returns false), or leadership is lost
    /// (<paramref name="stillOwner"/> returns false), the scan aborts by throwing and nothing is
    /// persisted, so the table stays marked stale and is retried later — making the whole operation
    /// idempotent and safe to resume. Every abort but the cancelled token is an
    /// <see cref="AutoAnalyzeStoppedException"/> that names its reason.</para>
    /// </summary>
    /// <param name="analyzedAt">HLC timestamp of the sweep. It seeds the samples, so a run can be repeated.</param>
    /// <param name="stillOwner">Re-checked at each batch boundary and immediately before publishing;
    /// returning false (this node is no longer the elected owner) aborts the scan without persisting,
    /// so a former leader can never publish after losing its lease. Null disables the check (tests).</param>
    /// <param name="stillEnabled">Re-checked at each batch boundary; returning false (auto-analyze was
    /// switched off) aborts the scan, which at a reduced rate can have a long way to go. Null disables the
    /// check.</param>
    /// <param name="pacer">Sets the rate of the scan and counts its rows. The caller keeps it to report
    /// what a scan did, also when the scan threw. Null paces at the full rate.</param>
    internal async Task AnalyzeBackgroundAsync(
        DatabaseDescriptor database,
        TableDescriptor table,
        Kommander.Time.HLCTimestamp analyzedAt,
        Func<CancellationToken, ValueTask<bool>>? stillOwner,
        Func<bool>? stillEnabled,
        AutoAnalyzePacer? pacer,
        CancellationToken cancellationToken)
    {
        pacer ??= new();

        // Rows between successive leadership/load re-checks. Amortizes the (async) leadership probe
        // while still noticing a surge or a lost lease within a bounded number of rows mid-scan.
        int checkEveryRows = Math.Max(1, options.AutoAnalyzeOwnershipCheckRows);

        // Honor a per-table opt-out that landed on this node's descriptor after discovery selected it
        // (discovery already filters on the fresh meta blob; this covers the disable-during-sweep race).
        if (!table.Schema.AutoStatsCollectionEnabled)
            throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.OptedOut, "Auto-analyze not started: table opted out");

        int bucketCount = options.StatsHistogramBuckets;
        if (bucketCount < 1) bucketCount = 1;
        int topValueCount = Math.Max(0, options.StatsTopValues);

        int sampleCapacity = options.AutoAnalyzeHistogramSampleRows;
        if (sampleCapacity < 1) sampleCapacity = 1;

        int hllPrecision = options.AutoAnalyzeHllPrecision;
        if (hllPrecision is < 4 or > 16) hllPrecision = 11;

        List<string> analyzedColumns = GetAnalyzedColumns(table, options.StatsAnalyzeMaxColumns);
        List<(string indexName, string[] keyColumns)> readableIndexes = GetReadableIndexes(table);

        // Bounded accumulators — memory is fixed regardless of how many rows/distinct values exist.
        ulong reservoirSeed = SeedFor(database, table, analyzedAt);
        Dictionary<string, ColumnMinMax> minMax = new(StringComparer.Ordinal);
        Dictionary<string, HyperLogLog> columnHll = new(StringComparer.Ordinal);
        Dictionary<string, ReservoirSampler<ScalarBound>> valueSamples = new(StringComparer.Ordinal);
        Dictionary<string, HyperLogLog> keyHll = new(StringComparer.Ordinal);
        Dictionary<string, long> indexCounts = new(StringComparer.Ordinal);

        int colSeed = 0;
        foreach (string col in analyzedColumns)
        {
            columnHll[col]    = new(hllPrecision);
            // Vary each column's reservoir seed so columns don't share an identical retention pattern.
            valueSamples[col] = new(sampleCapacity, reservoirSeed + (ulong)(++colSeed) * 0x100000001B3UL);
        }

        foreach ((string indexName, string[] keyCols) in readableIndexes)
        {
            for (int len = 2; len <= keyCols.Length; len++)
            {
                string sig = StatisticsManager.KeyTupleSignature(keyCols[..len]);
                keyHll.TryAdd(sig, new(hllPrecision));
            }
            indexCounts[indexName] = 0;
        }

        // Capture the live counter baseline before pinning the scan snapshot so DML that commits
        // during the (throttled) scan is preserved at publication rather than clobbered.
        StatisticsManager.AnalyzeBaseline baseline =
            await statistics.CaptureAnalyzeBaselineAsync(database, table).ConfigureAwait(false);
        long rowCount = 0;
        Dictionary<string, long> nullCounts = NullCounters(analyzedColumns);

        // Open our own lock-free read-only snapshot. Under the serializable default this pins a
        // single HLC across every scan page (consistent), takes no range locks, and does not fold
        // reads into any transaction's validation set — so it cannot interfere with foreground work.
        KvTransaction tx = database.Transactions.BeginReadOnly();
        Kommander.Time.HLCTimestamp snapshotAt = tx.ReadTimestamp;

        // Bails out (without persisting) if auto-analyze was switched off, the node lost leadership, or the
        // table was opted out of automatic collection mid-scan.
        async ValueTask StopIfNotWantedAsync(CancellationToken ct)
        {
            if (stillEnabled is not null && !stillEnabled())
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.Disabled, "Auto-analyze aborted: switched off mid-scan");

            if (stillOwner is not null && !await stillOwner(ct).ConfigureAwait(false))
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.LeadershipLost, "Auto-analyze aborted: leadership lost");

            if (!table.Schema.AutoStatsCollectionEnabled)
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.OptedOut, "Auto-analyze aborted: table opted out mid-scan");
        }

        try
        {
            pacer.Start(options, baseline.RowCount);

            // A page the store cannot serve for now is read again in the same snapshot, after the last row
            // that arrived, so the rows counted so far stay valid.
            ConfiguredCancelableAsyncEnumerable<(ObjectIdValue rowId, ReadOnlyMemory<byte> data)> cursor = ResumableRowScan.ReadAsync(
                afterRowId => table.Store.ScanRows(tx, maxRows: null, afterRowId, cancellationToken),
                beforeRetry: async ct =>
                {
                    await StopIfNotWantedAsync(ct).ConfigureAwait(false);
                    pacer.ReadRetried();
                },
                cancellationToken: cancellationToken).ConfigureAwait(false);

            await foreach ((ObjectIdValue rowId, ReadOnlyMemory<byte> data) in cursor)
            {
                cancellationToken.ThrowIfCancellationRequested();

                Dictionary<string, ColumnValue> row = RowEncoder.Decode(table.Schema, rowId, data.Span);
                rowCount++;

                foreach (string col in analyzedColumns)
                {
                    if (!row.TryGetValue(col, out ColumnValue? val) || val.Type == ColumnType.Null)
                    {
                        nullCounts[col]++;
                        continue;
                    }

                    if (val.Type == ColumnType.Bool)
                        continue;

                    ScalarBound bound = ScalarBound.FromColumnValue(val);
                    UpdateMinMax(minMax, col, bound);
                    columnHll[col].Add(BoundKey(bound));

                    if (HasColumnStatistics(val.Type))
                        valueSamples[col].Add(bound);
                }

                foreach ((string indexName, string[] keyCols) in readableIndexes)
                {
                    if (!row.TryGetValue(keyCols[0], out ColumnValue? firstVal) || firstVal.Type == ColumnType.Null)
                        continue;

                    indexCounts[indexName]++;

                    for (int len = 2; len <= keyCols.Length; len++)
                    {
                        string sig = StatisticsManager.KeyTupleSignature(keyCols[..len]);
                        keyHll[sig].Add(BuildTupleKey(row, keyCols[..len]));
                    }
                }

                int delayMs = pacer.RowRead();

                // At each batch boundary, check that the scan is still wanted. Foreground load does not end
                // it: a scan that starts again from the first row whenever the node is busy never finishes on
                // a node that is always busy.
                if (rowCount % checkEveryRows == 0)
                {
                    await StopIfNotWantedAsync(cancellationToken).ConfigureAwait(false);

                    // The options of now, not those of the start: a lower cap must reach a scan that runs.
                    pacer.Refresh(options);

                    await statistics.SettleAnalyzeBaselineAsync(database, table, baseline).ConfigureAwait(false);
                }

                if (delayMs > 0)
                    await Task.Delay(delayMs, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            pacer.Stop();

            // A read-only snapshot holds no locks; finalizing it is a cheap no-op (or a bare rollback
            // for a promoted identity). Always finalize so nothing leaks even on cancellation.
            await database.Transactions.RollbackIfNotCompletedAsync(tx).ConfigureAwait(false);
        }

        // Reaching here means the scan completed without cancellation — safe to build and persist.
        Dictionary<string, long> columnNdv = new(StringComparer.Ordinal);
        foreach ((string col, HyperLogLog hll) in columnHll)
            columnNdv[col] = hll.Estimate();

        Dictionary<string, double> columnNullFraction = NullFractions(nullCounts, rowCount);

        Dictionary<string, long> keyNdv = new(StringComparer.Ordinal);
        foreach ((string sig, HyperLogLog hll) in keyHll)
            keyNdv[sig] = hll.Estimate();

        Dictionary<string, ColumnHistogram> histograms = new(StringComparer.Ordinal);
        foreach ((string col, ReservoirSampler<ScalarBound> sampler) in valueSamples)
        {
            if (sampler.Items.Count == 0) continue;
            // Build the histogram over the bounded sample. Bucket boundaries and cumulative
            // fractions are sample-invariant; the estimator scales them by the exact RowCount below.
            histograms[col] = BuildEquiDepthHistogram([.. sampler.Items], bucketCount, topValueCount);
        }

        // Publish under a cluster-visible per-table fence so that, during a failover, exactly one node
        // writes the new generation. The scan itself was lock-free (no foreground interference); the
        // fence is taken only for the brief publish. An exclusive lock on the analyze key excludes every
        // other node, and re-confirming ownership *under* the lock guarantees a former leader that lost
        // its lease mid-scan aborts here instead of publishing. A node that cannot take the fence
        // (another node holds it) or is no longer the owner throws — nothing is persisted, so the table
        // stays stale and is retried by the current owner.
        // Background priority: publishing refreshed statistics is maintenance and should yield to
        // user traffic at the door. Note the analyze *scan* is not gated at all — it runs on a
        // zero-identity snapshot with no coordinator session — so this brief publish is the only
        // part of auto-analyze the admission gate ever sees. What actually bounds the scan's impact
        // is its row-rate cap and foreground-load backoff, not this tag.
        KvTransaction fenceTx = await database.Transactions.BeginAsync(
            CamusIsolationLevel.ReadCommitted, CamusTransactionMode.ReadWrite,
            priority: TransactionPriority.Background).ConfigureAwait(false);
        try
        {
            string fenceKey = $"{database.Id}/meta/analyze:{table.Id}";
            (KeyValueResponseType lockType, _, _, _) = await database.Kahuna.Kahuna.LocateAndTryAcquireExclusiveLock(
                fenceTx.TransactionId, fenceKey, 0, KeyValueDurability.Persistent, cancellationToken,
                coordinatorKey: fenceTx.CoordinatorKey, operationId: TransactionOperationId.NewRandom()).ConfigureAwait(false);

            if (lockType != KeyValueResponseType.Locked)
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.FenceHeld, "Auto-analyze fence held by another node");

            if (stillOwner is not null && !await stillOwner(cancellationToken).ConfigureAwait(false))
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.LeadershipLost, "Auto-analyze aborted before publish: leadership lost");

            // Final opt-out fence: a SET (... = false) that committed during the scan must prevent
            // publication, so the scheduler never publishes statistics for a now-disabled table.
            if (!table.Schema.AutoStatsCollectionEnabled)
                throw new AutoAnalyzeStoppedException(ServerDiagnostics.Tags.AutoAnalyzeOutcome.OptedOut, "Auto-analyze aborted before publish: table opted out");

            // One atomic generation that merges any DML committed during the scan and resets staleness.
            // It carries the time of the scan's snapshot: the sweep can be minutes older, and the other
            // nodes compare this time with that of their unwritten changes.
            await statistics.PublishAsync(
                database, table,
                rowCount,
                minMax, indexCounts, histograms, columnNdv, keyNdv.Count > 0 ? keyNdv : null,
                baseline, snapshotAt,
                columnNullFraction: columnNullFraction
            ).ConfigureAwait(false);

            await database.Transactions.CommitAsync(fenceTx).ConfigureAwait(false); // releases the fence
        }
        catch
        {
            await database.Transactions.RollbackIfNotCompletedAsync(fenceTx).ConfigureAwait(false);
            throw;
        }
    }

    // Stable per-(table, run) seed so a reservoir sample is reproducible for a given snapshot.
    private static ulong SeedFor(DatabaseDescriptor database, TableDescriptor table, Kommander.Time.HLCTimestamp analyzedAt)
    {
        ulong seed = 1469598103934665603UL;
        foreach (char c in database.Id) seed = (seed ^ c) * 1099511628211UL;
        foreach (char c in (table.Id ?? "")) seed = (seed ^ c) * 1099511628211UL;
        seed ^= (ulong)analyzedAt.L * 0x9E3779B97F4A7C15UL;
        seed ^= (ulong)analyzedAt.C;
        return seed;
    }

    // --- Private helpers ---

    /// <summary>
    /// The columns one scan collects statistics for: the leading column of every readable index,
    /// then the other columns of the schema in declaration order, up to <paramref name="maxColumns"/>
    /// columns in all. The indexed columns are never cut by the cap, so an index keeps the bounds and
    /// the distinct count its scans are priced with. A column of a type without a total order or a
    /// single value key (boolean, byte string, array) is skipped: the estimator has no filter
    /// estimate for it.
    /// </summary>
    private static List<string> GetAnalyzedColumns(TableDescriptor table, int maxColumns)
    {
        List<string> columns = GetIndexedColumns(table);
        HashSet<string> seen = new(columns, StringComparer.Ordinal);

        foreach (TableColumnSchema column in table.Schema.Columns ?? [])
        {
            if (columns.Count >= maxColumns)
                break;

            if (!seen.Add(column.Name) || !HasColumnStatistics(column.Type))
                continue;

            columns.Add(column.Name);
        }

        return columns;
    }

    /// <summary>
    /// The types with a value key and a total order, the ones a filter estimate can read. It selects
    /// the columns a scan analyzes and the values that go into the sample of the histogram and of the
    /// most common values. One list serves both, so a type that gets a distinct count and bounds also
    /// gets a histogram. The estimate of an equality on a common value reads the histogram.
    /// </summary>
    private static bool HasColumnStatistics(ColumnType type) => type is
        ColumnType.Integer64 or ColumnType.Float64 or ColumnType.Float32 or ColumnType.String or
        ColumnType.Id or ColumnType.Date or ColumnType.DateTime or ColumnType.Uuid or ColumnType.Numeric;

    private static List<string> GetIndexedColumns(TableDescriptor table)
    {
        HashSet<string> cols = new(StringComparer.Ordinal);
        
        if (table.Indexes is null) 
            return [];
        
        foreach (KeyValuePair<string, TableIndexSchema> kv in table.Indexes)
        {
            if (!SchemaElementStateRules.IsReadable(kv.Value)) 
                continue;

            // A leading expression has a hidden key name, not a column: no column statistics.
            if (kv.Value.Columns is { Length: > 0 } && kv.Value.ExpressionAt(0) is null)
                cols.Add(kv.Value.Columns[0]);
        }
        
        return [.. cols];
    }

    private static List<(string indexName, string[] keyColumns)> GetReadableIndexes(TableDescriptor table)
    {
        List<(string, string[])> result = new();
        
        if (table.Indexes is null) 
            return result;
        
        foreach (KeyValuePair<string, TableIndexSchema> kv in table.Indexes)
        {
            if (!SchemaElementStateRules.IsReadable(kv.Value)) 
                continue;

            // An expression index has hidden key names that no decoded row holds, so its key
            // distinct counts are not collected; the estimator uses its defaults for it.
            if (kv.Value.Columns is { Length: > 0 } && !kv.Value.HasExpressions)
                result.Add((kv.Key, kv.Value.Columns));
        }
        return result;
    }

    private static void UpdateMinMax(Dictionary<string, ColumnMinMax> minMax, string col, ScalarBound bound)
    {
        if (!minMax.TryGetValue(col, out ColumnMinMax? mm))
        {
            minMax[col] = new() { Min = bound, Max = bound };
            return;
        }
        
        if (mm.Min is null || bound.CompareTo(mm.Min) < 0) 
            mm.Min = bound;
        
        if (mm.Max is null || bound.CompareTo(mm.Max) > 0) 
            mm.Max = bound;
    }

    private static string BoundKey(ScalarBound b) => b.Type switch
    {
        ColumnType.Integer64 => b.LongValue.ToString(),
        // The canonical value, so -0 and 0 count as one value, and every NaN as one, as `=` treats them.
        ColumnType.Float64   => FloatMath.Canonical(b.FloatValue).ToString("R", System.Globalization.CultureInfo.InvariantCulture),
        ColumnType.Float32   => FloatMath.Canonical(b.FloatValue).ToString("R", System.Globalization.CultureInfo.InvariantCulture),
        ColumnType.String    => b.StrValue ?? "",
        ColumnType.Id        => b.StrValue ?? "",
        ColumnType.Date      => b.LongValue.ToString(),
        ColumnType.DateTime  => b.LongValue.ToString(),
        // Both halves: a Uuid or a NUMERIC that differs only in UuidHigh is a distinct value.
        _                    => b.Type + ":" + b.UuidHigh + ":" + b.LongValue,
    };

    /// <summary>One NULL counter per analyzed column, so a column that is never NULL still gets a share of 0.</summary>
    private static Dictionary<string, long> NullCounters(IEnumerable<string> analyzedColumns)
    {
        Dictionary<string, long> counters = new(StringComparer.Ordinal);
        foreach (string col in analyzedColumns)
            counters[col] = 0;
        return counters;
    }

    /// <summary>The NULL share of each analyzed column over the scanned rows; 0 for every column of an empty table.</summary>
    private static Dictionary<string, double> NullFractions(Dictionary<string, long> nullCounts, long rowCount)
    {
        Dictionary<string, double> fractions = new(nullCounts.Count, StringComparer.Ordinal);
        foreach ((string col, long nulls) in nullCounts)
            fractions[col] = rowCount > 0 ? Math.Clamp((double)nulls / rowCount, 0.0, 1.0) : 0.0;
        return fractions;
    }

    private static string BuildTupleKey(Dictionary<string, ColumnValue> row, string[] keyCols)
    {
        System.Text.StringBuilder sb = new();
        
        for (int i = 0; i < keyCols.Length; i++)
        {
            if (i > 0) 
                sb.Append('\x1F'); // unit-separator, not in SQL identifiers
            
            if (row.TryGetValue(keyCols[i], out ColumnValue? v) && v.Type != ColumnType.Null)
                sb.Append(BoundKey(ScalarBound.FromColumnValue(v)));
        }
        
        return sb.ToString();
    }

    /// <summary>
    /// The equi-depth histogram of <paramref name="values"/> (sorted in place) with
    /// <paramref name="bucketCount"/> buckets, plus the list of its most common values
    /// (<see cref="ColumnHistogram.TopValues"/>, at most <paramref name="topValueCount"/>; none
    /// when 0). The buckets price ranges; the list prices an equality on a common value and a join
    /// between two columns skewed on the same values, which the buckets resolve only for a value
    /// that fills a whole bucket.
    /// </summary>
    private static ColumnHistogram BuildEquiDepthHistogram(List<ScalarBound> values, int bucketCount, int topValueCount)
    {
        values.Sort((a, b) => a.CompareTo(b));

        long total = values.Count;
        int bucketsActual = Math.Min(bucketCount, (int)total);
        int bucketSize = (int)Math.Ceiling((double)total / bucketsActual);

        List<ColumnHistogramBucket> buckets = new(bucketsActual);

        // Iterate by bucket index so the last bucket always ends at total-1, even when total
        // is not a multiple of bucketSize. The previous index-stepping loop stopped short of
        // the tail, leaving a partial run unrepresented and the last UpperBound below the max.
        for (int k = 0; k < bucketsActual; k++)
        {
            int start = k * bucketSize;
            if (start > (int)total - 1) break;
            int end   = Math.Min((k + 1) * bucketSize - 1, (int)total - 1);

            HashSet<string> distinct = new(StringComparer.Ordinal);
            for (int j = start; j <= end; j++)
                distinct.Add(BoundKey(values[j]));

            buckets.Add(new()
            {
                UpperBound       = values[end],
                CumulativeRows   = end + 1,
                DistinctInBucket = distinct.Count,
            });
        }

        // Guarantee the last bucket's CumulativeRows equals TotalRows in case rounding
        // caused end+1 to be one short of total.
        if (buckets.Count > 0)
            buckets[^1].CumulativeRows = total;

        // The observed minimum is the first bucket's lower boundary — without it the first
        // bucket cannot be interpolated (values inside it would estimate ~0 rows).
        return new()
        {
            Buckets   = buckets,
            TotalRows = total,
            MinValue  = total > 0 ? values[0] : null,
            TopValues = CollectTopValues(values, topValueCount),
        };
    }

    /// <summary>
    /// The most common values of <paramref name="sorted"/> (ascending), at most <paramref name="limit"/>,
    /// in ascending value order. Every value when the column has no more distinct values than the
    /// limit, so a low-cardinality column (a status, a kind) is described exactly; otherwise the
    /// values that hold at least two rows and more than 1.25 times the average rows per value, the
    /// most common first, the rule PostgreSQL uses for its most-common-value list, so a column whose
    /// values are all about as common lists nothing and keeps the uniform model. Null when the limit
    /// is 0 or no value qualifies.
    /// </summary>
    private static List<ColumnTopValue>? CollectTopValues(List<ScalarBound> sorted, int limit)
    {
        if (limit <= 0 || sorted.Count == 0)
            return null;

        // One pass over the runs of equal values: count them, and keep the runs of two rows or
        // more as candidates, so a unique column does not materialize a run per row.
        int runCount = 0;
        List<(int Start, int Length)> candidates = [];
        int runStart = 0;

        for (int i = 1; i <= sorted.Count; i++)
        {
            if (i < sorted.Count && sorted[i].CompareTo(sorted[runStart]) == 0)
                continue;

            runCount++;
            int length = i - runStart;
            if (length >= 2)
                candidates.Add((runStart, length));

            runStart = i;
        }

        List<(int Start, int Length)> chosen;

        if (runCount <= limit)
        {
            // Every value fits: the exact distribution, singletons included.
            chosen = new(runCount);
            runStart = 0;
            for (int i = 1; i <= sorted.Count; i++)
            {
                if (i < sorted.Count && sorted[i].CompareTo(sorted[runStart]) == 0)
                    continue;

                chosen.Add((runStart, i - runStart));
                runStart = i;
            }
        }
        else
        {
            double threshold = 1.25 * sorted.Count / runCount;
            candidates.RemoveAll(run => run.Length <= threshold);
            if (candidates.Count == 0)
                return null;

            // The most common first; ties by position, so the order is deterministic.
            candidates.Sort((a, b) => b.Length != a.Length ? b.Length.CompareTo(a.Length) : a.Start.CompareTo(b.Start));
            if (candidates.Count > limit)
                candidates.RemoveRange(limit, candidates.Count - limit);

            candidates.Sort((a, b) => a.Start.CompareTo(b.Start));
            chosen = candidates;
        }

        List<ColumnTopValue> top = new(chosen.Count);
        foreach ((int start, int length) in chosen)
            top.Add(new ColumnTopValue { Value = sorted[start], Rows = length });

        return top;
    }
}
