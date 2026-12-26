
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using System.Text.Json.Serialization;
using Kommander.Time;

namespace CamusDB.Core.Statistics.Models;

/// <summary>
/// Lightweight advisory statistics for one table. Persisted to Kahuna KV after each DML
/// and reloaded on database open. All values are best-effort estimates — consumers must
/// treat them as hints and never rely on them for correctness.
///
/// <see cref="RowCount"/> tracked and persisted.
/// </summary>
public sealed class TableStatistics
{
    /// <summary>
    /// Approximate number of rows in the table.
    /// <c>-1</c> means the count has never been recorded (treat as unknown).
    /// ANALYZE counts every row, also on a table whose histograms it builds from a sample.
    /// </summary>
    [JsonPropertyName("rowCount")]
    public long RowCount { get; set; } = -1;

    /// <summary>
    /// Approximate entry counts per index (key = index name).
    /// Incremented on inserts, decremented on deletes (approximate — null-column entries
    /// may differ slightly from reality). Null when no DML has been tracked yet.
    /// </summary>
    [JsonPropertyName("indexCounts")]
    public Dictionary<string, long>? IndexEntryCounts { get; set; }

    /// <summary>
    /// Per-column running min/max observed across inserts and updates.
    /// Key = column key (<see cref="ColumnKeyForm"/>); value = <see cref="ColumnMinMax"/> with typed <see cref="ScalarBound"/>
    /// fields. Only indexed columns are tracked; unindexed columns are absent from this dict.
    /// May drift stale on deletes (drift is acceptable — conservative estimates are safe).
    /// </summary>
    [JsonPropertyName("colStats")]
    public Dictionary<string, ColumnMinMax>? ColumnStats { get; set; }

    /// <summary>
    /// Per-column equi-depth histograms built by <c>ANALYZE TABLE</c>.
    /// Key = column key (<see cref="ColumnKeyForm"/>); value = histogram with equi-depth buckets.
    /// Null when ANALYZE has not been run yet. Not maintained incrementally on DML.
    /// </summary>
    [JsonPropertyName("histograms")]
    public Dictionary<string, ColumnHistogram>? Histograms { get; set; }

    /// <summary>
    /// Approximate distinct-value counts per column (NDV), built by <c>ANALYZE TABLE</c>.
    /// Key = column key (<see cref="ColumnKeyForm"/>); value = approximate NDV. Null when ANALYZE has not been run.
    /// </summary>
    [JsonPropertyName("columnNdv")]
    public Dictionary<string, long>? ColumnNdv { get; set; }

    /// <summary>
    /// Approximate distinct-value counts for multi-column key tuples (composite-index prefixes),
    /// built by <c>ANALYZE TABLE</c>. Key = comma-joined column keys (<see cref="ColumnKeyForm"/>) in index-key order
    /// (see <see cref="StatisticsManager.KeyTupleSignature"/>). Null when not available.
    /// </summary>
    [JsonPropertyName("keyNdv")]
    public Dictionary<string, long>? KeyNdv { get; set; }

    /// <summary>
    /// The share of the rows in which the column is NULL, per analyzed column, counted by
    /// <c>ANALYZE TABLE</c> over the rows it scanned. A NULL join key matches nothing and probes
    /// nothing, so the join estimate and the probe count of a lookup join scale by the non-null
    /// share; a cast table whose character column is NULL in half the rows joins the characters at
    /// half its size. Null on a blob written before this field existed or before ANALYZE ran; the
    /// estimates then assume no NULLs, as before.
    /// </summary>
    [JsonPropertyName("colNullFrac")]
    public Dictionary<string, double>? ColumnNullFraction { get; set; }

    /// <summary>
    /// Number of row mutations (inserts + updates + deletes) observed since the last
    /// <c>ANALYZE</c> completed. Drives automatic-analyze staleness: when it grows past a
    /// fraction of <see cref="RowCount"/> the table's histograms/NDV are considered stale and a
    /// background <c>ANALYZE</c> is scheduled. Reset (minus concurrent churn) when an ANALYZE
    /// succeeds. Persisted so staleness survives a restart. See <c>docs/query-planner.md</c>.
    /// </summary>
    [JsonPropertyName("mutSinceAnalyze")]
    public long MutationsSinceAnalyze { get; set; }

    /// <summary>
    /// HLC timestamp of the snapshot the last successful <c>ANALYZE</c> read, or the default
    /// (zero) timestamp when the table has never been analyzed. It orders the analyses of several nodes:
    /// a node takes over the histograms, distinct counts and NULL shares of the later one. It also tells a
    /// node which of its unwritten row changes that scan counted already. Staleness decisions use
    /// <see cref="MutationsSinceAnalyze"/> and not this time.
    /// </summary>
    [JsonPropertyName("lastAnalyzedAt")]
    public HLCTimestamp LastAnalyzedAt { get; set; }

    /// <summary>
    /// The <c>ContentsGeneration</c> of the relation these counters describe. Zero on a blob written
    /// before this field existed, which is also the generation of every relation whose contents were
    /// never replaced — so old blobs keep matching their tables.
    ///
    /// <para>Statistics are keyed by the relation's identity, and a <c>TRUNCATE</c> or a
    /// materialized-view refresh keeps that identity while replacing every row underneath it. Without
    /// this field the blob would survive the swap and describe a distribution that no longer exists —
    /// and it would be believed, because nothing else about the relation looks different. A blob whose
    /// generation does not match the live relation is ignored, not corrected: the correct row count
    /// for a generation nobody has measured is "unknown", not the previous one's.</para>
    /// </summary>
    [JsonPropertyName("contentsGen")]
    public long ContentsGeneration { get; set; }

    /// <summary>The value of <see cref="ColumnKeyForm"/> for a blob keyed by column id.</summary>
    public const int ColumnIdKeys = 1;

    /// <summary>
    /// How the per-column maps are keyed. 0, on a blob written before column-id keys, means column
    /// names; <see cref="ColumnIdKeys"/> means the keys of <see cref="StatisticsColumnKeys"/>. A reader
    /// brings a name-keyed blob to the id form with the live layout
    /// (<see cref="StatisticsColumnKeys.Normalize"/>). <see cref="IndexEntryCounts"/> stays keyed by
    /// index name in both forms.
    /// </summary>
    [JsonPropertyName("colKeys")]
    public int ColumnKeyForm { get; set; }
}
