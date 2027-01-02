
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using Kahuna;
using Kahuna.Server.KeyValues;
using Kahuna.Shared.KeyValue;
using Kommander.Time;
using CamusDB.Core.Storage.Kv;

namespace CamusDB.Core.Cache;

/// <summary>The answer of the check of a strict entry.</summary>
internal enum StrictValidation
{
    /// <summary>No key that the entry depends on changed since its snapshot.</summary>
    Valid,

    /// <summary>A key changed, appeared or went, or a write of it was in progress.</summary>
    Stale,

    /// <summary>
    /// The entry depends on more keys than <see cref="CamusDBOptions.QueryResultCacheStrictValidationMaxKeys"/>, so
    /// nothing is known about it. A new entry of the statement would give the same answer.
    /// </summary>
    LimitReached
}

/// <summary>
/// Compares a strict entry with the committed state of the store, before its rows are returned.
///
/// <para>The tables and the indexes of the entry are not checked here. Every hit checks them, strict or not
/// (<see cref="CatalogDependencyCheck"/>). That check must pass first: the range of a dropped index holds no
/// new key, so this check would accept it.</para>
///
/// <para><b>What is read.</b> A key that changed or appeared after the snapshot of the entry has a later
/// <c>LastModified</c>. A key that went leaves nothing, so the entry names the key of each row that it rests on.</para>
/// <list type="number">
///   <item><description>
///     The rows that the statement found through an index: each row key, in batches. An absent key is a deleted row.
///   </description></item>
///   <item><description>
///     The indexes: only the intervals that the statement read (<see cref="QueryDependencySet.IndexReads"/>), in
///     batches. This finds a row that joined the interval. A row that left it has a changed or absent row key.
///   </description></item>
///   <item><description>
///     The rows of a table that the statement scanned: all of them. The row keys of the entry are compared with the
///     keys of the scan, so they need no read of their own.
///   </description></item>
/// </list>
///
/// <para><b>Cost.</b> It follows the keys that the statement read. A lookup costs two small reads. A table scan costs
/// another table scan with its values, because Kahuna has no scan that returns the keys alone.</para>
///
/// <para><b>One moment.</b> Every read of a check is made at one time, which the caller takes from the clock after it
/// found the entry, as a live statement takes its snapshot. A read of the latest values is not enough. The reads run
/// one after the other, and a key that is added and deleted between two of them leaves nothing to find. The check could
/// then accept a result that was wrong during the whole check. A read at a time also waits for a commit in progress
/// that can be at or below it.</para>
///
/// <para><b>The limit of keys.</b> Each key that the store returns counts, and a read that finds nothing counts as one
/// key. The entry itself gives the least number of keys that its check must read, so an entry that is above the limit
/// is refused before the first read. Each later read asks for what is left of the limit, plus one key for a scan,
/// which needs it to see that there are more. When more than one page is left, a scan can read up to one page above
/// the limit.</para>
///
/// <para><b>A read that the store cannot answer.</b> The entry is then treated as stale. The statement runs live, and
/// that run gives the rows or the error. Damaged data is always an error.</para>
/// </summary>
internal static class StrictValidator
{
    private const int ScanPageSize = 256;

    /// <summary>
    /// The most keys of one interval that a batch returns. A longer interval continues with a scan.
    /// </summary>
    private const int KeysPerInterval = 16;

    /// <param name="readAt">
    /// The time at which the check reads, taken from the clock after the entry was found. It is then above the snapshot
    /// of the entry, and at or above every commit that this node knew when the statement began. With no time the entry
    /// cannot be checked, and the answer is <see cref="StrictValidation.Stale"/>.
    /// </param>
    internal static async Task<StrictValidation> ValidateAsync(
        CachedQueryResult result,
        QueryDependencySet deps,
        HLCTimestamp readAt,
        CamusDBOptions options,
        IKahuna kahuna,
        CancellationToken ct)
    {
        if (readAt.IsNull())
            return StrictValidation.Stale;

        try
        {
            return await ReadAsync(
                new Check(kahuna, result.CachedAt, readAt, options.QueryResultCacheStrictValidationMaxKeys, ct), deps).ConfigureAwait(false);
        }
        catch (CamusDBException ex) when (ex.Code is CamusDBErrorCodes.TransactionMustRetry or CamusDBErrorCodes.SnapshotTooOld)
        {
            return StrictValidation.Stale;
        }
    }

    private static async Task<StrictValidation> ReadAsync(Check check, QueryDependencySet deps)
    {
        Dictionary<string, HashSet<string>> rowsOfScans = new(StringComparer.Ordinal);

        foreach (string bucket in deps.RangeDeps)
        {
            if (!deps.IndexReads.ContainsKey(bucket))
                rowsOfScans.TryAdd(bucket, new(StringComparer.Ordinal));
        }

        Dictionary<string, HashSet<string>>.AlternateLookup<ReadOnlySpan<char>> scanOf = rowsOfScans.GetAlternateLookup<ReadOnlySpan<char>>();

        Dictionary<string, List<string>> rowsOfIndexReads = new(StringComparer.Ordinal);
        Dictionary<string, List<string>>.AlternateLookup<ReadOnlySpan<char>> rowsOf = rowsOfIndexReads.GetAlternateLookup<ReadOnlySpan<char>>();

        foreach (string rowKey in deps.PointDeps)
        {
            ReadOnlySpan<char> bucket = QueryResultCache.KeyspaceBucketOf(rowKey);

            if (scanOf.TryGetValue(bucket, out HashSet<string>? scanned))
                scanned.Add(rowKey);
            else if (rowsOf.TryGetValue(bucket, out List<string>? rows))
                rows.Add(rowKey);
            else
                rowsOf[bucket] = [rowKey];
        }

        if (!check.CanRead(LeastKeysOf(deps, rowsOfScans, rowsOfIndexReads)))
            return StrictValidation.LimitReached;

        StrictValidation answer = StrictValidation.Valid;

        foreach (List<string> rows in rowsOfIndexReads.Values)
        {
            if (answer == StrictValidation.Valid)
                answer = await check.RowsAsync(rows).ConfigureAwait(false);
        }

        foreach ((string bucket, IReadOnlyList<KeyInterval> intervals) in deps.IndexReads)
        {
            if (answer == StrictValidation.Valid)
                answer = await check.IntervalsAsync(bucket, intervals).ConfigureAwait(false);
        }

        foreach ((string bucket, HashSet<string> expected) in rowsOfScans)
        {
            if (answer == StrictValidation.Valid)
                answer = await check.ScanAsync(bucket, default, expected).ConfigureAwait(false);
        }

        return answer;
    }

    /// <summary>
    /// The least number of keys that a check which ends with <see cref="StrictValidation.Valid"/> reads: each row key,
    /// one key for each interval, and for each scan the rows that it must find.
    /// </summary>
    private static long LeastKeysOf(
        QueryDependencySet deps, Dictionary<string, HashSet<string>> rowsOfScans, Dictionary<string, List<string>> rowsOfIndexReads)
    {
        long keys = 0;

        foreach (List<string> rows in rowsOfIndexReads.Values)
            keys += rows.Count;

        foreach (IReadOnlyList<KeyInterval> intervals in deps.IndexReads.Values)
            keys += intervals.Count;

        foreach (HashSet<string> rows in rowsOfScans.Values)
            keys += Math.Max(1, rows.Count);

        return keys;
    }

    /// <summary>One check, with the keys that are left of its limit.</summary>
    private sealed class Check(IKahuna kahuna, HLCTimestamp snapshot, HLCTimestamp readAt, int maxKeys, CancellationToken ct)
    {
        private long keysLeft = maxKeys;

        internal bool CanRead(long keys) => keys <= keysLeft;

        /// <summary>Takes <paramref name="keys"/> from the limit. False when fewer are left.</summary>
        private bool TryCount(int keys) => (keysLeft -= keys) >= 0;

        /// <param name="rows">Row keys of one table. Kahuna refuses a batch with the keys of several key spaces.</param>
        internal async Task<StrictValidation> RowsAsync(List<string> rows)
        {
            for (int offset = 0; offset < rows.Count; offset += KvStoreConstants.ProbeBatchMaxKeys)
            {
                List<string> batch = rows.GetRange(offset, Math.Min(KvStoreConstants.ProbeBatchMaxKeys, rows.Count - offset));

                if (!TryCount(batch.Count))
                    return StrictValidation.LimitReached;

                KeyValueProbeResult[]? answers = await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryProbeMany(
                        HLCTimestamp.Zero, readAt, batch, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct),
                    ct).ConfigureAwait(false);

                if (answers is null || answers.Length != batch.Count)
                    return StrictValidation.Stale;

                foreach (KeyValueProbeResult answer in answers)
                {
                    KahunaRetryPolicy.ThrowIfReadRefused(answer.Type);

                    if (answer is not { Type: KeyValueResponseType.Get, Entry: { } entry } || entry.LastModified > snapshot)
                        return StrictValidation.Stale;
                }
            }

            return StrictValidation.Valid;
        }

        internal async Task<StrictValidation> IntervalsAsync(string bucket, IReadOnlyList<KeyInterval> intervals)
        {
            for (int offset = 0; offset < intervals.Count; offset += KvStoreConstants.ProbeBatchMaxKeys)
            {
                KeyValueProbeRange[] batch = new KeyValueProbeRange[Math.Min(KvStoreConstants.ProbeBatchMaxKeys, intervals.Count - offset)];

                if (!CanRead(batch.Length))
                    return StrictValidation.LimitReached;

                // All the intervals together cannot return more keys than are left.
                int keysPerInterval = (int)Math.Min(KeysPerInterval, keysLeft / batch.Length);

                for (int i = 0; i < batch.Length; i++)
                {
                    KeyInterval interval = intervals[offset + i];
                    batch[i] = new(interval.Start, interval.StartInclusive, interval.End, interval.EndInclusive, keysPerInterval);
                }

                KeyValueProbeRangeResult[]? answers = await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryProbeManyRanges(
                        HLCTimestamp.Zero, readAt, bucket, batch, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct),
                    ct).ConfigureAwait(false);

                if (answers is null || answers.Length != batch.Length)
                    return StrictValidation.Stale;

                // The whole batch is here, so a change in it is found before a scan costs more reads.
                foreach (KeyValueProbeRangeResult answer in answers)
                {
                    KahunaRetryPolicy.ThrowIfReadRefused(answer.Type);

                    if (answer.Type is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist) || HasChange(answer.Items))
                        return StrictValidation.Stale;

                    if (!TryCount(Math.Max(1, answer.Items.Count)))
                        return StrictValidation.LimitReached;
                }

                for (int i = 0; i < batch.Length; i++)
                {
                    if (!answers[i].HasMore)
                        continue;

                    KeyInterval rest = intervals[offset + i];

                    if (answers[i].ResumeKey is { } resumeKey)
                        rest = rest with { Start = resumeKey, StartInclusive = false };

                    StrictValidation answer = await ScanAsync(bucket, rest, expected: null).ConfigureAwait(false);

                    if (answer != StrictValidation.Valid)
                        return answer;
                }
            }

            return StrictValidation.Valid;
        }

        private bool HasChange(List<(string Key, ReadOnlyKeyValueEntry Entry)> items)
        {
            foreach ((string _, ReadOnlyKeyValueEntry entry) in items)
            {
                if (entry.LastModified > snapshot)
                    return true;
            }

            return false;
        }

        /// <param name="bucket">The key space that is read.</param>
        /// <param name="interval">The part of it. The default is the whole key space.</param>
        /// <param name="expected">The keys that the scan must find, or null. The scan removes them from the set.</param>
        internal async Task<StrictValidation> ScanAsync(string bucket, KeyInterval interval, HashSet<string>? expected)
        {
            int pageSize = (int)Math.Min(ScanPageSize, keysLeft + 1);

            await using IAsyncEnumerator<(string Key, ReadOnlyKeyValueEntry Entry)> entries = kahuna.LocateAndScanRange(
                HLCTimestamp.Zero, bucket, interval.Start, interval.StartInclusive, interval.End, interval.EndInclusive,
                pageSize, readAt, KeyValueDurability.Persistent, ct).GetAsyncEnumerator(ct);

            while (await KvScanFailure.MoveNextAsync(entries, bucket, ct).ConfigureAwait(false))
            {
                if (!TryCount(1))
                    return StrictValidation.LimitReached;

                if (entries.Current.Entry.LastModified > snapshot)
                    return StrictValidation.Stale;

                expected?.Remove(entries.Current.Key);
            }

            return expected is { Count: > 0 } ? StrictValidation.Stale : StrictValidation.Valid;
        }
    }
}
