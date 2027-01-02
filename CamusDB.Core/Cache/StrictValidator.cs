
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
/// Compares a strict entry with the latest committed state of the store, before its rows are returned.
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
/// <para><b>One moment.</b> The reads run one after the other, with no transaction. When each of them finds no change,
/// all the keys had the state of the entry at the time of the first read.</para>
/// </summary>
internal static class StrictValidator
{
    private const int ScanPageSize = 256;

    /// <summary>
    /// The keys of one interval that a batch returns. A longer interval continues with a scan, which stops at the key
    /// limit.
    /// </summary>
    private const int KeysPerInterval = 16;

    internal static async Task<StrictValidation> ValidateAsync(
        CachedQueryResult result,
        QueryDependencySet deps,
        CamusDBOptions options,
        IKahuna kahuna,
        CancellationToken ct)
    {
        Check check = new(kahuna, result.CachedAt, options.QueryResultCacheStrictValidationMaxKeys, ct);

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

    /// <summary>One check, with the keys that it read so far.</summary>
    private sealed class Check(IKahuna kahuna, HLCTimestamp snapshot, int maxKeys, CancellationToken ct)
    {
        private long keysRead;

        /// <param name="rows">Row keys of one table. Kahuna refuses a batch with the keys of several key spaces.</param>
        internal async Task<StrictValidation> RowsAsync(List<string> rows)
        {
            for (int offset = 0; offset < rows.Count; offset += KvStoreConstants.ProbeBatchMaxKeys)
            {
                List<string> batch = rows.GetRange(offset, Math.Min(KvStoreConstants.ProbeBatchMaxKeys, rows.Count - offset));

                if (IsOverLimit(batch.Count))
                    return StrictValidation.LimitReached;

                KeyValueProbeResult[]? answers = await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryProbeMany(
                        HLCTimestamp.Zero, HLCTimestamp.Zero, batch, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct),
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

                for (int i = 0; i < batch.Length; i++)
                {
                    KeyInterval interval = intervals[offset + i];
                    batch[i] = new(interval.Start, interval.StartInclusive, interval.End, interval.EndInclusive, KeysPerInterval);
                }

                KeyValueProbeRangeResult[]? answers = await KahunaRetryPolicy.InvokeOrUnanswered(
                    () => kahuna.LocateAndTryProbeManyRanges(
                        HLCTimestamp.Zero, HLCTimestamp.Zero, bucket, batch, KeyValueProbeLock.None, 0, KeyValueDurability.Persistent, ct),
                    ct).ConfigureAwait(false);

                if (answers is null || answers.Length != batch.Length)
                    return StrictValidation.Stale;

                for (int i = 0; i < batch.Length; i++)
                {
                    StrictValidation answer = await IntervalAsync(bucket, intervals[offset + i], answers[i]).ConfigureAwait(false);

                    if (answer != StrictValidation.Valid)
                        return answer;
                }
            }

            return StrictValidation.Valid;
        }

        private Task<StrictValidation> IntervalAsync(string bucket, KeyInterval interval, KeyValueProbeRangeResult answer)
        {
            KahunaRetryPolicy.ThrowIfReadRefused(answer.Type);

            if (answer.Type is not (KeyValueResponseType.Get or KeyValueResponseType.DoesNotExist))
                return Task.FromResult(StrictValidation.Stale);

            if (IsOverLimit(answer.Items.Count))
                return Task.FromResult(StrictValidation.LimitReached);

            foreach ((string _, ReadOnlyKeyValueEntry entry) in answer.Items)
            {
                if (entry.LastModified > snapshot)
                    return Task.FromResult(StrictValidation.Stale);
            }

            if (!answer.HasMore)
                return Task.FromResult(StrictValidation.Valid);

            return ScanAsync(
                bucket,
                answer.ResumeKey is { } resumeKey ? interval with { Start = resumeKey, StartInclusive = false } : interval,
                expected: null);
        }

        /// <param name="bucket">The key space that is read.</param>
        /// <param name="interval">The part of it. The default is the whole key space.</param>
        /// <param name="expected">The keys that the scan must find, or null. The scan removes them from the set.</param>
        internal async Task<StrictValidation> ScanAsync(string bucket, KeyInterval interval, HashSet<string>? expected)
        {
            await using IAsyncEnumerator<(string Key, ReadOnlyKeyValueEntry Entry)> entries = kahuna.LocateAndScanRange(
                HLCTimestamp.Zero, bucket, interval.Start, interval.StartInclusive, interval.End, interval.EndInclusive,
                ScanPageSize, HLCTimestamp.Zero, KeyValueDurability.Persistent, ct).GetAsyncEnumerator(ct);

            while (await KvScanFailure.MoveNextAsync(entries, bucket, ct).ConfigureAwait(false))
            {
                if (IsOverLimit(1))
                    return StrictValidation.LimitReached;

                if (entries.Current.Entry.LastModified > snapshot)
                    return StrictValidation.Stale;

                expected?.Remove(entries.Current.Key);
            }

            return expected is { Count: > 0 } ? StrictValidation.Stale : StrictValidation.Valid;
        }

        private bool IsOverLimit(int keys) => (keysRead += keys) > maxKeys;
    }
}
