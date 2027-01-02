
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Cache.Cluster;
using CamusDB.Core.Storage.Kv;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// One write as the <see cref="CachePublishGate"/> knows it: the tables it changed and, when they are known, its exact
/// keys. The gate compares it with what a statement read, so a write to other rows of the same table does not refuse
/// the result of the statement.
///
/// <para>The comparison is the one of the eviction (<see cref="IQueryResultCache.HoldByModifiedKeys"/>): a write
/// concerns a result when it has a key in a bucket that the result depends on, or the key of a row that the result
/// depends on. A write that would leave a stored entry in place therefore does not refuse a new one.</para>
///
/// <para>The keys do not change after the construction, so the gate can read them with no lock. Only the gate writes
/// the two numbers, under its lock.</para>
/// </summary>
internal sealed class CacheWrite
{
    /// <summary>
    /// The most keys that are compared one by one. A larger write concerns every statement that read one of its
    /// buckets, or any row of its tables through an index.
    /// </summary>
    internal const int MaxComparedKeys = 1_024;

    /// <summary>The row keyspace of each table of the write (<c>{dbId}:{tableId}|r</c>).</summary>
    public IReadOnlyList<string> RowKeySpaces { get; }

    /// <summary>The row and index buckets that the write has a key in; empty when its keys are not known.</summary>
    public IReadOnlyCollection<string> Buckets { get; private init; } = [];

    private readonly IReadOnlyCollection<(string key, KeyValueDurability durability)>? keys;

    /// <summary>The keys that a watch reported, each with its commit time, in the order of the keys.</summary>
    private readonly WatchedWrite[]? watched;

    /// <summary>The time of a write that can have changed any key and that only older snapshots lack.</summary>
    private readonly HLCTimestamp? wholeTableAt;

    /// <summary>The place of the write in the order in which the gate learned of the writes.</summary>
    internal long BeginNumber { get; set; }

    /// <summary>The place of the end of the write in the same order.</summary>
    internal long EndNumber { get; set; }

    private CacheWrite(
        IReadOnlyList<string> rowKeySpaces,
        IReadOnlyCollection<(string key, KeyValueDurability durability)>? keys = null,
        WatchedWrite[]? watched = null,
        HLCTimestamp? wholeTableAt = null)
    {
        RowKeySpaces = rowKeySpaces;
        this.keys = keys;
        this.watched = watched;
        this.wholeTableAt = wholeTableAt;
    }

    /// <summary>
    /// A write of this node, with every key that it changed. A key that belongs to no table, such as a schema key,
    /// gives no table: the DDL paths evict by table id.
    /// </summary>
    public static CacheWrite OfKeys(IReadOnlyCollection<(string key, KeyValueDurability durability)> keys)
    {
        HashSet<string> buckets = new(StringComparer.Ordinal);
        HashSet<string>.AlternateLookup<ReadOnlySpan<char>> known = buckets.GetAlternateLookup<ReadOnlySpan<char>>();
        List<string> tables = [];

        foreach ((string key, _) in keys)
        {
            ReadOnlySpan<char> found = QueryResultCache.KeyspaceBucketOf(key);

            if (found.IsEmpty || known.Contains(found))
                continue;

            string bucket = found.ToString();
            buckets.Add(bucket);

            string table = KvKeyBuilder.RowSpaceOfBucket(bucket);

            if (!tables.Contains(table))
                tables.Add(table);
        }

        return new(tables, keys.Count <= MaxComparedKeys ? keys : null) { Buckets = buckets };
    }

    /// <summary>A write of this node to keys that are not known. It concerns every statement that read one of the tables.</summary>
    public static CacheWrite OfTables(IReadOnlyList<string> rowKeySpaces) => new(rowKeySpaces);

    /// <summary>
    /// Writes of any node that a watch reported. The caller uses the list again, so this object gets a copy.
    /// </summary>
    /// <param name="writes">Sorted by key (<see cref="WatchedWrite.CompareForEviction"/>).</param>
    public static CacheWrite OfWatch(string rowKeySpace, List<WatchedWrite> writes) => new([rowKeySpace], watched: [.. writes]);

    /// <summary>A write to any key of a table, which a read at or above <paramref name="time"/> holds.</summary>
    public static CacheWrite WholeTableAt(string rowKeySpace, HLCTimestamp time) => new([rowKeySpace], wholeTableAt: time);

    /// <summary>False for a write that can have changed any key of its tables and that no snapshot is known to hold.</summary>
    public bool KeysAreKnown => Buckets.Count > 0 || watched is not null || wholeTableAt is not null;

    /// <summary>The number of keys that the write keeps in memory, and one at least.</summary>
    public int Size => Math.Max(1, keys?.Count ?? watched?.Length ?? 0);

    /// <summary>
    /// True when a statement with these reads can lack the write. The commit time decides only for a write that a watch
    /// reported: the watch also reports the writes that the statement saw.
    /// </summary>
    /// <param name="reads">What the statement read, or null when that is not known. Every write then concerns it.</param>
    /// <param name="readTimestamp">The snapshot of the statement, or Zero when it read the latest values.</param>
    public bool IsMissingFrom(StatementReads? reads, HLCTimestamp readTimestamp)
    {
        if (wholeTableAt is { } time)
            return IsAfter(time, readTimestamp);

        if (watched is not null)
            return IsWatchedWriteMissing(watched, reads, readTimestamp);

        if (reads is null || Buckets.Count == 0)
            return true;

        foreach (string bucket in Buckets)
        {
            if (reads.Buckets.Contains(bucket))
                return true;
        }

        if (reads.Keys.Count == 0)
            return false;

        if (keys is null)
            return true;

        foreach ((string key, _) in keys)
        {
            if (reads.Keys.Contains(key))
                return true;
        }

        return false;
    }

    private static bool IsWatchedWriteMissing(WatchedWrite[] writes, StatementReads? reads, HLCTimestamp readTimestamp)
    {
        string bucket = "";
        bool readsBucket = false;

        foreach (WatchedWrite write in writes)
        {
            if (!IsAfter(write.CommitTime, readTimestamp))
                continue;

            if (reads is null)
                return true;

            if (bucket.Length == 0 || !KvKeyBuilder.IsInKeySpace(write.Key, bucket))
            {
                bucket = QueryResultCache.ExtractKeyspaceBucket(write.Key);

                // The row of a large value is a write of its own. Another key with no bucket can belong to any read.
                readsBucket = bucket.Length == 0 ? !KvKeyBuilder.IsLargeValueKey(write.Key) : reads.Buckets.Contains(bucket);
            }

            if (readsBucket || reads.Keys.Contains(write.Key))
                return true;
        }

        return false;
    }

    private static bool IsAfter(HLCTimestamp commitTime, HLCTimestamp readTimestamp) =>
        readTimestamp.IsNull() || commitTime > readTimestamp;
}

/// <summary>
/// What a finished statement read, in the form that <see cref="CacheWrite.IsMissingFrom"/> needs. The sets belong to the
/// <see cref="QueryDependencyCollector"/> of the statement, which does not change them after
/// <see cref="QueryDependencyCollector.Seal"/>. The gate reads them with no lock.
/// </summary>
/// <param name="Buckets">The row and index buckets that it scanned.</param>
/// <param name="Keys">The keys of the rows that it read through an index.</param>
internal sealed record StatementReads(HashSet<string> Buckets, HashSet<string> Keys);
