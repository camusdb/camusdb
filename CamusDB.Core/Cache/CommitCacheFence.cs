
/**
 * This file is part of CamusDB
 *
 * For the full copyright and license information, please view the LICENSE.txt
 * file that was distributed with this source code.
 */

using CamusDB.Core.Transactions;
using Kahuna.Shared.KeyValue;
using Kommander.Time;

namespace CamusDB.Core.Cache;

/// <summary>
/// The write side of the <see cref="CachePublishGate"/> for one commit attempt. It decides which key spaces
/// the attempt marks and which cached results go when the write lands, and it releases the marks once.
///
/// <para><b>Two sources for the write.</b> The coordinator names the exact keys when it answers the close of
/// the session. Then only the results that depend on those keys go. Without an answer the attempt covers
/// every table that the transaction reserved a write to
/// (<see cref="KvTransaction.GetWrittenRowKeySpaces"/>). That can drop a result that is still correct, and it
/// cannot keep one that is stale. The keys that the transaction recorded itself are no substitute: a write
/// that still runs is missing from them.</para>
///
/// <para><b>Late tables.</b> A statement that still runs can reserve a write to one more table after the
/// marks are set, and the commit can store it. So the tables are read again when the write is fenced. Until
/// then such a table has no mark. A query can then start a read that the fence refuses to publish, which
/// costs a miss.</para>
///
/// <para>Not thread-safe: one commit attempt owns it.</para>
/// </summary>
internal sealed class CommitCacheFence
{
    private readonly IQueryResultCache cache;

    private readonly KvTransaction transaction;

    /// <summary>The exact keys of the write, or null when the coordinator did not name them.</summary>
    private readonly List<(string key, KeyValueDurability durability)>? modifiedKeys;

    /// <summary>The key spaces that carry a mark of this attempt.</summary>
    private readonly List<string> marked;

    private CommitCacheFence(
        IQueryResultCache cache,
        KvTransaction transaction,
        List<(string key, KeyValueDurability durability)>? modifiedKeys,
        List<string> marked)
    {
        this.cache = cache;
        this.transaction = transaction;
        this.modifiedKeys = modifiedKeys;
        this.marked = marked;
    }

    /// <summary>True until the outcome of the attempt reached the gate.</summary>
    public bool IsOpen { get; private set; } = true;

    /// <summary>
    /// Marks the key spaces of the write in the gate. Call it before the commit request leaves the node, and
    /// end it with exactly one of <see cref="Committed"/>, <see cref="OutcomeUnknown"/> and
    /// <see cref="NotCommitted"/>.
    /// </summary>
    /// <param name="modifiedKeys">The keys of the frozen working set, or null when the close had no answer.</param>
    public static CommitCacheFence Mark(
        IQueryResultCache cache,
        KvTransaction transaction,
        List<(string key, KeyValueDurability durability)>? modifiedKeys)
    {
        List<string> keyspaces = modifiedKeys is null
            ? transaction.GetWrittenRowKeySpaces()
            : UniqueKeyspacesOf(modifiedKeys);

        cache.PublishGate.MarkWriteInFlight(keyspaces);

        return new CommitCacheFence(cache, transaction, modifiedKeys, keyspaces);
    }

    /// <summary>The write committed: evicts the results that it made stale and fences the running queries.</summary>
    /// <param name="commitTimestamp">The commit time, or a reading of the local clock when the answer names none.</param>
    public void Committed(HLCTimestamp commitTimestamp)
    {
        IsOpen = false;
        MarkLateTables();

        if (marked.Count > 0)
            cache.PublishGate.CommitWrite(marked, commitTimestamp, Evict);
    }

    /// <summary>
    /// The write can have committed: a commit request left the node and no terminal answer came back. The
    /// same as for a commit, because the rows can be readable already.
    /// </summary>
    /// <param name="fenceTimestamp">A new reading of the local clock.</param>
    public void OutcomeUnknown(HLCTimestamp fenceTimestamp)
    {
        IsOpen = false;
        MarkLateTables();

        if (marked.Count > 0)
            cache.PublishGate.FenceAndInvalidate(marked, fenceTimestamp, Evict);
    }

    /// <summary>
    /// The write did not commit: the coordinator aborted it, or no commit request left the node. The cached
    /// results stay.
    /// </summary>
    public void NotCommitted()
    {
        IsOpen = false;
        cache.PublishGate.AbortWrite(marked);
    }

    // Marked first, because the fence takes one mark off each key space it gets. Without its own mark it
    // would take the mark of another transaction.
    private void MarkLateTables()
    {
        if (modifiedKeys is not null)
            return;

        List<string>? late = null;

        foreach (string rowKeySpace in transaction.GetWrittenRowKeySpaces())
        {
            if (!marked.Contains(rowKeySpace))
                (late ??= []).Add(rowKeySpace);
        }

        if (late is null)
            return;

        cache.PublishGate.MarkWriteInFlight(late);
        marked.AddRange(late);
    }

    // Runs inside the lock of the gate. The key spaces are the marked ones, so with exact keys they are the key
    // spaces of those keys.
    private void Evict(IReadOnlyCollection<string> keyspaces)
    {
        if (modifiedKeys is null)
            cache.InvalidateByTables(keyspaces);
        else
            cache.InvalidateByModifiedKeys(keyspaces, modifiedKeys);
    }

    /// <summary>
    /// The unique key space buckets of a set of keys. A row key (<c>{dbId}:{tableId}|r/{rowId}</c>) gives
    /// <c>{dbId}:{tableId}|r</c> and an index key (<c>{dbId}:{tableId}|i:{indexId}/...</c>) gives
    /// <c>{dbId}:{tableId}|i:{indexId}</c>. A key of neither kind, such as a schema key, gives none: the DDL
    /// paths evict by table id. <see cref="QueryResultCache.ExtractKeyspaceBucket"/> defines the buckets for
    /// the dependency collector and the dependency index too, so all of them agree.
    /// </summary>
    internal static List<string> UniqueKeyspacesOf(IReadOnlyCollection<(string key, KeyValueDurability durability)> keys)
    {
        HashSet<string> seen = new(StringComparer.Ordinal);
        List<string> keyspaces = [];

        foreach ((string key, _) in keys)
        {
            string bucket = QueryResultCache.ExtractKeyspaceBucket(key);

            if (bucket.Length > 0 && seen.Add(bucket))
                keyspaces.Add(bucket);
        }

        return keyspaces;
    }
}
