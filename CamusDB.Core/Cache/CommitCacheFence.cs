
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
/// The write side of the <see cref="CachePublishGate"/> for one transaction that commits. It registers the write in the
/// gate and holds the cached results that the write makes stale, before the commit request leaves the node. At the
/// outcome it removes those results, or gives them back when nothing committed.
///
/// <para><b>Two sources for the write.</b> The coordinator names the exact keys when it answers the close of
/// the session. Then only the results that depend on those keys go. Without an answer the write covers
/// every table that the transaction reserved a write to
/// (<see cref="KvTransaction.GetWrittenRowKeySpaces"/>). That can drop a result that is still correct, and it
/// cannot keep one that is stale. The keys that the transaction recorded itself are no substitute: a write
/// that still runs is missing from them.</para>
///
/// <para><b>Late tables.</b> A statement that still runs can reserve a write to one more table after the
/// registration, and the commit can store it. So the tables are read again at the outcome.</para>
///
/// <para><b>A commit with no outcome.</b> The commit call can return to its client while nobody knows whether the write
/// landed, and the write can still land later. The fence then stays open on the transaction
/// (<see cref="KvTransaction.OpenCacheFence"/>) until another attempt or a rollback finds the outcome. Until then no
/// result that the write concerns is served or stored.</para>
///
/// <para>The attempts to end one transaction run one after the other. Only the disposal of the transaction manager can
/// end a fence at the same time as one of them, and the first end counts.</para>
/// </summary>
internal sealed class CommitCacheFence
{
    private readonly IQueryResultCache cache;

    private readonly KvTransaction transaction;

    private readonly CacheWrite write;

    /// <summary>The cached results that the write makes stale. No reader gets them while the fence is open.</summary>
    private readonly IReadOnlyCollection<CachedQueryResult> held;

    /// <summary>True when the coordinator named the keys of the write.</summary>
    private readonly bool keysAreKnown;

    private CommitCacheFence(
        IQueryResultCache cache, KvTransaction transaction, List<(string key, KeyValueDurability durability)>? modifiedKeys)
    {
        this.cache = cache;
        this.transaction = transaction;
        keysAreKnown = modifiedKeys is not null;
        write = modifiedKeys is null ? CacheWrite.OfTables(transaction.GetWrittenRowKeySpaces()) : CacheWrite.OfKeys(modifiedKeys);

        // In this order: no entry that the write concerns can appear after the first step, so the second one finds all.
        cache.PublishGate.BeginWrite(write);
        held = modifiedKeys is null ? cache.HoldByTables(write.RowKeySpaces) : cache.HoldByModifiedKeys(write.Buckets, modifiedKeys);
    }

    private int ended;

    /// <summary>True until the outcome of the write reached the gate.</summary>
    public bool IsOpen => Volatile.Read(ref ended) == 0;

    private bool TryEnd() => Interlocked.Exchange(ref ended, 1) == 0;

    /// <summary>
    /// Registers the write of a transaction. Call it before the commit request leaves the node, and end it with exactly
    /// one of <see cref="Committed"/>, <see cref="OutcomeUnknown"/> and <see cref="NotCommitted"/>.
    /// </summary>
    /// <param name="modifiedKeys">The keys of the frozen working set, or null when the close had no answer.</param>
    public static CommitCacheFence Mark(
        IQueryResultCache cache, KvTransaction transaction, List<(string key, KeyValueDurability durability)>? modifiedKeys) =>
        new(cache, transaction, modifiedKeys);

    /// <summary>The write committed: removes the results that it made stale and refuses those of the running statements.</summary>
    /// <param name="commitTimestamp">The commit time, or a reading of the local clock when the answer names none.</param>
    public void Committed(HLCTimestamp commitTimestamp) => End(commitTimestamp);

    /// <summary>
    /// The write can have committed, and nothing on this node will learn more about it. The same as for a commit,
    /// because the rows can be readable already.
    /// </summary>
    /// <param name="fenceTimestamp">A new reading of the local clock.</param>
    public void OutcomeUnknown(HLCTimestamp fenceTimestamp) => End(fenceTimestamp);

    /// <summary>
    /// The write did not commit: the coordinator aborted it, its rollback was confirmed, or no commit request left the
    /// node. The cached results stay.
    /// </summary>
    public void NotCommitted()
    {
        if (!TryEnd())
            return;

        cache.PublishGate.AbortWrite(write);
        cache.ReleaseHeld(held);
    }

    private void End(HLCTimestamp commitTimestamp)
    {
        if (!TryEnd())
            return;

        // The gate first. A statement that reads from now on can then store its result in the place of a held one.
        cache.PublishGate.EndWrite(write, commitTimestamp);
        cache.RemoveHeld(held);

        if (!keysAreKnown && LateTables() is { } late)
        {
            CacheWrite lateWrite = CacheWrite.OfTables(late);
            cache.PublishGate.BeginWrite(lateWrite);
            IReadOnlyCollection<CachedQueryResult> lateHeld = cache.HoldByTables(late);
            cache.PublishGate.EndWrite(lateWrite, commitTimestamp);
            cache.RemoveHeld(lateHeld);
        }
    }

    private List<string>? LateTables()
    {
        List<string>? late = null;

        foreach (string rowKeySpace in transaction.GetWrittenRowKeySpaces())
        {
            if (!write.RowKeySpaces.Contains(rowKeySpace))
                (late ??= []).Add(rowKeySpace);
        }

        return late;
    }
}
